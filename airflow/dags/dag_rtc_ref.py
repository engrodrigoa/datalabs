"""
dag_rtc_ref — official CST / cClassTrib / NCM tables (Receita Federal tax calculator) -> ref_rtc -> NF-e adherence.

    fetch_source  -> load_reference -> link_lc214 -> gate -> dbt_rtc (tag:rtc)       -+-> health_checks_rtc -> end
    rtc01 (watch)    rtc02 (one tx)     rtc03 (bridge)       stg_rtc__* -> silver.rtc_* |
                                               gold.ft_nfe_item_aderencia_rtc + ag_    +-> not_backfill -> publish_rtc
                                               (mensal) + testes (dq_nfe)                  (asset datalabs://gold/rtc
                                               gold.br_cclasstrib_lc214 + vw_..._lc214     -> dag_rtc_explain, ADR 0022)

Source (ADR 0019): github.com/ReceitaFederal/calculadora-rtc-regime-regular (MIT), a mirror of the Receita/Serpro
repository whose Flyway scripts ARE the official tables. rtc01 asks git for the branch head (`git ls-remote`):
same sha as the lake manifest -> SKIPPED. A new sha is fetched (sparse, only flyway/sql), replayed into SQLite
without Java (flyway_replay.py), checked against the source contract and landed; rtc02 loads it into ref_rtc in one
transaction and records the version in ctrl.rtc_carga.

Why dbt runs even when nothing new was fetched (gate = NONE_FAILED)
    The adherence model reads two moving inputs: the reference tables (weekly at most) and the NF-e items (every
    10 min, dag_nfe). "Skipped" upstream means "the reference is up to date", not "stop": the items that arrived
    since the last run still need to be evaluated. A failed step (source, contract, load) does stop everything.

Daily, not weekly: the source check is one `git ls-remote` (~1 s) and the adherence rebuild is seconds at lab
volume. How often the mirror actually moves is measured by the checks (rtc_reference_age_days), not assumed.

Bridge to the LC 214 (rtc03_lc214, ADR 0021)
    Resolves the legal reference of each cClassTrib ("Art. 412, I") into provisions of the law served in
    ai.lc214_dispositivo, with the LC 214 router's parser, and compares the Receita's transcription with the law.
    Runs after the load (NONE_FAILED) because either side may have moved: a new reference version, or a new law
    version. That is why the DAG also listens to `datalabs://serving/lc214` (emitted by dag_rag_lc214 when the law
    served changes): an amendment re-links the references the same day, not at the next 06:20. Skipped when nothing
    changed, or when the law is not served (base stack, no AI profile).

Asset `datalabs://gold/rtc` (publish_rtc, after dbt_rtc succeeds)
    dag_rtc_explain explains each cClassTrib from the provisions of the bridge with the local LLM (rtc04, ADR 0022).
    Emitted on every successful build (daily): the explain step decides by itself, per row, whether anything changed.

Backfill of an older release (param source_sha, ADR 0019 amendment 3)
    rtc01 builds that commit instead of the branch head and the whole run goes through with it (load, bridge, dbt,
    checks), so the version history (ctrl.rtc_carga, the RTC board) has a release the lab never saw. It does NOT
    publish `datalabs://gold/rtc` (not_backfill): explaining an old table would regenerate the explanations twice
    (old facts, then the head's again). The next normal run moves forward to the head (rtc02 loads the version in
    use, not "a version never seen").

Params: force -> rebuild and reload the current sha (e.g. after a fix in flyway_replay.py) and the bridge.
        source_sha -> backfill: the full 40-hex commit of the mirror to build (empty = the branch head).
"""
import os
import sys
from datetime import datetime, timedelta

from airflow.providers.standard.operators.empty import EmptyOperator  # type: ignore
from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator  # type: ignore
from airflow.sdk import DAG, Asset, AssetOrTimeSchedule, CronTriggerTimetable, Param, TriggerRule  # type: ignore

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig  # type: ignore
from cosmos.constants import TestBehavior  # type: ignore

from pipelines.commons.audit_logger import consolidate_dag_audit_logs
from pipelines.observability.airflow_callbacks import OBS_DAG_CALLBACKS, OBS_DEFAULT_ARGS
from pipelines.observability.dag_helpers import (
    DBT_BIN, DBT_PROJECT_DIR, dbt_load_config, health_checks, observed_script, run_deadline,
)

FORCE = "{{ '--force' if params.force else '' }}"
# the pattern of the param keeps anything but 40 hex out of the shell command
SOURCE_SHA = "{{ ('--sha ' ~ params.source_sha) if params.source_sha else '' }}"
SERVING_LC214 = Asset("datalabs://serving/lc214")      # produced by dag_rag_lc214.load_postgres
GOLD_RTC = Asset("datalabs://gold/rtc")                # consumed by dag_rtc_explain (ADR 0022)

profile_config = ProfileConfig(
    profile_name="datalab",
    target_name="dev",
    profiles_yml_filepath=f"{DBT_PROJECT_DIR}/profiles.yml",
)
DBT_LOAD = dbt_load_config()


def not_a_backfill(**context) -> bool:
    """False on a backfill run (param source_sha): an old release must not reach dag_rtc_explain."""
    return not context["params"].get("source_sha")


with DAG(
    dag_id="dag_rtc_ref",
    doc_md=__doc__,
    default_args={
        "owner": "datalab",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        **OBS_DEFAULT_ARGS,
    },
    start_date=datetime(2026, 11, 1),
    # daily 06:20 (same zone as AIRFLOW__CORE__DEFAULT_TIMEZONE) OR when the LC 214 served changes
    schedule=AssetOrTimeSchedule(timetable=CronTriggerTimetable("20 6 * * *", timezone="America/Sao_Paulo"),
                                 assets=[SERVING_LC214]),
    catchup=False,
    max_active_runs=1,
    deadline=run_deadline(timedelta(minutes=45), "dag_rtc_ref: reference checked and adherence rebuilt within 45 min"),
    params={"force": Param(False, type="boolean", description="rebuild and reload the current sha"),
            "source_sha": Param("", type="string", pattern="^([0-9a-f]{40})?$",
                                description="backfill: full commit of the mirror to build instead of the head")},
    tags=["rtc", "nfe", "reference", "dbt", "observability"],
    **OBS_DAG_CALLBACKS,
) as dag:

    # exit 99 -> SKIPPED (BashOperator's default skip_on_exit_code): "the reference is already up to date"
    fetch_source = observed_script("fetch_source", "rtc", "rtc/rtc01_fetch.py", args=f"{FORCE} {SOURCE_SHA}", requires="s3",
                                   execution_timeout=timedelta(minutes=10))
    load_reference = observed_script("load_reference", "rtc", "rtc/rtc02_load.py", args=FORCE, requires=("pg", "s3"),
                                     trigger_rule=TriggerRule.NONE_FAILED, execution_timeout=timedelta(minutes=10))
    # exit 99 -> SKIPPED: same (reference, law, bridge version), or the law is not served (no AI profile)
    link_lc214 = observed_script("link_lc214", "rtc", "rtc/rtc03_lc214.py", args=FORCE, requires="pg",
                                 trigger_rule=TriggerRule.NONE_FAILED, execution_timeout=timedelta(minutes=5))
    gate = EmptyOperator(task_id="gate", trigger_rule=TriggerRule.NONE_FAILED)

    dbt_rtc = DbtTaskGroup(
        group_id="dbt_rtc",
        project_config=ProjectConfig(DBT_PROJECT_DIR, manifest_path=DBT_LOAD["manifest_path"], install_dbt_deps=False),
        profile_config=profile_config,
        execution_config=ExecutionConfig(dbt_executable_path=DBT_BIN),
        render_config=RenderConfig(
            select=["tag:rtc"], exclude=["package:elementary"], load_method=DBT_LOAD["load_method"],
            emit_datasets=False, test_behavior=TestBehavior.BUILD, should_detach_multiple_parents_tests=True,
        ),
    )

    # NONE_FAILED (not ALL_DONE), as in dag_rag_lc214: a failed step upstream leaves this leaf upstream_failed and
    # the run red; with ALL_DONE a green leaf would hide it.
    data_health = health_checks("rtc", trigger_rule=TriggerRule.NONE_FAILED)
    # a skipped publish_rtc emits no asset event; only publish_rtc is skipped, `end` keeps its own rule
    not_backfill = ShortCircuitOperator(task_id="not_backfill", python_callable=not_a_backfill,
                                        ignore_downstream_trigger_rules=False)
    # the reference, the bridge and the RTC models are built: dag_rtc_explain may explain them (ADR 0022)
    publish_rtc = EmptyOperator(task_id="publish_rtc", outlets=[GOLD_RTC])
    end = PythonOperator(task_id="end", python_callable=consolidate_dag_audit_logs, trigger_rule=TriggerRule.ALL_DONE)

    fetch_source >> load_reference >> link_lc214 >> gate >> dbt_rtc >> [data_health, not_backfill]
    not_backfill >> publish_rtc
    [data_health, publish_rtc] >> end
