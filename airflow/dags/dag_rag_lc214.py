"""
dag_rag_lc214 — LC 214/2025 (IBS/CBS law) as a governed source for the legislation RAG (ADR 0010).

  check_ai_runtime -> extract_source -> parse_dispositivos -> build_chunks -+-> load_postgres --+-> health_checks_lc214 -+
     (gate)            lc01 (watch)      lc02 (structure)      lc03 (small-to-big) |   lc04a (upsert)   |   (audit, serving,     |
                                                                                 +-> embed_chunks ---+    vectors)            +-> evaluate_retrieval -> generate_answers
                                                                                 |   lc04c (pgvector)                         |   lc05 (gate vs        lc06 (Ollama, cited
                                                                                 +-> golden_contract -------------------------+    the baseline)       JSON answers)
                                                                                     (labels vs the law)

Storage: the lake only (landing/lc214 -> bronze/lc214 -> silver/lc214/<sha12>/, see lake.py).

Weekly source watch: the Câmara re-publishes the "norma atualizada" PDF whenever the law is amended.
Most weeks nothing changed and the whole run is cheap: every step decides for itself, from its own
inputs and code version, whether there is work to do, and exits 99 (SKIPPED) when there is none.

Why the steps run after a skipped upstream (trigger_rule NONE_FAILED)
    "Skipped" means "my output is up to date", not "stop". Bumping PARSER_VERSION with the same PDF must
    still re-parse: lc01 skips (same sha256), lc02 runs (new parser), lc03 runs (new input). With the
    default ALL_SUCCESS, a code change would only be applied the day the law itself changed.
    A failed step still stops everything after it (NONE_FAILED = no upstream failed or upstream_failed).

Why the AI gate is a ShortCircuitOperator and not an exit 99
    It must stop the whole DAG, overriding the NONE_FAILED rules downstream
    (ignore_downstream_trigger_rules=True). lc03 needs the embedding model's tokenizer: without the AI
    image, the token counts would be estimates, and an estimate cannot prove that no chunk is truncated.

Asset `datalabs://silver/lc214`
    Emitted by build_chunks only when it SUCCEEDS (Airflow does not emit on skipped), i.e. only when there
    are new chunks. The load and the embedding run in this DAG, right after it.

Asset `datalabs://serving/lc214`
    Emitted by load_postgres when the provisions served in Postgres changed (an amendment, a parser fix).
    dag_rtc_ref listens to it: the cClassTrib legal references are re-linked to the new provisions (ADR 0021).

Serving load (lc04_load.py, ADR 0011)
    Projects the current version into ai.lc214_dispositivo / ai.lc214_artigo by upsert in one transaction (readers
    never wait, never see a half-loaded table) and reports what the amendment did: inserted, updated (text or
    status changed), deleted (left the text), restamped (same content, new version or position). Exit 99 when the
    tables already match. Health checks run after it: serving parity with the last parse, a single law version.

Vector store (lc04_embed.py, ADR 0013)
    Projects chunks.parquet into ai.lc214_chunk by set difference on the chunk_id (ADR 0007): only chunks whose
    text is new are embedded (867 on a first run, a handful after an amendment), stale ones are deleted, chunks whose
    text did not change are restamped without re-embedding. Exit 99 when in sync (the model is not loaded). Refuses
    chunks sized by estimate and a store that would shrink by more than 5%. The query side (router -> exact cosine
    search -> context under the LLM budget) is retriever.py, used by the evaluation (lc05) and the CLI.

Retrieval gate (lc05_eval.py, ADR 0014)
    Runs every phrasing of the golden set through the real retriever and fails the run when success@k, MRR or
    context recall (fiscal and formal phrasings) drop below eval_baseline.yml minus one case of tolerance. Runs
    every week, even with nothing new (it is a check, ~15 s): a model or code change shows up here. It needs the
    labels to hold (golden_contract) and the store to be loaded, so it runs last.

Answer generation (lc06_generate.py, ADR 0015)
    The dev subset of the golden set (11 phrasings, `dev: true`) through the retriever and a local LLM (Ollama,
    profile `ai`, LC214_GEN_MODEL qwen2.5:3b, JSON Schema output, temperature 0 + seed). Three barriers decide "não
    consta": nothing to ground on (no LLM call), the model's `answerable`, no citation of the context left (read from
    the citation field and from the answer's text by the router's parser: rule model_text). Runs after the retrieval
    gate, so a worse retriever fails there first (alert on the root cause). Gated against answer_baseline.yml:
    refusal accuracy and citation recall within one case, false answers never more than the baseline; the drift
    since the baseline (verdict flips, reworded texts) is logged and kept in the report, never gated: the wording is
    not reproducible, the verdicts are. Exit 99 when this fingerprint's answers exist (--once) or Ollama is down.
    `force` regenerates.

Golden contract (golden.py, golden_set.yml)
    The evaluation labels are provision ids of ONE version of the law. Every run re-checks them against the
    current version (ids exist, status, chunk coverage): an amendment that revokes or renumbers a labelled
    provision turns the run red here, with the case named, instead of silently lowering recall@k in lc05.
    It also checks the router (ADR 0012), which is deterministic: every phrasing must take its case's route
    with the right anchors, and the law's own citations of itself must resolve (>= 99%).

Params (manual runs)
    force  re-parse and re-chunk the current version (e.g. to apply a parser fix on demand).
    pdf    OPTIONAL, normally empty: lc01 then downloads LC214_PDF_URL (the Câmara "norma atualizada") and the
           sha256 decides whether it is a new version. Fill it only when the Câmara site is down, with the path
           of a PDF you copied to the host folder ./datasource (mounted in the container at /mnt/datasource),
           e.g. host ./datasource/lc214/inbox/lc214.pdf -> /mnt/datasource/lc214/inbox/lc214.pdf.
           It is NOT a lake key: landing/lc214 is lc01's output, not an input. Not a URL either (that is the
           LC214_PDF_URL setting). The source contract applies the same way to a local file.
"""
import importlib.util
import os
import sys
from datetime import datetime, timedelta

from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator  # type: ignore
from airflow.sdk import DAG, Asset, Param, TriggerRule  # type: ignore

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from pipelines.commons.audit_logger import consolidate_dag_audit_logs
from pipelines.observability.airflow_callbacks import OBS_DAG_CALLBACKS, OBS_DEFAULT_ARGS
from pipelines.observability.dag_helpers import health_checks, observed_script

SILVER_LC214 = Asset("datalabs://silver/lc214")
# emitted when the law SERVED in Postgres changed (lc04_load exit 0; 99 = same rows, no event): dag_rtc_ref
# re-links the cClassTrib legal references to the new provisions (ADR 0021)
SERVING_LC214 = Asset("datalabs://serving/lc214")

FORCE = "{{ '--force' if params.force else '' }}"
PDF = "{{ ('--pdf ' ~ params.pdf) if params.pdf else '' }}"


def ai_runtime_available() -> bool:
    if importlib.util.find_spec("sentence_transformers") is None:
        print("AI dependencies not installed (build with INSTALL_AI=true / make up-ai): skipping the whole DAG.")
        return False
    return True


with DAG(
    dag_id="dag_rag_lc214",
    doc_md=__doc__,
    default_args={"owner": "datalab", "retries": 0, **OBS_DEFAULT_ARGS},
    description="LC 214/2025: versioned PDF -> dispositivos -> chunks -> Postgres + pgvector (legislation RAG)",
    schedule="40 6 * * 1",  # Mondays 06:40 (America/Sao_Paulo); DAGs start paused
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["rag", "ai", "lc214", "legislation", "observability"],
    params={
        "force": Param(False, type="boolean",
                       description="Re-parse and re-chunk the current version, and regenerate the answers"),
        # ["null", "string"]: the trigger form sends an empty field as null; with type "string" alone Airflow marks
        # the field required (*) and rejects a run that leaves it empty - the normal case
        "pdf": Param(None, type=["null", "string"],
                     description="Optional. Empty = download from LC214_PDF_URL. Only when the Câmara site is down: "
                                 "/mnt/datasource/... path of a PDF copied to ./datasource (not a lake key, not a URL)"),
    },
    **OBS_DAG_CALLBACKS,
) as dag:

    check_ai_runtime = ShortCircuitOperator(
        task_id="check_ai_runtime",
        python_callable=ai_runtime_available,
        ignore_downstream_trigger_rules=True,
    )
    extract = observed_script("extract_source", "lc214", "rag/lc214/lc01_extract.py", args=PDF, requires="s3",
                              execution_timeout=timedelta(minutes=15))
    parse = observed_script("parse_dispositivos", "lc214", "rag/lc214/lc02_parse.py", args=FORCE, requires="s3",
                            trigger_rule=TriggerRule.NONE_FAILED, execution_timeout=timedelta(minutes=10))
    chunk = observed_script("build_chunks", "lc214", "rag/lc214/lc03_chunks.py", args=f"--tokens tokenizer {FORCE}",
                            requires="s3",
                            trigger_rule=TriggerRule.NONE_FAILED, outlets=[SILVER_LC214],
                            execution_timeout=timedelta(minutes=20))
    # NONE_FAILED (not ALL_DONE): checks also run on a week with nothing new, but a failed step upstream
    # leaves this leaf upstream_failed, so the DAG run is red. With ALL_DONE a green leaf would hide it.
    data_health = health_checks("lc214", fail_on="never", trigger_rule=TriggerRule.NONE_FAILED)
    golden = observed_script("golden_contract", "lc214", "rag/lc214/golden.py", requires="s3",
                             trigger_rule=TriggerRule.NONE_FAILED, execution_timeout=timedelta(minutes=5))
    load = observed_script("load_postgres", "lc214", "rag/lc214/lc04_load.py", outlets=[SERVING_LC214],
                           requires=("pg", "s3"),
                           trigger_rule=TriggerRule.NONE_FAILED, execution_timeout=timedelta(minutes=10))
    # first run: model load + 867 chunks on CPU (~13 chunks/s measured for the ANP store, ADR 0007): a few minutes
    embed = observed_script("embed_chunks", "lc214", "rag/lc214/lc04_embed.py", requires=("pg", "s3"),
                            trigger_rule=TriggerRule.NONE_FAILED, execution_timeout=timedelta(minutes=20))

    evaluate = observed_script("evaluate_retrieval", "lc214", "rag/lc214/lc05_eval.py", requires=("pg", "s3"),
                               trigger_rule=TriggerRule.NONE_FAILED, execution_timeout=timedelta(minutes=15))
    # the dev subset (11 phrasings) with qwen2.5:3b: measured 39-40 min on 8 logical cores (p50 213 s, max 342 s per
    # phrasing); the full golden set (~3.5 h) is a manual run. Most weeks it exits 99 (--once: same fingerprint).
    generate = observed_script("generate_answers", "lc214", "rag/lc214/lc06_generate.py",
                               args=f"--golden --dev --once --gate {FORCE}", requires=("pg", "s3"),
                               trigger_rule=TriggerRule.NONE_FAILED, execution_timeout=timedelta(minutes=90))

    check_ai_runtime >> extract >> parse >> chunk >> [load, embed, golden]
    [load, embed] >> data_health
    # ADR 0001 leaf: audit trail + the run fails if any task failed. Skipped with everything else when the AI
    # gate short-circuits (ignore_downstream_trigger_rules), so a stack without the AI image writes no audit file.
    end = PythonOperator(task_id="end", python_callable=consolidate_dag_audit_logs, trigger_rule=TriggerRule.ALL_DONE)

    [data_health, golden] >> evaluate >> generate >> end
