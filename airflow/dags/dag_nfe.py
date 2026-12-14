"""
dag_nfe — NF-e (IBS/CBS/IS): chegada de XML -> lote -> bronze (SQL) -> silver/gold (dbt + Cosmos).

Dois caminhos até a bronze, uma transformação: lotes de arquivos (este DAG) e micro-lotes do Kafka (nfe-stream-consumer,
ADR 0023) ficam CARREGADO em ctrl.nfe_lote; cada run transforma todos os pendentes até o maior.

    aguardar_xml        FileSensor na inbox, 60 s (reschedule: não prende worker enquanto espera)
    reservar_lote       mv inbox/*.xml -> processando/<lote>  (o lote "congela" o que chegou)
    ingerir_bronze      ctrl.fn_nfe_ingerir_lote(): pg_read_file -> landing_nfe.nfe_xml (100% SQL), chamada pelo
                        runner de observabilidade (nfe01_ingerir_lote.py): step run no audit
    lotes_pendentes     o maior lote CARREGADO, de arquivo ou do Kafka (nfe02_lotes_pendentes.py): o teto do dbt e
                        da finalização, no XCom; 99 se não há nada (roda mesmo sem arquivos: NONE_FAILED)
    dbt_nfe             seeds, silver (incremental por lote), gold, testes (tag:nfe)
    finalizar_lote      CARREGADO -> PROCESSADO        (o "indi_processamento" 1 -> 2, por lote)
    marcar_erro         CARREGADO -> ERRO se o dbt falhar (reprocessar: ctrl.fn_nfe_reprocessar_lote)
    arquivar_lote       processando/<lote> -> processados/<lote>
    health_checks_nfe   lote parado, lote em ERRO, % rejeitados, bronze x silver (checks.yml, pipeline nfe)
    end                 trilha de auditoria + falha o run se alguma task falhou (ADR 0001); pulado quando o run
                        não fez nada (o sensor não achou XML: a maioria dos runs de 10 em 10 min)

Python aqui é só orquestração: toda transformação é SQL (função de ingestão + modelos dbt).
Simular chegada de notas:  make nfe-demo   (ou scripts/nfe/gen_nfe.py --inbox datasource/nfe/inbox)
"""
import os
import sys
from datetime import datetime, timedelta

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator  # type: ignore
from airflow.providers.standard.operators.bash import BashOperator  # type: ignore
from airflow.providers.standard.operators.python import PythonOperator  # type: ignore
from airflow.providers.standard.sensors.filesystem import FileSensor  # type: ignore
from airflow.sdk import DAG, TriggerRule  # type: ignore

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig  # type: ignore
from cosmos.constants import TestBehavior  # type: ignore

from pipelines.commons.audit_logger import consolidate_dag_audit_logs
from pipelines.observability.airflow_callbacks import OBS_DAG_CALLBACKS, OBS_DEFAULT_ARGS
from pipelines.observability.dag_helpers import (DBT_BIN, DBT_PROJECT_DIR, RUN_TS, dbt_load_config, health_checks,
                                                 observed_script)

NFE_DIR = os.getenv("NFE_DIR", "/mnt/datasource/nfe")      # mesmo caminho no Airflow e no Postgres
MAX_ARQUIVOS_LOTE = int(os.getenv("NFE_MAX_ARQUIVOS_LOTE", "5000"))
# Nome do lote = horário do run. RUN_TS e não {{ ts_nodash }}: no Airflow 3 o run manual (`make nfe-demo`,
# botão Trigger) não tem logical_date, e ts_nodash nem existe no contexto
LOTE = RUN_TS
# o resultado do step lotes_pendentes (última linha do stdout do runner = XCom); 0 = nenhum lote (no-op)
LOTE_ID = "{{ ti.xcom_pull(task_ids='lotes_pendentes') or 0 }}"

profile_config = ProfileConfig(
    profile_name="datalab",
    target_name="dev",
    profiles_yml_filepath=f"{DBT_PROJECT_DIR}/profiles.yml",
)
DBT_LOAD = dbt_load_config()   # manifest (rápido) ou dbt ls (fallback)

with DAG(
    dag_id="dag_nfe",
    doc_md=__doc__,
    default_args={
        "owner": "datalab",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        **OBS_DEFAULT_ARGS,
    },
    start_date=datetime(2026, 10, 1),
    schedule=timedelta(minutes=10),
    catchup=False,
    max_active_runs=1,          # um lote por vez: incremental simples e determinístico
    tags=["nfe", "dbt", "sql", "incremental", "observability"],
    **OBS_DAG_CALLBACKS,
) as dag:

    aguardar_xml = FileSensor(
        task_id="aguardar_xml",
        fs_conn_id="fs_default",
        filepath=f"{NFE_DIR}/inbox/*.xml",
        poke_interval=30,
        # 60 s, não 9 min: um run sem arquivo não pode segurar os lotes do Kafka (ADR 0023). Quem chega depois cai
        # no próximo run, então o pior caso do caminho de arquivos continua o mesmo (o agendamento de 10 min).
        timeout=60,
        mode="reschedule",
        # sem arquivos até o timeout -> run SKIPPED (não é falha). No Airflow 3 o soft_fail só converte o
        # TIMEOUT do sensor em skip; um erro real no poke (ex.: conexão fs_default inexistente) agora FALHA a
        # task, em vez de virar um skip silencioso como no 2.9.
        soft_fail=True,
    )

    reservar_lote = BashOperator(
        task_id="reservar_lote",
        bash_command=f"""
            set -euo pipefail
            DST="{NFE_DIR}/processando/{LOTE}"
            mkdir -p "$DST"
            find "{NFE_DIR}/inbox" -maxdepth 1 -name '*.xml' -print0 \\
              | head -z -n {MAX_ARQUIVOS_LOTE} | xargs -0 -r mv -t "$DST"
            # o Postgres (outro container/usuário) precisa ler. Só dá para mudar a permissão do que é nosso:
            # arquivos gerados no host (ex.: Windows via bind mount) têm outro dono e já chegam legíveis (0644).
            chmod a+rx "$DST"
            find "$DST" -maxdepth 1 -name '*.xml' -user "$(id -u)" -exec chmod a+r {{}} +
            N=$(find "$DST" -maxdepth 1 -name '*.xml' | wc -l)
            if [ "$N" -eq 0 ]; then rmdir "$DST"; echo "nada a processar"; exit 99; fi
            echo "lote {LOTE}: $N arquivos em $DST"
        """,
        skip_on_exit_code=99,
    )

    ingerir_bronze = observed_script("ingerir_bronze", "nfe", "nfe/nfe01_ingerir_lote.py", requires="pg",
                                     args=f"--lote {LOTE} --dir {NFE_DIR}/processando/{LOTE}")
    # [lote_id] -> teto do processamento no dbt e na finalização (set_result do step -> XCom). NONE_FAILED: sem
    # arquivo neste run (sensor/reserva pulados), os lotes do Kafka ainda são transformados
    lotes_pendentes = observed_script("lotes_pendentes", "nfe", "nfe/nfe02_lotes_pendentes.py", requires="pg",
                                      trigger_rule=TriggerRule.NONE_FAILED)

    dbt_nfe = DbtTaskGroup(
        group_id="dbt_nfe",
        project_config=ProjectConfig(DBT_PROJECT_DIR, manifest_path=DBT_LOAD["manifest_path"], install_dbt_deps=False),
        profile_config=profile_config,
        execution_config=ExecutionConfig(dbt_executable_path=DBT_BIN),
        render_config=RenderConfig(
            select=["tag:nfe"], exclude=["package:elementary"], load_method=DBT_LOAD["load_method"], emit_datasets=False,
            # 1 tarefa por modelo (`dbt build`: modelo + seus testes) em vez de run + test separados
            test_behavior=TestBehavior.BUILD,
            # testes com 2+ pais (relationships fato->dimensão, reconciliação nota x item) viram tarefas
            # próprias, executadas depois de TODOS os pais. Sem isso, o teste da dimensão roda antes da
            # fato existir ("relation gold.ft_nfe_item does not exist").
            should_detach_multiple_parents_tests=True,
        ),
        operator_args={"vars": {"nfe_lote_max": LOTE_ID}},   # 'vars' é campo templatizado no Cosmos
    )

    finalizar_lote = SQLExecuteQueryOperator(
        task_id="finalizar_lote",
        conn_id="postgres_default",
        sql=f"SELECT ctrl.fn_nfe_finalizar_lotes({LOTE_ID})",
        autocommit=True,
    )

    marcar_erro = SQLExecuteQueryOperator(
        task_id="marcar_erro",
        conn_id="postgres_default",
        sql=f"SELECT ctrl.fn_nfe_finalizar_lotes({LOTE_ID}, 'ERRO', 'falha no dbt: {{{{ run_id }}}}')",
        autocommit=True,
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    arquivar_lote = BashOperator(
        task_id="arquivar_lote",
        bash_command=f"""
            set -euo pipefail
            mkdir -p "{NFE_DIR}/processados"
            mv "{NFE_DIR}/processando/{LOTE}" "{NFE_DIR}/processados/{LOTE}"
        """,
    )

    # NONE_FAILED: os checks rodam depois do lote fechado; um lote com erro deixa o leaf vermelho de qualquer jeito
    data_health = health_checks("nfe", trigger_rule=TriggerRule.NONE_FAILED)
    end = PythonOperator(task_id="end", python_callable=consolidate_dag_audit_logs, op_kwargs={"skip_if_idle": True},
                         trigger_rule=TriggerRule.ALL_DONE)

    aguardar_xml >> reservar_lote >> ingerir_bronze >> lotes_pendentes >> dbt_nfe >> finalizar_lote
    finalizar_lote >> [arquivar_lote, data_health]
    ingerir_bronze >> arquivar_lote          # só arquiva a pasta quando este run reservou uma (senão: pulado)
    dbt_nfe >> marcar_erro
    [arquivar_lote, data_health, marcar_erro] >> end
