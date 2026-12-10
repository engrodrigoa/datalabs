"""
NF-e — o que o dbt vai transformar neste run (dag_nfe.lotes_pendentes): o maior lote CARREGADO, de qualquer origem.

Os lotes chegam por dois caminhos (ADR 0023): a pasta (ingerir_bronze, neste mesmo run) e o Kafka (nfe-stream-consumer,
a qualquer momento). O dbt transforma todos os CARREGADO até um teto (`nfe_lote_max`, ADR 0006) e a finalização fecha
os mesmos: este step fixa esse teto. Um lote do Kafka que chegar depois do teto fica para o próximo run.

    resultado (XCom)   lote_id máximo -> `nfe_lote_max` do dbt e da finalização
    step run           metrics.lotes (pendentes), lotes_kafka, lotes_arquivo, espera_max_s (o mais antigo)

Saída: 0 há o que transformar | 99 nenhum lote pendente (o resto do run é pulado)
"""
from __future__ import annotations

import sys

from pipelines.commons.logger import get_logger, log_event
from pipelines.observability import current_step

logger = get_logger("nfe02_lotes_pendentes")
EXIT_OK, EXIT_NOTHING = 0, 99

PENDENTES_SQL = """
    SELECT max(lote_id), count(*), count(*) FILTER (WHERE origem = 'kafka'), count(*) FILTER (WHERE origem = 'arquivo'),
           extract(epoch FROM now() - min(carregado_em))
    FROM ctrl.nfe_lote WHERE status = 'CARREGADO'"""


def decide(row) -> int:
    lote_max, total, kafka, arquivo, espera_s = row
    if not total:
        log_event(logger, "nfe_sem_lotes_pendentes", "nenhum lote CARREGADO: nada para o dbt")
        return EXIT_NOTHING
    step = current_step()
    step.set(lotes=total, lotes_kafka=kafka, lotes_arquivo=arquivo, espera_max_s=round(float(espera_s or 0), 1))
    log_event(logger, "nfe_lotes_pendentes", f"{total} lote(s) para o dbt até o lote {lote_max} "
              f"({kafka} do Kafka, {arquivo} de arquivos; o mais antigo espera há {float(espera_s or 0):.0f}s)",
              lote_max=lote_max, lotes=total, lotes_kafka=kafka, lotes_arquivo=arquivo)
    step.set_result(lote_max)
    return EXIT_OK


def main() -> int:
    from pipelines.commons.dw_client import get_pg_connection

    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(PENDENTES_SQL)
            row = cur.fetchone()
    finally:
        conn.close()
    return decide(row)


if __name__ == "__main__":
    sys.exit(main())
