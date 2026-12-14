"""
NF-e — ingestão de um lote reservado na bronze (dag_nfe.ingerir_bronze), 100% em SQL.

A transformação é a função PL/pgSQL ctrl.fn_nfe_ingerir_lote (pg_read_file -> landing_nfe.nfe_xml, ADR 0006). Este
script só a chama pelo runner de observabilidade, para o lote virar um step como qualquer outra carga:

    audit.pipeline_step_runs   files_total (arquivos do lote), files_ok / rows_out (carregados),
                               rows_rejected (XML inválido: quarentena em ctrl.nfe_arquivo_rejeitado),
                               metrics.lote_id / metrics.reenvios
    evento                     nfe_lote_ingerido | nfe_lote_sem_arquivos_validos

O lote_id chega ao dbt como resultado do step (current_step().set_result): o runner o imprime como última linha
do stdout, que é o que o BashOperator empurra para o XCom (`nfe_lote_max` do Cosmos).

    python -m pipelines.observability.run nfe pipelines/nfe/nfe01_ingerir_lote.py --requires pg \
        -- --lote <nome> --dir <pasta vista pelo Postgres>

Saída: 0 lote carregado (mesmo com rejeitados: a tendência é o check nfe_rejected_files_pct)
       1 nenhum arquivo válido no lote (a função fecha o lote como PROCESSADO; o step fica vermelho)
Retry é seguro: a função devolve o mesmo lote quando ele já está CARREGADO/PROCESSADO.
"""
from __future__ import annotations

import argparse
import logging
import sys

from pipelines.commons.logger import airflow_context, get_logger, log_event
from pipelines.observability import current_step

logger = get_logger("nfe01_ingerir_lote")
EXIT_OK, EXIT_FAILED = 0, 1

INGEST_SQL = "SELECT ctrl.fn_nfe_ingerir_lote(%s, %s, %s)"
LOTE_SQL = """SELECT lote_id, status, qtd_arquivos, qtd_carregados, qtd_rejeitados, qtd_reenvios
                FROM ctrl.nfe_lote WHERE lote_id = %s"""


def ingest(conn, nome_lote: str, diretorio: str, dag_run_id: str | None = None) -> dict:
    """Chama a função de ingestão e devolve a linha de controle do lote."""
    with conn.cursor() as cur:
        cur.execute(INGEST_SQL, (nome_lote, diretorio, dag_run_id))
        lote_id = cur.fetchone()[0]
        cur.execute(LOTE_SQL, (lote_id,))
        lote = dict(zip([d[0] for d in cur.description], cur.fetchone()))
    conn.commit()
    return lote


def report(lote: dict) -> int:
    """Volumes no step, um evento, e o lote_id como resultado (só quando algo carregou)."""
    total, ok = lote["qtd_arquivos"] or 0, lote["qtd_carregados"] or 0
    rejected, resends = lote["qtd_rejeitados"] or 0, lote["qtd_reenvios"] or 0
    step = current_step()
    step.add(files_total=total, files_ok=ok, rows_out=ok, rows_rejected=rejected)
    step.set(lote_id=lote["lote_id"], reenvios=resends)
    if ok == 0:
        log_event(logger, "nfe_lote_sem_arquivos_validos",
                  f"lote {lote['lote_id']}: nenhum dos {total} arquivos é um XML válido "
                  "(motivos em ctrl.nfe_arquivo_rejeitado)", level=logging.ERROR,
                  lote_id=lote["lote_id"], arquivos=total)
        return EXIT_FAILED
    log_event(logger, "nfe_lote_ingerido",
              f"lote {lote['lote_id']}: {ok} de {total} arquivos carregados, {rejected} rejeitados, {resends} reenvios",
              lote_id=lote["lote_id"], arquivos=total, carregados=ok, rejeitados=rejected, reenvios=resends)
    step.set_result(lote["lote_id"])
    return EXIT_OK


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--lote", required=True, help="nome do lote (pasta em processando/)")
    parser.add_argument("--dir", required=True, help="pasta do lote, como o Postgres a vê")
    args = parser.parse_args(argv)

    from pipelines.commons.dw_client import get_pg_connection

    conn = get_pg_connection()
    try:
        lote = ingest(conn, args.lote, args.dir, airflow_context().get("run_id"))
    finally:
        conn.close()
    return report(lote)


if __name__ == "__main__":
    sys.exit(main())
