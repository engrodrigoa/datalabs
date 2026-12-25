"""RFB empresas: bronze -> silver. The flow is in pipelines/commons/silver_rfb.py."""
import os
import sys

import polars as pl

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))

from pipelines.commons.logger import get_logger
from pipelines.commons.s3_client import get_s3_client
from pipelines.commons.silver_rfb import SCHEMA_AUDITORIA, codigo, inteiro, processar_entidade, texto

logger = get_logger("rfb_silver_empresas")
TAMANHO_LOTE = int(os.getenv("RFB_EMPRESAS_BATCH_SIZE", "500000"))

COLUNAS = {
    "f0": "cnpj_basico",
    "f1": "razao_social",
    "f2": "natureza_juridica",
    "f3": "qualificacao_responsavel",
    "f4": "capital_social",
    "f5": "porte_empresa",
    "f6": "ente_federativo_responsavel",
}

# text by default; only the columns with another type are listed
SCHEMA = {
    **dict.fromkeys(COLUNAS.values(), pl.String),
    "natureza_juridica": pl.Int32,
    "qualificacao_responsavel": pl.Int32,
    "capital_social": pl.Float64,
    "porte_empresa": pl.Int8,
    **SCHEMA_AUDITORIA,
}


def transformar(df: pl.DataFrame) -> pl.DataFrame:
    return df.rename(COLUNAS).with_columns(
        codigo(8, "cnpj_basico"),
        texto("razao_social", "ente_federativo_responsavel"),
        inteiro(pl.Int32, "natureza_juridica", "qualificacao_responsavel"),
        inteiro(pl.Int8, "porte_empresa"),
        pl.col("capital_social").str.replace(",", ".").str.strip_chars().cast(pl.Float64, strict=False),
    )


if __name__ == "__main__":
    processar_entidade(get_s3_client(), "empresas", transformar, SCHEMA, logger, TAMANHO_LOTE)
