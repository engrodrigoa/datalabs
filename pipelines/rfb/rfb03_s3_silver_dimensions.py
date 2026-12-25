"""RFB domain tables and Simples: bronze -> silver. The flow is in pipelines/commons/silver_rfb.py."""
import os
import sys
from functools import partial

import polars as pl

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))

from pipelines.commons.logger import get_logger
from pipelines.commons.s3_client import get_s3_client
from pipelines.commons.silver_rfb import SCHEMA_AUDITORIA, codigo, data, processar_entidade, texto

logger = get_logger("rfb_silver_dims")

# entity -> type of its code. The CNAE stays text: its leading zeros are part of the code.
DOMINIOS = {
    "cnaes": pl.String,
    "motivos": pl.Int32,
    "municipios": pl.Int32,
    "naturezas": pl.Int32,
    "paises": pl.Int32,
    "qualificacoes": pl.Int32,
}

COLUNAS_SIMPLES = {
    "f0": "cnpj_basico",
    "f1": "opcao_simples",
    "f2": "data_opcao_simples",
    "f3": "data_exclusao_simples",
    "f4": "opcao_mei",
    "f5": "data_opcao_mei",
    "f6": "data_exclusao_mei",
}

SCHEMA_SIMPLES = {
    "cnpj_basico": pl.String,
    "opcao_simples": pl.String,
    "data_opcao_simples": pl.Date,
    "data_exclusao_simples": pl.Date,
    "opcao_mei": pl.String,
    "data_opcao_mei": pl.Date,
    "data_exclusao_mei": pl.Date,
    **SCHEMA_AUDITORIA,
}


def transformar_dominio(df: pl.DataFrame, tipo_codigo) -> pl.DataFrame:
    return df.rename({"f0": "codigo", "f1": "descricao"}).with_columns(
        pl.col("codigo").str.strip_chars().cast(tipo_codigo, strict=False),
        texto("descricao"),
    )


def transformar_simples(df: pl.DataFrame) -> pl.DataFrame:
    return df.rename(COLUNAS_SIMPLES).with_columns(
        codigo(8, "cnpj_basico"),
        texto("opcao_simples", "opcao_mei"),
        data("data_opcao_simples", "data_exclusao_simples", "data_opcao_mei", "data_exclusao_mei"),
    )


def executar():
    s3_client = get_s3_client()
    for entidade, tipo in DOMINIOS.items():
        schema = {"codigo": tipo, "descricao": pl.String, **SCHEMA_AUDITORIA}
        processar_entidade(s3_client, entidade, partial(transformar_dominio, tipo_codigo=tipo), schema, logger)
    processar_entidade(s3_client, "simples", transformar_simples, SCHEMA_SIMPLES, logger)


if __name__ == "__main__":
    executar()
