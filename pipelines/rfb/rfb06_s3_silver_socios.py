"""RFB socios: bronze -> silver. The flow is in pipelines/commons/silver_rfb.py."""
import os
import sys

import polars as pl

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))

from pipelines.commons.logger import get_logger
from pipelines.commons.s3_client import get_s3_client
from pipelines.commons.silver_rfb import SCHEMA_AUDITORIA, codigo, data, inteiro, processar_entidade, texto

logger = get_logger("rfb_silver_socios")
TAMANHO_LOTE = int(os.getenv("RFB_SOCIOS_BATCH_SIZE", "500000"))

COLUNAS = {
    "f0": "cnpj_basico",
    "f1": "identificador_socio",
    "f2": "nome_socio_razao_social",
    "f3": "cnpj_cpf_socio",
    "f4": "qualificacao_socio",
    "f5": "data_entrada_sociedade",
    "f6": "pais",
    "f7": "representante_legal",
    "f8": "nome_representante",
    "f9": "qualificacao_representante_legal",
    "f10": "faixa_etaria",
}

# text by default; only the columns with another type are listed
SCHEMA = {
    **dict.fromkeys(COLUNAS.values(), pl.String),
    "identificador_socio": pl.Int8,
    "qualificacao_socio": pl.Int32,
    "data_entrada_sociedade": pl.Date,
    "pais": pl.Int32,
    "qualificacao_representante_legal": pl.Int32,
    "faixa_etaria": pl.Int8,
    **SCHEMA_AUDITORIA,
}


def transformar(df: pl.DataFrame) -> pl.DataFrame:
    return df.rename(COLUNAS).with_columns(
        codigo(8, "cnpj_basico"),
        texto("nome_socio_razao_social", "cnpj_cpf_socio", "representante_legal", "nome_representante"),
        inteiro(pl.Int8, "identificador_socio", "faixa_etaria"),
        inteiro(pl.Int32, "qualificacao_socio", "pais", "qualificacao_representante_legal"),
        data("data_entrada_sociedade"),
    )


if __name__ == "__main__":
    processar_entidade(get_s3_client(), "socios", transformar, SCHEMA, logger, TAMANHO_LOTE)
