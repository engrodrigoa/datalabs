"""RFB estabelecimentos: bronze -> silver. The flow is in pipelines/commons/silver_rfb.py."""
import os
import sys

import polars as pl

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))

from pipelines.commons.logger import get_logger
from pipelines.commons.s3_client import get_s3_client
from pipelines.commons.silver_rfb import SCHEMA_AUDITORIA, codigo, data, inteiro, processar_entidade, texto

logger = get_logger("rfb_silver_estabelecimentos")
TAMANHO_LOTE = int(os.getenv("RFB_ESTABELECIMENTOS_BATCH_SIZE", "500000"))

COLUNAS = {
    "f0": "cnpj_basico", "f1": "cnpj_ordem", "f2": "cnpj_dv",
    "f3": "identificador_matriz_filial", "f4": "nome_fantasia", "f5": "situacao_cadastral",
    "f6": "data_situacao_cadastral", "f7": "motivo_situacao_cadastral", "f8": "nome_cidade_exterior",
    "f9": "pais", "f10": "data_inicio_atividade", "f11": "cnae_fiscal_principal",
    "f12": "cnae_fiscal_secundaria", "f13": "tipo_logradouro", "f14": "logradouro",
    "f15": "numero", "f16": "complemento", "f17": "bairro", "f18": "cep",
    "f19": "uf", "f20": "municipio", "f21": "ddd_1", "f22": "telefone_1",
    "f23": "ddd_2", "f24": "telefone_2", "f25": "ddd_fax", "f26": "fax",
    "f27": "correio_eletronico", "f28": "situacao_especial", "f29": "data_situacao_especial",
}

# text by default; only the columns with another type are listed
SCHEMA = {
    **dict.fromkeys(COLUNAS.values(), pl.String),
    "cnpj_completo": pl.String,
    "identificador_matriz_filial": pl.Int8,
    "situacao_cadastral": pl.Int8,
    "motivo_situacao_cadastral": pl.Int32,
    "pais": pl.Int32,
    "municipio": pl.Int32,
    "data_situacao_cadastral": pl.Date,
    "data_inicio_atividade": pl.Date,
    "data_situacao_especial": pl.Date,
    **SCHEMA_AUDITORIA,
}


def transformar(df: pl.DataFrame) -> pl.DataFrame:
    return df.rename(COLUNAS).with_columns(
        codigo(8, "cnpj_basico"),
        codigo(4, "cnpj_ordem"),
        codigo(2, "cnpj_dv"),
        (codigo(8, "cnpj_basico") + codigo(4, "cnpj_ordem") + codigo(2, "cnpj_dv")).alias("cnpj_completo"),
        inteiro(pl.Int8, "identificador_matriz_filial", "situacao_cadastral"),
        inteiro(pl.Int32, "motivo_situacao_cadastral", "pais", "municipio"),
        data("data_situacao_cadastral", "data_inicio_atividade", "data_situacao_especial"),
        texto("nome_fantasia", "tipo_logradouro", "logradouro", "numero", "complemento", "bairro"),
        texto("uf").str.to_uppercase(),
        texto("correio_eletronico").str.to_lowercase(),
        pl.col("cep").str.replace_all(r"\D", "").str.zfill(8),
    )


if __name__ == "__main__":
    processar_entidade(get_s3_client(), "estabelecimentos", transformar, SCHEMA, logger, TAMANHO_LOTE)
