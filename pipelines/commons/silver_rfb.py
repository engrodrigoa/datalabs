"""
RFB bronze -> silver (parquet to parquet on S3): the flow shared by rfb03-rfb06.

Each script declares only its contract: the name of every bronze column (f0, f1...), the types of the silver and how the
values are cleaned. This module does the rest, the same way for every entity: list the month's bronze files, skip the
ones the silver already has, download with a size check, convert in batches, validate the schema, upload.
"""
from __future__ import annotations

import os
import time
from datetime import datetime, timezone

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

from pipelines.commons.env_loader import rfb_reference
from pipelines.observability import current_step

BUCKET_BRONZE = "bronze"
BUCKET_SILVER = "silver"
PASTA_TMP = "/mnt/datasource/tmp_silver"
TAMANHO_LOTE = 500_000
FORCAR_REPROCESSAMENTO = os.getenv("RFB_FORCAR_REPROCESSAMENTO", "0") == "1"

SCHEMA_AUDITORIA = {
    "referencia_mes": pl.Int32,
    "_source_file": pl.String,
    "_inserted_at": pl.Datetime("us", "UTC"),
}


# ------------------------------------------------------------------ cleaning rules (every bronze column is text)
def texto(*colunas: str) -> pl.Expr:
    return pl.col(*colunas).str.strip_chars().replace("", None)


def codigo(tamanho: int, *colunas: str) -> pl.Expr:
    """Fixed-width code kept as text: the leading zeros are part of it."""
    return pl.col(*colunas).str.strip_chars().str.zfill(tamanho)


def inteiro(tipo, *colunas: str) -> pl.Expr:
    return pl.col(*colunas).str.strip_chars().cast(tipo, strict=False)


def data(*colunas: str) -> pl.Expr:
    return pl.col(*colunas).str.to_date(format="%Y%m%d", strict=False)


# ------------------------------------------------------------------ contract of the silver
def adicionar_colunas_auditoria(df: pl.DataFrame, nome_arq: str) -> pl.DataFrame:
    return df.with_columns(
        pl.col("referencia_mes").str.replace("-", "").cast(pl.Int32),
        pl.lit(nome_arq).alias("_source_file"),
        pl.lit(datetime.now(timezone.utc)).alias("_inserted_at"),
    )


def validar_schema(df: pl.DataFrame, schema: dict) -> None:
    for nome, tipo in schema.items():
        if nome not in df.columns:
            raise ValueError(f"Coluna obrigatória ausente: {nome}")
        if df.schema[nome] != tipo:
            raise ValueError(f"Coluna {nome}: esperado {tipo}, obtido {df.schema[nome]}")


# ------------------------------------------------------------------ one file
def arquivo_ja_existe_no_silver(s3_client, chave: str) -> bool:
    try:
        s3_client.head_object(Bucket=BUCKET_SILVER, Key=chave)
        return True
    except ClientError as e:
        if e.response.get("Error", {}).get("Code", "") in ("404", "NoSuchKey", "NotFound"):
            return False
        raise


def baixar_arquivo_verificado(s3_client, chave: str, destino: str, logger, max_tentativas: int = 3) -> None:
    """Download from the bronze and compare the size with the object's: a truncated file is downloaded again."""
    esperado = s3_client.head_object(Bucket=BUCKET_BRONZE, Key=chave)["ContentLength"]
    for tentativa in range(1, max_tentativas + 1):
        s3_client.download_file(BUCKET_BRONZE, chave, destino)
        baixado = os.path.getsize(destino)
        if baixado == esperado:
            return
        logger.warning(f"incomplete download of {chave} (attempt {tentativa}/{max_tentativas}): "
                       f"expected {esperado} bytes, got {baixado}")
        time.sleep(2 ** tentativa)
    raise OSError(f"failed to download {chave} fully after {max_tentativas} attempts (expected {esperado} bytes)")


def transformar_lote(lote: pa.RecordBatch, transformar, schema: dict, nome_arq: str) -> pa.Table:
    df = adicionar_colunas_auditoria(transformar(pl.from_arrow(lote)), nome_arq)
    validar_schema(df, schema)
    return df.select(list(schema)).to_arrow()


def converter_para_silver(origem: str, destino: str, transformar, schema: dict, tamanho_lote: int, logger) -> int:
    """Bronze parquet -> silver parquet, one batch in memory at a time. Returns the number of rows."""
    arquivo = pq.ParquetFile(origem)
    nome_arq = os.path.basename(destino).removeprefix("silver_")
    linhas = 0
    with pq.ParquetWriter(destino, pl.DataFrame(schema=schema).to_arrow().schema, compression="snappy") as writer:
        for lote in arquivo.iter_batches(batch_size=tamanho_lote):
            writer.write_table(transformar_lote(lote, transformar, schema, nome_arq))
            linhas += lote.num_rows
            logger.info(f"  ... {linhas}/{arquivo.metadata.num_rows} rows processed ({nome_arq})")
    return linhas


def processar_arquivo(s3_client, chave: str, transformar, schema: dict, tamanho_lote: int, logger,
                      max_tentativas: int = 2) -> int:
    nome_arq = os.path.basename(chave)
    local_bronze = os.path.join(PASTA_TMP, f"bronze_{nome_arq}")
    local_silver = os.path.join(PASTA_TMP, f"silver_{nome_arq}")
    for tentativa in range(1, max_tentativas + 1):
        try:
            baixar_arquivo_verificado(s3_client, chave, local_bronze, logger)
            linhas = converter_para_silver(local_bronze, local_silver, transformar, schema, tamanho_lote, logger)
            s3_client.upload_file(local_silver, BUCKET_SILVER, chave)
            return linhas
        except OSError as e:  # unreadable local file: discard it and download again
            logger.error(f"could not process {nome_arq} (attempt {tentativa}/{max_tentativas}): {e}")
            if tentativa == max_tentativas:
                raise
        finally:
            for caminho in (local_bronze, local_silver):
                if os.path.exists(caminho):
                    os.remove(caminho)


# ------------------------------------------------------------------ one entity
def processar_entidade(s3_client, entidade: str, transformar, schema: dict, logger,
                       tamanho_lote: int = TAMANHO_LOTE) -> None:
    """Every bronze file of the month -> silver, under the same key. Reports the volumes to the step run."""
    os.makedirs(PASTA_TMP, exist_ok=True)
    ref_mes = rfb_reference().replace("-", "")
    prefixo = f"rfb/{entidade}/ref_month={ref_mes}/"
    res = s3_client.list_objects_v2(Bucket=BUCKET_BRONZE, Prefix=prefixo)
    chaves = sorted(obj["Key"] for obj in res.get("Contents", []) if obj["Key"].endswith(".parquet"))
    if not chaves:
        # the bronze must exist when the silver runs: an empty prefix is a failure, not a success with no data
        raise FileNotFoundError(f"no bronze files found at s3://{BUCKET_BRONZE}/{prefixo}")

    step = current_step()
    step.add(files_total=len(chaves)).label(entity=entidade).set(ref_month=int(ref_mes))
    for chave in chaves:
        if not FORCAR_REPROCESSAMENTO and arquivo_ja_existe_no_silver(s3_client, chave):
            logger.info(f"skipping {entidade}: already exists in s3://{BUCKET_SILVER}/{chave}")
            step.add(files_skipped=1)
            continue
        linhas = processar_arquivo(s3_client, chave, transformar, schema, tamanho_lote, logger)
        step.add(files_ok=1, rows_out=linhas)
        logger.info(f"{entidade}: {linhas} rows deployed to s3://{BUCKET_SILVER}/{chave}")
