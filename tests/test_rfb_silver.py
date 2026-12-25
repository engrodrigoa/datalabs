"""RFB bronze -> silver: the shared flow (silver_rfb) with a real contract (empresas), on an in-memory S3."""
import io

import polars as pl
import pytest

from pipelines.commons import silver_rfb
from pipelines.commons.logger import get_logger
from pipelines.rfb import rfb05_s3_silver_empresas as empresas

KEY = "rfb/empresas/ref_month=202608/empresas0.parquet"
BRONZE = pl.DataFrame({
    "f0": ["123", " 45 "], "f1": [" São João ", ""], "f2": ["2062", "abc"], "f3": ["49", ""], "f4": ["1000,50", ""],
    "f5": ["05", "300"], "f6": ["", "GOIÁS"], "referencia_mes": ["2026-08", "2026-08"],
})


@pytest.fixture
def s3(tmp_path, monkeypatch):
    import boto3
    from moto import mock_aws

    monkeypatch.setenv("RFB_REF_MONTH", "2026-08")
    monkeypatch.setattr(silver_rfb, "PASTA_TMP", str(tmp_path))
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="bronze")
        client.create_bucket(Bucket="silver")
        yield client


def _run(s3):
    silver_rfb.processar_entidade(s3, "empresas", empresas.transformar, empresas.SCHEMA, get_logger("t"))


def test_bronze_file_becomes_a_typed_silver_file_once(s3, tmp_path):
    buffer = io.BytesIO()
    BRONZE.write_parquet(buffer)
    s3.put_object(Bucket="bronze", Key=KEY, Body=buffer.getvalue())

    _run(s3)
    first = s3.get_object(Bucket="silver", Key=KEY)
    df = pl.read_parquet(io.BytesIO(first["Body"].read()))
    assert dict(df.schema) == empresas.SCHEMA
    assert df["cnpj_basico"].to_list() == ["00000123", "00000045"]
    assert df["razao_social"].to_list() == ["São João", None]        # trimmed; blank -> null
    assert df["natureza_juridica"].to_list() == [2062, None]         # not a number -> null, never a failed load
    assert df["capital_social"].to_list() == [1000.5, None]
    assert df["referencia_mes"].to_list() == [202608, 202608]
    assert list(tmp_path.iterdir()) == []                            # no temporary file left

    _run(s3)                                                         # a re-run keeps what already landed
    assert s3.head_object(Bucket="silver", Key=KEY)["ETag"] == first["ETag"]    # a rewrite changes _inserted_at


def test_empty_bronze_is_a_failure(s3):
    with pytest.raises(FileNotFoundError, match="no bronze files"):
        _run(s3)
