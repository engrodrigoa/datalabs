"""Dependency preflight (pipelines/commons/dependencies.py): one check per service, the cause in the exception."""
import os

import pytest

from pipelines.commons import dependencies as dep
from pipelines.commons import dw_client, s3_client


def test_parse_requires_keeps_order_and_drops_duplicates():
    assert dep.parse_requires("s3, pg,s3") == ("s3", "pg")
    assert dep.parse_requires("") == ()
    assert dep.parse_requires(None) == ()


def test_parse_requires_rejects_an_unknown_service():
    # ollama is deliberately not a preflight: lc06/rtc04 skip (99) when the optional LLM layer is down
    with pytest.raises(ValueError, match="ollama"):
        dep.parse_requires("pg,ollama")


def test_check_all_stops_at_the_first_failure(monkeypatch):
    called = []

    def fake(name):
        called.append(name)
        if name == "pg":
            raise dep.DependencyUnavailable("pg", "connection refused", "OperationalError")
        return 1.0

    monkeypatch.setattr(dep, "check", fake)
    with pytest.raises(dep.DependencyUnavailable) as exc:
        dep.check_all(("pg", "s3"))
    assert called == ["pg"]                       # the root cause only: s3 is not checked after pg failed
    assert exc.value.dependency == "pg" and exc.value.cause == "connection refused"


def test_pg_failure_carries_the_real_cause(monkeypatch):
    def boom():
        raise RuntimeError('database "nope" does not exist')

    monkeypatch.setattr(dw_client, "get_pg_connection", boom)
    monkeypatch.setattr(dw_client, "validate_env", lambda _vars: None)
    with pytest.raises(dep.DependencyUnavailable) as exc:
        dw_client.check_pg_connection()
    assert exc.value.dependency == "pg" and exc.value.error_type == "RuntimeError"
    assert 'database "nope" does not exist' in exc.value.cause


def test_missing_settings_are_a_dependency_failure_not_a_crash(monkeypatch):
    def missing(_vars):
        raise EnvironmentError("[env_loader] missing variables: ['DB_PASS']")

    monkeypatch.setattr(dw_client, "validate_env", missing)
    with pytest.raises(dep.DependencyUnavailable) as exc:
        dw_client.check_pg_connection()
    assert "DB_PASS" in exc.value.cause and exc.value.error_type == "EnvironmentError"


@pytest.mark.skipif(not os.getenv("CHECKS_TEST_DSN"), reason="set CHECKS_TEST_DSN to run against a real Postgres")
def test_pg_check_against_a_real_database(monkeypatch):
    import psycopg2

    monkeypatch.setattr(dw_client, "get_pg_connection", lambda: psycopg2.connect(os.environ["CHECKS_TEST_DSN"]))
    monkeypatch.setattr(dw_client, "validate_env", lambda _vars: None)
    assert dw_client.check_pg_connection() >= 0


def _s3_env(monkeypatch, endpoint=None):
    monkeypatch.setattr(s3_client, "MINIO_ENDPOINT", endpoint)
    monkeypatch.setattr(s3_client, "MINIO_ACCESS_KEY", "test")
    monkeypatch.setattr(s3_client, "MINIO_SECRET_KEY", "test")
    monkeypatch.setattr(s3_client, "REQUIRED_BUCKETS", ["landing", "audit"])
    monkeypatch.setattr(s3_client, "validate_env", lambda _vars: None)


def test_s3_check_creates_the_required_buckets(monkeypatch):
    moto = pytest.importorskip("moto")
    import boto3

    _s3_env(monkeypatch)
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    with moto.mock_aws():
        assert s3_client.check_s3_connection() >= 0
        names = {b["Name"] for b in boto3.client("s3", region_name="us-east-1").list_buckets()["Buckets"]}
    assert names == {"landing", "audit"}


def test_s3_unreachable_names_the_endpoint(monkeypatch):
    from botocore.exceptions import EndpointConnectionError

    _s3_env(monkeypatch, endpoint="http://silo.invalid:9000")

    class Unreachable:
        def list_buckets(self):
            raise EndpointConnectionError(endpoint_url="http://silo.invalid:9000")

    monkeypatch.setattr(s3_client, "get_s3_client", Unreachable)
    with pytest.raises(dep.DependencyUnavailable) as exc:
        s3_client.check_s3_connection()
    assert exc.value.dependency == "s3" and exc.value.error_type == "EndpointConnectionError"
    assert exc.value.cause.startswith("cannot reach the object store at http://silo.invalid:9000")


def test_legacy_s3_check_keeps_its_event_and_exits(monkeypatch):
    import logging

    _s3_env(monkeypatch, endpoint="http://silo.invalid:9000")
    monkeypatch.setattr(s3_client, "check_s3_connection",
                        lambda: (_ for _ in ()).throw(dep.DependencyUnavailable("s3", "refused", "X")))
    seen = []
    monkeypatch.setattr(s3_client, "log_event",
                        lambda _l, event, msg, level=logging.INFO, **kw: seen.append((event, msg, level)))
    with pytest.raises(SystemExit):
        s3_client.test_s3_connection()
    assert seen == [("s3_connection_failed", "refused", logging.ERROR)]
