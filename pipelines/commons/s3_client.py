import logging
import sys
import time

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, EndpointConnectionError

#=============================================================================================================
#===================================
# env loader - connection setup
#===================================
from pipelines.commons.env_loader import (
    validate_env, MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, REQUIRED_BUCKETS
)
from pipelines.commons.dependencies import DependencyUnavailable
from pipelines.commons.logger import get_logger, log_event
logger = get_logger("S3_CLIENT")
#=============================================================================================================

# endpoint resolution lives only in env_loader (no duplicated docker detection here)



def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(retries={"max_attempts": 5, "mode": "standard"}, connect_timeout=10, read_timeout=120),
    )

def ensure_bucket_exists(s3_client, bucket_name: str):
    try:
        s3_client.head_bucket(Bucket=bucket_name)
    except ClientError as e:
        error_code = e.response.get("Error", {}).get("Code", "")
        if error_code in ("404", "NoSuchBucket"):
            s3_client.create_bucket(Bucket=bucket_name)
            logger.info(f"bucket created [{bucket_name}]")
        else:
            raise


def ensure_buckets_exist(bucket_names: list = None):
    buckets = bucket_names or REQUIRED_BUCKETS
    s3 = get_s3_client()
    for bucket in buckets:
        ensure_bucket_exists(s3, bucket)
        logger.info(f"bucket ok [{bucket}]")
        
def check_s3_connection() -> float:
    """List the buckets and make sure the required ones exist. Returns the latency in ms; raises
    DependencyUnavailable with the real cause.

    The single implementation behind the runner's preflight (`--requires s3`) and test_s3_connection().
    """
    try:
        validate_env({"MINIO_ENDPOINT": MINIO_ENDPOINT, "MINIO_ACCESS_KEY": MINIO_ACCESS_KEY,
                      "MINIO_SECRET_KEY": MINIO_SECRET_KEY})
    except EnvironmentError as exc:
        raise DependencyUnavailable("s3", str(exc), "EnvironmentError") from None
    started = time.perf_counter()
    try:
        s3 = get_s3_client()
        s3.list_buckets()
        for bucket in REQUIRED_BUCKETS:
            ensure_bucket_exists(s3, bucket)
    except EndpointConnectionError as exc:
        raise _unavailable("cannot reach the object store", exc) from None
    except ClientError as exc:
        raise _unavailable("the object store rejected the request (credentials/buckets)", exc) from None
    except Exception as exc:  # noqa: BLE001
        raise _unavailable("unexpected S3 error", exc) from None
    return round((time.perf_counter() - started) * 1000, 1)


def _unavailable(what: str, exc: Exception) -> DependencyUnavailable:
    return DependencyUnavailable("s3", f"{what} at {MINIO_ENDPOINT}: {str(exc).strip()}", type(exc).__name__)


def test_s3_connection():
    """Fail fast before any work: ONE event on failure (with the real cause), silent on success.

    Scripts run through the observability runner declare `requires=("s3",)` in the DAG instead of calling this.
    """
    try:
        latency_ms = check_s3_connection()
    except DependencyUnavailable as exc:
        # the cause goes in the ERROR line itself: at DEBUG it would never reach the task log
        log_event(logger, "s3_connection_failed", exc.cause, level=logging.ERROR,
                  endpoint=MINIO_ENDPOINT, error_type=exc.error_type)
        sys.exit(1)
    log_event(logger, "s3_connected", f"connected to {MINIO_ENDPOINT}", level=logging.DEBUG,
              endpoint=MINIO_ENDPOINT, buckets=list(REQUIRED_BUCKETS), latency_ms=latency_ms)
    return True