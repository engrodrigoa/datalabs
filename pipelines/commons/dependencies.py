"""
Reachability of the lab's shared services: one implementation for every caller.

    pg   the DW (Postgres): SELECT 1                                   -> dw_client.check_pg_connection
    s3   the object store: list_buckets + the required buckets exist   -> s3_client.check_s3_connection

The observability runner checks them BEFORE a step runs (`--requires pg,s3`, declared per task in the DAG with
`observed_script(..., requires=...)`). A dependency that is down fails the step in ONE event
(`dependency_unavailable`, with the real cause) and exit code 75, before the script does any work, instead of a
stack trace somewhere inside it.

75 is EX_TEMPFAIL (sysexits.h): a temporary failure where a retry makes sense, which is what the task retry does.

Only the base stack is checked here. Optional layers (Ollama, profile `ai`) stay optional: lc06 / rtc04 skip
(exit 99) when the LLM is not up, and a preflight would turn that deliberate skip into a failure.
"""
from __future__ import annotations

EXIT_DEPENDENCY_UNAVAILABLE = 75
KNOWN = ("pg", "s3")


class DependencyUnavailable(Exception):
    def __init__(self, dependency: str, cause: str, error_type: str | None = None):
        super().__init__(f"{dependency}: {cause}")
        self.dependency, self.cause, self.error_type = dependency, cause, error_type


def parse_requires(value: str | None) -> tuple[str, ...]:
    """'pg, s3' -> ('pg', 's3'): order kept, duplicates dropped, unknown names rejected."""
    names = tuple(dict.fromkeys(n.strip() for n in (value or "").split(",") if n.strip()))
    unknown = [n for n in names if n not in KNOWN]
    if unknown:
        raise ValueError(f"unknown dependency {unknown}: use {', '.join(KNOWN)}")
    return names


def check(name: str) -> float:
    """Check one dependency. Returns its latency in ms; raises DependencyUnavailable with the cause."""
    # imported here: dw_client and s3_client import this module (for the exception), and a step that needs
    # only one of them should not pay for the other's driver
    if name == "pg":
        from pipelines.commons.dw_client import check_pg_connection
        return check_pg_connection()
    if name == "s3":
        from pipelines.commons.s3_client import check_s3_connection
        return check_s3_connection()
    raise ValueError(f"unknown dependency {name!r}: use {', '.join(KNOWN)}")


def check_all(names) -> dict[str, float]:
    """Check in the declared order and stop at the first failure (the root cause)."""
    return {name: check(name) for name in names}
