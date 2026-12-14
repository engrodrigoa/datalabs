import os
from datetime import datetime, timedelta, timezone

import pytest

from pipelines.observability.checks import (
    DEFAULT_CONFIG, evaluate_freshness, evaluate_reconciliation, evaluate_threshold, load_checks,
)

NOW = datetime(2026, 10, 6, 12, tzinfo=timezone.utc)
FRESH = {"severity": "error", "warn_after_hours": 24, "error_after_hours": 48}


@pytest.mark.parametrize("age_h,expected", [(1, "pass"), (30, "warn"), (60, "fail")])
def test_freshness_tiers(age_h, expected):
    status, observed, _, _ = evaluate_freshness(FRESH, NOW - timedelta(hours=age_h), now=NOW)
    assert status == expected
    assert observed == pytest.approx(age_h)


def test_freshness_empty_dataset_fails():
    assert evaluate_freshness(FRESH, None, now=NOW)[0] == "fail"


def test_freshness_with_warn_severity_never_fails():
    status, *_ = evaluate_freshness({**FRESH, "severity": "warn"}, NOW - timedelta(days=30), now=NOW)
    assert status == "warn"


def test_freshness_accepts_dates():
    status, observed, *_ = evaluate_freshness(FRESH, (NOW - timedelta(hours=12)).date(), now=NOW)
    assert status == "pass" and observed == 12


@pytest.mark.parametrize("value,expected", [(0, "pass"), (5, "fail"), (None, "fail")])
def test_threshold_max(value, expected):
    assert evaluate_threshold({"severity": "error", "max": 0}, value)[0] == expected


def test_threshold_min_warn():
    assert evaluate_threshold({"severity": "warn", "min": 27}, 26)[0] == "warn"


@pytest.mark.parametrize("left,right,tol,expected", [
    (100, 100, 0, "pass"), (100, 99, 0, "fail"), (100, 99, 1, "pass"), (0, 0, 0, "pass"),
])
def test_reconciliation(left, right, tol, expected):
    assert evaluate_reconciliation({"severity": "error", "tolerance_pct": tol}, left, right)[0] == expected


def test_config_is_valid():
    checks = load_checks(DEFAULT_CONFIG, "all")
    names = [c["name"] for c in checks]
    assert len(names) == len(set(names)), "duplicated check names"
    for c in checks:
        assert c["type"] in {"freshness", "threshold", "reconciliation", "volume_anomaly"}, c["name"]
        assert c["severity"] in {"warn", "error"}, c["name"]
        if c["type"] == "volume_anomaly":       # no SQL in the YAML: the step is read from the baseline view
            assert c.get("step") and float(c["max_deviation_pct"]) > 0 and not c.get("query"), c["name"]
            continue
        assert c.get("query"), c["name"]
        if c["type"] == "reconciliation":
            assert c.get("compare_query"), c["name"]
        if c["type"] == "freshness":
            assert c.get("warn_after_hours") or c.get("error_after_hours"), c["name"]


def test_pipeline_filter():
    anp = load_checks(DEFAULT_CONFIG, "anp")
    assert anp and all(c["pipeline"] == "anp" for c in anp)


# ------------------------------------------------------------------ volume_anomaly (obs.v_step_volume_baseline)
from pipelines.observability.checks import evaluate_volume_anomaly  # noqa: E402

VOL = {"severity": "warn", "pipeline": "rfb", "step": "landing_empresas", "max_deviation_pct": 20, "min_history": 5}


def test_volume_without_any_run_is_skipped_not_failed():
    status, observed, _, msg = evaluate_volume_anomaly(VOL, None)
    assert (status, observed) == ("skipped", None) and "no successful run" in msg


def test_volume_judges_only_once_the_baseline_has_enough_runs():
    status, _, _, msg = evaluate_volume_anomaly(VOL, (100, 1000, -90.0, 2))
    assert status == "skipped" and "2 of the 5" in msg              # a -90% on two runs is not judged yet


@pytest.mark.parametrize("deviation,severity,expected", [
    (-5.0, "warn", "pass"), (19.9, "error", "pass"),
    (-20.1, "warn", "warn"), (-87.5, "error", "fail"), (45.0, "error", "fail"),   # a spike is an anomaly too
])
def test_volume_band(deviation, severity, expected):
    status, observed, _, msg = evaluate_volume_anomaly({**VOL, "severity": severity}, (900, 1000, deviation, 10))
    assert (status, observed) == (expected, deviation)
    assert "rfb.landing_empresas" in msg and "median 1,000 of the last 10 runs" in msg


def test_volume_after_runs_that_loaded_nothing():
    assert evaluate_volume_anomaly(VOL, (0, 0, None, 6))[0] == "pass"
    assert evaluate_volume_anomaly({**VOL, "severity": "error"}, (50, 0, None, 6))[0] == "fail"


@pytest.mark.skipif(not os.getenv("CHECKS_TEST_DSN"), reason="set CHECKS_TEST_DSN to run against a real Postgres")
def test_volume_check_reads_the_baseline_view():
    """The real path: audit rows -> obs.v_step_volume_baseline -> bind-parameter query -> verdict."""
    import psycopg2

    from pipelines.observability.checks import run_check

    conn = psycopg2.connect(os.environ["CHECKS_TEST_DSN"])
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM audit.pipeline_step_runs WHERE pipeline = 'test_vol'")
            # 8 normal runs (~1000 rows), a skipped run (99: must not count), then a run with a third of the volume
            rows = [(1000 + i, "success", 0) for i in range(8)] + [(0, "skipped", 99), (330, "success", 0)]
            for n, (rows_out, status, code) in enumerate(rows):
                cur.execute("""INSERT INTO audit.pipeline_step_runs
                                 (step_run_id, pipeline, step, status, exit_code, rows_out, started_at)
                               VALUES (gen_random_uuid(), 'test_vol', 'landing', %s, %s, %s,
                                       now() - make_interval(hours => %s))""", (status, code, rows_out, 100 - n))
        conn.commit()
        check = {"name": "t", "pipeline": "test_vol", "type": "volume_anomaly", "severity": "error",
                 "step": "landing", "max_deviation_pct": 20}
        r = run_check(conn, check)
        assert r.status == "fail" and r.observed_value == pytest.approx(-67.1, abs=0.1)
        assert "of the last 8 runs" in r.message                    # the skipped run is not in the baseline
    finally:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM audit.pipeline_step_runs WHERE pipeline = 'test_vol'")
        conn.commit()
        conn.close()


# ------------------------------------------------------------------ the number the docs quote
def test_docs_quote_the_real_number_of_checks():
    """README, CLAUDE.md and docs/observability.md say how many checks run: a drifted number is a wrong claim."""
    import re
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    cfg = load_checks(DEFAULT_CONFIG, "all")
    total, suspended = len(cfg), sum(1 for c in cfg if c.get("suspended"))
    quoted = {
        "README.md": r"(\d+) checks on a schedule",
        "docs/observability.md": r"^(\d+) checks run at the end of every pipeline",
        "CLAUDE.md": r"Current state: (\d+) checks, (\d+) suspended",
    }
    for path, pattern in quoted.items():
        m = re.search(pattern, (root / path).read_text(encoding="utf-8"), flags=re.M)
        assert m, f"{path}: sentence with the number of checks not found ({pattern})"
        assert int(m.group(1)) == total, f"{path} says {m.group(1)} checks, checks.yml has {total}"
        if m.lastindex == 2:
            assert int(m.group(2)) == suspended, f"{path} says {m.group(2)} suspended, checks.yml has {suspended}"
