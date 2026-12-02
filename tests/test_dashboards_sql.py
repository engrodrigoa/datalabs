"""
Executes every SQL query of the provisioned Grafana dashboards against Postgres, as the
read-only role Grafana uses (catches typos, missing grants and schema drift in the views).

Runs only when DASHBOARD_SQL_DSN_DW is set, e.g.
  DASHBOARD_SQL_DSN_DW=postgresql://grafana_ro:pwd@localhost:5432/datalab \
  DASHBOARD_SQL_DSN_AIRFLOW=postgresql://grafana_ro:pwd@localhost:5432/airflow  pytest tests/test_dashboards_sql.py

Lab-only relations (LAB_ONLY): built by a pipeline the CI does not run. A query that reads one is skipped only
where that relation does not exist, so it runs for real against a lab that has it. The list is closed: any other
missing relation still fails.
"""
import json
import os
import re
from pathlib import Path

import pytest

DASHBOARDS = sorted((Path(__file__).resolve().parents[1] / "grafana" / "dashboards").glob("*.json"))
DSN = {"dw": os.getenv("DASHBOARD_SQL_DSN_DW"), "airflow_meta": os.getenv("DASHBOARD_SQL_DSN_AIRFLOW")}

# dbt tag:rtc reads ref_rtc, which only rtc01 (git + Flyway replay of the Receita's repo) and rtc02 create: the CI
# does not fetch an external repo on every PR, so these never exist there (RTC board, row 6 "Aderência").
LAB_ONLY = ("gold.ag_nfe_aderencia_rtc_mensal",)


def grafana_macros(sql: str) -> str:
    sql = re.sub(r"\$__timeFilter\(([^)]+)\)", r"\1 BETWEEN now() - interval '30 days' AND now()", sql)
    sql = re.sub(r"\$__timeGroupAlias\(([^,]+),\s*'?[^)']+'?\)", r"date_trunc('hour', \1) AS time", sql)
    sql = sql.replace("$pipeline", "'anp','rfb','lc214','obs'")
    sql = sql.replace("$uf", "'GO','SP'")
    return sql


def sql_targets():
    for path in DASHBOARDS:
        dash = json.loads(path.read_text(encoding="utf-8"))
        for panel in dash["panels"]:
            for t in panel.get("targets", []):
                if t.get("rawSql"):
                    yield pytest.param(t["datasource"]["uid"], t["rawSql"], id=f"{path.stem}:{panel['title']}")
        for var in dash.get("templating", {}).get("list", []):
            if isinstance(var.get("query"), str) and var.get("datasource", {}).get("uid") in DSN:
                yield pytest.param(var["datasource"]["uid"], var["query"], id=f"{path.stem}:var:{var['name']}")


def test_dashboards_are_valid_json_with_unique_panel_ids():
    assert DASHBOARDS, "no dashboards found"
    for path in DASHBOARDS:
        dash = json.loads(path.read_text(encoding="utf-8"))
        ids = [p["id"] for p in dash["panels"]]
        assert len(ids) == len(set(ids)), path
        assert dash["uid"] == path.stem


def test_lab_only_relations_are_still_read_by_a_dashboard():
    """A stale entry would be a skip nobody needs: every LAB_ONLY relation must still appear in some query."""
    sqls = " ".join(p.values[1] for p in sql_targets())
    assert [rel for rel in LAB_ONLY if rel not in sqls] == []


@pytest.mark.parametrize("uid,sql", list(sql_targets()))
def test_dashboard_sql_executes(uid, sql):
    dsn = DSN.get(uid)
    if not dsn:
        pytest.skip(f"no DSN for datasource {uid}")
    import psycopg2

    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        for rel in (r for r in LAB_ONLY if r in sql):
            cur.execute("SELECT to_regclass(%s)", (rel,))
            if cur.fetchone()[0] is None:
                pytest.skip(f"{rel} is lab-only (dbt tag:rtc needs ref_rtc) and is not built here")
        cur.execute(grafana_macros(sql))
        cur.fetchall()
