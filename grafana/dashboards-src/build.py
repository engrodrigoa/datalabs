"""
Dashboards as code: generates grafana/dashboards/*.json (classic JSON model, Grafana >= 10).

    python grafana/dashboards-src/build.py

Datasource UIDs are fixed by grafana/provisioning/datasources/datasources.yaml:
  dw (DW Postgres), airflow_meta (Airflow metadata DB), loki, prometheus.
Every SQL here is also executed by tests/test_dashboards_sql.py against Postgres.
"""
from __future__ import annotations

import json
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "dashboards"

DW = {"type": "grafana-postgresql-datasource", "uid": "dw"}
AF = {"type": "grafana-postgresql-datasource", "uid": "airflow_meta"}
LOKI = {"type": "loki", "uid": "loki"}
PROM = {"type": "prometheus", "uid": "prometheus"}

# Status colors are reserved for state (never reused as a series color) and always come with a text label.
GOOD, WARN, SERIOUS, CRITICAL, NEUTRAL = "green", "yellow", "orange", "red", "text"

STATUS_MAPPINGS = [{
    "type": "value",
    "options": {
        "success": {"text": "✔ success", "color": GOOD, "index": 0},
        "pass": {"text": "✔ pass", "color": GOOD, "index": 1},
        "skipped": {"text": "⏭ skipped", "color": NEUTRAL, "index": 2},
        "running": {"text": "▶ running", "color": "blue", "index": 3},
        "warn": {"text": "▲ warn", "color": WARN, "index": 4},
        "stale": {"text": "⏸ stale", "color": SERIOUS, "index": 5},
        "error": {"text": "✖ error", "color": CRITICAL, "index": 6},
        "fail": {"text": "✖ fail", "color": CRITICAL, "index": 7},
        "failed": {"text": "✖ failed", "color": CRITICAL, "index": 8},
    },
}]

PIPELINE_FILTER = "pipeline IN ($pipeline)"


class Board:
    def __init__(self, uid: str, title: str, description: str, tags: list[str], refresh: str = "1m",
                 time_from: str = "now-7d"):
        self.uid, self.title, self.description, self.tags = uid, title, description, tags
        self.refresh, self.time_from = refresh, time_from
        self.panels: list[dict] = []
        self.templating: list[dict] = []
        self._id = 0
        self._y = 0
        self._x = 0
        self._row_h = 0
        self.links: list[dict] = []

    # ---------------------------------------------------------------- layout
    def _place(self, w: int, h: int) -> dict:
        if self._x + w > 24:
            self._x, self._y = 0, self._y + self._row_h
            self._row_h = 0
        pos = {"x": self._x, "y": self._y, "w": w, "h": h}
        self._x += w
        self._row_h = max(self._row_h, h)
        return pos

    def row(self, title: str):
        if self._x:
            self._x, self._y, self._row_h = 0, self._y + self._row_h, 0
        self._id += 1
        self.panels.append({"id": self._id, "type": "row", "title": title, "collapsed": False,
                            "gridPos": {"x": 0, "y": self._y, "w": 24, "h": 1}, "panels": []})
        self._y += 1

    def add(self, panel: dict, w: int, h: int) -> dict:
        self._id += 1
        panel["id"] = self._id
        panel["gridPos"] = self._place(w, h)
        self.panels.append(panel)
        return panel

    # ---------------------------------------------------------------- output
    def render(self) -> dict:
        return {
            "uid": self.uid, "title": self.title, "description": self.description, "tags": self.tags,
            "timezone": "browser", "editable": True, "graphTooltip": 1, "schemaVersion": 39,
            "version": 1, "refresh": self.refresh, "liveNow": False,
            "time": {"from": self.time_from, "to": "now"},
            "timepicker": {}, "annotations": {"list": [{
                "builtIn": 1, "datasource": {"type": "grafana", "uid": "-- Grafana --"}, "enable": True,
                "hide": True, "iconColor": "rgba(0, 211, 255, 1)", "name": "Annotations & Alerts", "type": "dashboard"}]},
            "links": self.links, "templating": {"list": self.templating}, "panels": self.panels,
        }

    def write(self) -> Path:
        OUT.mkdir(parents=True, exist_ok=True)
        path = OUT / f"{self.uid}.json"
        path.write_text(json.dumps(self.render(), indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        return path


# ---------------------------------------------------------------- panel factories
def sql_target(sql: str, ds=DW, fmt="table", ref="A") -> dict:
    return {"refId": ref, "datasource": ds, "editorMode": "code", "format": fmt, "rawQuery": True,
            "rawSql": " ".join(sql.split())}


NULL_NEUTRAL = [{"type": "special", "options": {"match": "null", "result": {"text": "–", "color": NEUTRAL}}}]


def stat(title, sql, ds=DW, unit="none", thresholds=None, desc="", decimals=None, mappings=None, color_mode="background",
         text_value=False):
    """text_value: the query returns a string (a version, a date as DD/MM/YYYY); the default reducer reads numbers only."""
    steps = thresholds or [{"color": NEUTRAL, "value": None}]
    defaults = {"unit": unit, "thresholds": {"mode": "absolute", "steps": steps}, "color": {"mode": "thresholds"},
                "mappings": mappings or [], "noValue": "–"}
    if decimals is not None:
        defaults["decimals"] = decimals
    return {"type": "stat", "title": title, "description": desc, "datasource": ds,
            "targets": [sql_target(sql, ds)],
            "fieldConfig": {"defaults": defaults, "overrides": []},
            "options": {"colorMode": color_mode, "graphMode": "none", "justifyMode": "center", "textMode": "value",
                        "reduceOptions": {"calcs": ["lastNotNull"], "fields": "/.*/" if text_value else "",
                                          "values": False},
                        "orientation": "auto", "wideLayout": True, "showPercentChange": False}}


def table(title, sql, ds=DW, desc="", status_cols=("status",), overrides=None, sort=None):
    ov = [{"matcher": {"id": "byName", "options": c},
           "properties": [{"id": "mappings", "value": STATUS_MAPPINGS},
                          {"id": "custom.cellOptions", "value": {"type": "color-text"}}]} for c in status_cols]
    ov += overrides or []
    opts = {"showHeader": True, "cellHeight": "sm", "footer": {"show": False, "reducer": ["sum"], "fields": ""}}
    if sort:
        opts["sortBy"] = [{"displayName": sort, "desc": True}]
    return {"type": "table", "title": title, "description": desc, "datasource": ds,
            "targets": [sql_target(sql, ds)],
            "fieldConfig": {"defaults": {"custom": {"align": "auto", "filterable": True, "cellOptions": {"type": "auto"}},
                                         "mappings": [], "noValue": "–",
                                         "thresholds": {"mode": "absolute", "steps": [{"color": NEUTRAL, "value": None}]}},
                            "overrides": ov},
            "options": opts}


def timeseries(title, targets, unit="none", desc="", draw="line", stack=False, legend="list", overrides=None,
               min_zero=True, color_overrides=None):
    custom = {"drawStyle": draw, "lineWidth": 2, "fillOpacity": 70 if draw == "bars" else 10,
              "pointSize": 8, "showPoints": "auto", "spanNulls": True, "lineInterpolation": "linear",
              "axisPlacement": "auto", "gradientMode": "none",
              "stacking": {"mode": "normal" if stack else "none", "group": "A"},
              "barAlignment": 0, "axisSoftMin": 0 if min_zero else None}
    ov = list(overrides or [])
    for name, color in (color_overrides or {}).items():
        ov.append({"matcher": {"id": "byName", "options": name},
                   "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": color}}]})
    return {"type": "timeseries", "title": title, "description": desc,
            "datasource": targets[0]["datasource"], "targets": targets,
            "fieldConfig": {"defaults": {"unit": unit, "custom": custom, "color": {"mode": "palette-classic"},
                                         "mappings": [], "noValue": "no data yet",
                                         "thresholds": {"mode": "absolute", "steps": [{"color": NEUTRAL, "value": None}]}},
                            "overrides": ov},
            "options": {"legend": {"displayMode": legend, "placement": "bottom", "showLegend": True},
                        "tooltip": {"mode": "multi", "sort": "desc"}}}


def loki_target(expr, ref="A", legend=None, qtype="range"):
    t = {"refId": ref, "datasource": LOKI, "expr": expr, "queryType": qtype, "editorMode": "code"}
    if legend:
        t["legendFormat"] = legend
    return t


def prom_target(expr, legend="", ref="A", instant=False):
    return {"refId": ref, "datasource": PROM, "expr": expr, "legendFormat": legend, "editorMode": "code",
            "range": not instant, "instant": instant}


def logs(title, expr, desc=""):
    return {"type": "logs", "title": title, "description": desc, "datasource": LOKI,
            "targets": [loki_target(expr)],
            "options": {"showTime": True, "wrapLogMessage": True, "sortOrder": "Descending",
                        "enableLogDetails": True, "dedupStrategy": "none", "prettifyLogMessage": False}}


def text(content, title=""):
    return {"type": "text", "title": title, "options": {"mode": "markdown", "content": content}}


# Our log lines (LOG_FORMAT=line) after Airflow's "[ts] {file:line} LEVEL - " prefix:
#     LEVEL logger: message | {"event": ...}
# event/level/pipeline are already labels (Promtail); this only extracts logger + message for display.
LINE_PARSE = '| regexp `- (?P<lvl>[A-Z]+) (?P<logger>[^ :{]+): (?P<msg>.*?)(?: \\| \\{.*\\})?$`'
MSG = '{{ if .msg }}{{ .msg }}{{ else }}{{ __line__ }}{{ end }}'  # older JSON lines: show them raw

GREEN_RED_RATE = [{"color": CRITICAL, "value": None}, {"color": WARN, "value": 90}, {"color": GOOD, "value": 99}]
ZERO_GOOD = [{"color": GOOD, "value": None}, {"color": CRITICAL, "value": 1}]
ZERO_GOOD_WARN = [{"color": GOOD, "value": None}, {"color": WARN, "value": 1}]


# =====================================================================================================
# 1) Pipeline health (main dashboard)
# =====================================================================================================
def pipeline_health() -> Board:
    b = Board("datalabs-pipeline-health", "DataLabs · Pipeline Health",
              "Is the data platform healthy? Step runs, data health checks, dbt/Elementary tests, Airflow runs and "
              "error logs. The RAG and the RTC reference have their own boards.",
              ["datalabs", "observability", "data-quality"])
    b.links = [{"title": "Airflow platform", "type": "link", "url": "/d/datalabs-airflow-platform", "icon": "dashboard"},
               {"title": "RAG LC 214", "type": "link", "url": "/d/datalabs-rag-lc214", "icon": "dashboard"},
               {"title": "RTC (tabelas oficiais)", "type": "link", "url": "/d/datalabs-rtc", "icon": "dashboard"},
               {"title": "Logs explorer", "type": "link", "url": "/d/datalabs-logs", "icon": "doc"},
               {"title": "Airflow UI", "type": "link", "url": "http://localhost:8080", "targetBlank": True, "icon": "external link"}]
    b.templating = [{
        "name": "pipeline", "label": "Pipeline", "type": "query", "datasource": DW,
        "query": "SELECT unnest(ARRAY['anp','rfb','lc214','obs']) AS p UNION SELECT DISTINCT pipeline FROM audit.pipeline_step_runs ORDER BY 1",
        "definition": "pipelines", "refresh": 1, "multi": True, "includeAll": True,
        "current": {"selected": True, "text": ["All"], "value": ["$__all"]}, "sort": 1, "hide": 0,
    }]

    # ------------------------------------------------------------- headline
    b.row("Overview — selected time range")
    b.add(stat("Step success rate", f"""
        SELECT 100.0 * COUNT(*) FILTER (WHERE status = 'success')
               / NULLIF(COUNT(*) FILTER (WHERE status IN ('success','failed')), 0) AS rate
        FROM audit.pipeline_step_runs WHERE $__timeFilter(started_at) AND {PIPELINE_FILTER}""",
               unit="percent", decimals=1, thresholds=GREEN_RED_RATE,
               desc="success / (success + failed) over executed steps (skipped = no new data, not counted)"), 4, 4)
    b.add(stat("Failed steps", f"""
        SELECT COUNT(*) FROM audit.pipeline_step_runs
        WHERE status = 'failed' AND $__timeFilter(started_at) AND {PIPELINE_FILTER}""", thresholds=ZERO_GOOD), 3, 4)
    b.add(stat("Rows loaded", f"""
        SELECT COALESCE(SUM(rows_out), 0) FROM audit.pipeline_step_runs
        WHERE status = 'success' AND $__timeFilter(started_at) AND {PIPELINE_FILTER}""", unit="short", color_mode="none"), 3, 4)
    b.add(stat("Checks failing now", """
        SELECT COUNT(*) FROM obs.v_check_last_result WHERE status IN ('fail','error')""", thresholds=ZERO_GOOD,
               desc="latest result of every data health check (pipelines/observability/checks.yml)"), 3, 4)
    b.add(stat("Checks warning now", """
        SELECT COUNT(*) FROM obs.v_check_last_result WHERE status = 'warn'""", thresholds=ZERO_GOOD_WARN), 3, 4)
    b.add(stat("ANP data age", """
        SELECT observed_value FROM obs.v_check_last_result WHERE check_name = 'anp_gold_data_freshness'""",
               unit="h", decimals=0,
               thresholds=[{"color": GOOD, "value": None}, {"color": WARN, "value": 240}, {"color": CRITICAL, "value": 408}],
               desc="hours since the most recent price survey date in gold"), 4, 4)
    b.add(stat("Failed DAG runs", """
        SELECT COUNT(*) FROM dag_run WHERE state = 'failed' AND $__timeFilter(start_date)""",
               ds=AF, thresholds=ZERO_GOOD, desc="from the Airflow metadata database"), 4, 4)

    # ------------------------------------------------------------- steps
    b.row("Pipeline steps — audit.pipeline_step_runs")
    b.add(table("Last run of every step", f"""
        SELECT pipeline, step, health AS status, started_at,
               ROUND(elapsed_s::numeric, 1) AS duration_s, rows_in, rows_out, rows_rejected,
               files_ok, files_failed, dag_id, LEFT(error_message, 160) AS error
        FROM obs.v_step_last_run WHERE {PIPELINE_FILTER} ORDER BY started_at DESC""",
                desc="stale = started more than 6h ago and never finished (killed / OOM)",
                overrides=[{"matcher": {"id": "byName", "options": "files_failed"},
                            "properties": [{"id": "custom.cellOptions", "value": {"type": "color-text"}},
                                           {"id": "thresholds", "value": {"mode": "absolute", "steps": [
                                               {"color": GOOD, "value": None}, {"color": CRITICAL, "value": 1}]}}]}]), 24, 8)
    b.add(timeseries("Rows written per step run", [sql_target(f"""
        SELECT started_at AS time, pipeline || '.' || step AS metric, rows_out AS value
        FROM audit.pipeline_step_runs
        WHERE $__timeFilter(started_at) AND rows_out IS NOT NULL AND status = 'success' AND {PIPELINE_FILTER}
        ORDER BY 1""", fmt="time_series")], unit="short", draw="points",
        desc="a sudden drop is the earliest sign of a broken source"), 12, 8)
    b.add(timeseries("Step duration", [sql_target(f"""
        SELECT started_at AS time, pipeline || '.' || step AS metric, duration_s AS value
        FROM audit.pipeline_step_runs
        WHERE $__timeFilter(started_at) AND duration_s IS NOT NULL AND {PIPELINE_FILTER}
        ORDER BY 1""", fmt="time_series")], unit="s", draw="points"), 12, 8)
    b.add(timeseries("Step outcomes per day", [sql_target(f"""
        SELECT $__timeGroupAlias(started_at, '1d'), status AS metric, COUNT(*) AS value
        FROM audit.pipeline_step_runs WHERE $__timeFilter(started_at) AND {PIPELINE_FILTER}
        GROUP BY 1, 2 ORDER BY 1""", fmt="time_series")], draw="bars", stack=True,
        color_overrides={"success": GOOD, "failed": CRITICAL, "skipped": "#8e8e8e", "running": "blue"}), 12, 8)
    b.add(table("Volume vs. baseline (median of the previous 10 runs)", f"""
        SELECT pipeline, step, last_run_at, last_rows_out, ROUND(median_rows_out::numeric) AS median_rows_out,
               deviation_pct
        FROM obs.v_step_volume_baseline WHERE {PIPELINE_FILTER} ORDER BY ABS(COALESCE(deviation_pct, 0)) DESC""",
                status_cols=(),
                overrides=[{"matcher": {"id": "byName", "options": "deviation_pct"},
                            "properties": [{"id": "unit", "value": "percent"},
                                           {"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "basic"}},
                                           {"id": "thresholds", "value": {"mode": "absolute", "steps": [
                                               {"color": CRITICAL, "value": None}, {"color": WARN, "value": -30},
                                               {"color": GOOD, "value": -10}, {"color": WARN, "value": 10},
                                               {"color": CRITICAL, "value": 30}]}}]}]), 12, 8)

    # ------------------------------------------------------------- data health
    b.row("Data health checks — freshness · volume · reconciliation")
    b.add(table("Current status of every check", """
        SELECT check_name, pipeline, check_type, status, severity, observed_value, expected, message, checked_at
        FROM obs.v_check_last_result
        ORDER BY CASE status WHEN 'fail' THEN 0 WHEN 'error' THEN 1 WHEN 'warn' THEN 2 WHEN 'pass' THEN 3 ELSE 4 END,
                 check_name"""), 24, 9)
    b.add(timeseries("Data age by dataset (freshness checks)", [sql_target("""
        SELECT checked_at AS time, check_name AS metric, observed_value AS value
        FROM audit.data_quality_checks
        WHERE check_type = 'freshness' AND status <> 'skipped' AND $__timeFilter(checked_at)
        ORDER BY 1""", fmt="time_series")], unit="h"), 12, 8)
    b.add(timeseries("Non-passing check results", [sql_target("""
        SELECT $__timeGroupAlias(checked_at, '6h'), status AS metric, COUNT(*) AS value
        FROM audit.data_quality_checks
        WHERE status IN ('warn','fail','error') AND $__timeFilter(checked_at)
        GROUP BY 1, 2 ORDER BY 1""", fmt="time_series")], draw="bars", stack=True,
        color_overrides={"warn": WARN, "fail": CRITICAL, "error": SERIOUS}), 12, 8)

    # ------------------------------------------------------------- dbt / elementary
    b.row("dbt tests & Elementary anomaly detection — schema elementary")
    b.add(stat("dbt tests failing (latest)", """
        SELECT COUNT(*) FROM (
            SELECT DISTINCT ON (test_unique_id, column_name, test_sub_type) status
            FROM elementary.elementary_test_results
            ORDER BY test_unique_id, column_name, test_sub_type, detected_at DESC) t
        WHERE status IN ('fail','error')""", thresholds=ZERO_GOOD), 4, 4)
    b.add(stat("dbt tests warning (latest)", """
        SELECT COUNT(*) FROM (
            SELECT DISTINCT ON (test_unique_id, column_name, test_sub_type) status
            FROM elementary.elementary_test_results
            ORDER BY test_unique_id, column_name, test_sub_type, detected_at DESC) t
        WHERE status = 'warn'""", thresholds=ZERO_GOOD_WARN), 4, 4)
    b.add(stat("dbt model runs failed", """
        SELECT COUNT(*) FROM elementary.dbt_run_results
        WHERE resource_type = 'model' AND status IN ('error','fail') AND $__timeFilter(created_at)""",
               thresholds=ZERO_GOOD), 4, 4)
    b.add(stat("Tests executed", """
        SELECT COUNT(*) FROM elementary.elementary_test_results WHERE $__timeFilter(detected_at)""",
               unit="short", color_mode="none"), 4, 4)
    b.add(stat("Anomaly monitors", """
        SELECT COUNT(DISTINCT test_unique_id) FROM elementary.elementary_test_results
        WHERE test_type = 'anomaly_detection'""", color_mode="none",
               desc="Elementary volume/freshness/column anomaly tests (learn the normal and flag deviations)"), 8, 4)
    b.add(table("Latest result of non-passing tests", """
        SELECT table_name, column_name, COALESCE(test_short_name, test_type) AS test, test_sub_type, status,
               failures, detected_at, LEFT(test_results_description, 200) AS description
        FROM (SELECT DISTINCT ON (test_unique_id, column_name, test_sub_type) *
              FROM elementary.elementary_test_results
              ORDER BY test_unique_id, column_name, test_sub_type, detected_at DESC) t
        WHERE status <> 'pass' ORDER BY detected_at DESC LIMIT 50"""), 12, 9)
    b.add(table("Slowest dbt models", """
        SELECT name AS model, materialization, COUNT(*) AS runs,
               ROUND(AVG(execution_time)::numeric, 2) AS avg_s, ROUND(MAX(execution_time)::numeric, 2) AS max_s,
               MAX(rows_affected) AS last_rows
        FROM elementary.dbt_run_results
        WHERE resource_type = 'model' AND $__timeFilter(created_at)
        GROUP BY name, materialization ORDER BY avg_s DESC LIMIT 15""", status_cols=()), 12, 9)
    b.add(timeseries("Test outcomes over time", [sql_target("""
        SELECT $__timeGroupAlias(detected_at, '1d'), status AS metric, COUNT(*) AS value
        FROM elementary.elementary_test_results WHERE $__timeFilter(detected_at)
        GROUP BY 1, 2 ORDER BY 1""", fmt="time_series")], draw="bars", stack=True,
        color_overrides={"pass": GOOD, "warn": WARN, "fail": CRITICAL, "error": SERIOUS}), 24, 7)

    # ------------------------------------------------------------- airflow
    b.row("Airflow runs — metadata database")
    b.add(timeseries("DAG run duration", [sql_target("""
        SELECT end_date AS time, dag_id AS metric, EXTRACT(EPOCH FROM end_date - start_date) AS value
        FROM dag_run WHERE $__timeFilter(start_date) AND end_date IS NOT NULL ORDER BY 1""", ds=AF, fmt="time_series")],
        unit="s", draw="points"), 12, 8)
    b.add(table("DAG runs by outcome", """
        SELECT dag_id,
               COUNT(*) FILTER (WHERE state = 'success') AS success,
               COUNT(*) FILTER (WHERE state = 'failed')  AS failed,
               COUNT(*) FILTER (WHERE state = 'running') AS running,
               MAX(start_date) AS last_start
        FROM dag_run WHERE $__timeFilter(start_date) GROUP BY dag_id ORDER BY failed DESC, dag_id""", ds=AF,
                status_cols=(),
                overrides=[{"matcher": {"id": "byName", "options": "failed"},
                            "properties": [{"id": "custom.cellOptions", "value": {"type": "color-text"}},
                                           {"id": "thresholds", "value": {"mode": "absolute", "steps": [
                                               {"color": GOOD, "value": None}, {"color": CRITICAL, "value": 1}]}}]}]), 12, 8)
    b.add(table("Recent task failures", """
        SELECT ti.dag_id, ti.task_id, ti.run_id, ti.try_number, ti.start_date,
               ROUND(ti.duration::numeric, 1) AS duration_s, ti.state AS status
        FROM task_instance ti
        WHERE ti.state IN ('failed', 'up_for_retry') AND $__timeFilter(ti.start_date)
        ORDER BY ti.start_date DESC LIMIT 25""", ds=AF,
                overrides=[{"matcher": {"id": "byName", "options": "status"},
                            "properties": [{"id": "mappings", "value": [{"type": "value", "options": {
                                "failed": {"text": "✖ failed", "color": CRITICAL},
                                "up_for_retry": {"text": "↻ retry", "color": WARN}}}]}]}]), 24, 8)

    # ------------------------------------------------------------- logs
    b.row("Logs — Loki")
    b.add(timeseries("Error & warning lines per DAG", [
        loki_target('sum by (dag_id) (count_over_time({job="airflow", source="task", level=~"ERROR|CRITICAL"} [$__auto]))',
                    legend="{{dag_id}} errors"),
        loki_target('sum by (dag_id) (count_over_time({job="airflow", source="task", level="WARNING"} [$__auto]))',
                    ref="B", legend="{{dag_id}} warnings")], draw="bars", stack=True), 12, 8)
    b.add(logs("Alerts, failures and schema drift",
               '{job="airflow", event=~"alert|task_failed|step_finished|file_failed|schema_drift_.*|lc214_.*_gate_failed|golden_contract_failed|check_result", level=~"ERROR|WARNING"} '
               + LINE_PARSE + f' | line_format `[{{{{.event}}}}] {MSG}`'), 12, 8)
    return b


# =====================================================================================================
# 2) Airflow platform (Prometheus via statsd-exporter)
# =====================================================================================================
def airflow_platform() -> Board:
    b = Board("datalabs-airflow-platform", "DataLabs · Airflow Platform",
              "Scheduler, executor and task metrics emitted by Airflow (StatsD -> statsd-exporter -> Prometheus).",
              ["datalabs", "airflow", "prometheus"], refresh="30s", time_from="now-6h")
    b.links = [{"title": "Pipeline health", "type": "link", "url": "/d/datalabs-pipeline-health", "icon": "dashboard"}]

    def pstat(title, expr, thresholds=None, unit="none", mappings=None, desc=""):
        p = stat(title, "", ds=PROM, unit=unit, thresholds=thresholds, mappings=mappings, desc=desc)
        p["targets"] = [prom_target(expr, instant=True)]
        return p

    b.row("Health")
    b.add(pstat("Scheduler heartbeat", 'clamp_max(sum(rate(airflow_scheduler_heartbeat[2m])) > bool 0, 1)',
                mappings=[{"type": "value", "options": {"1": {"text": "✔ alive", "color": GOOD},
                                                          "0": {"text": "✖ no heartbeat", "color": CRITICAL}}}],
                desc="rate of scheduler heartbeats over 2 minutes"), 4, 4)
    b.add(pstat("DAG import errors", "max(airflow_dag_processing_import_errors)", thresholds=ZERO_GOOD), 4, 4)
    b.add(pstat("DAGs loaded", "max(airflow_dagbag_size)"), 4, 4)
    b.add(pstat("Running tasks", "sum(airflow_executor_running_tasks)"), 4, 4)
    b.add(pstat("Queued tasks", "sum(airflow_executor_queued_tasks)",
                thresholds=[{"color": GOOD, "value": None}, {"color": WARN, "value": 5}]), 4, 4)
    b.add(pstat("Task failures (1h)", "sum(increase(airflow_ti_failures[1h]))", thresholds=ZERO_GOOD), 4, 4)

    b.row("Tasks")
    b.add(timeseries("Finished task instances by state", [prom_target(
        'sum by (state) (increase(airflow_ti_finish{state=~"success|failed|skipped|up_for_retry|upstream_failed"}[$__rate_interval]))',
        legend="{{state}}")], draw="bars", stack=True,
        color_overrides={"success": GOOD, "failed": CRITICAL, "up_for_retry": WARN, "upstream_failed": SERIOUS,
                         "skipped": "#8e8e8e"}), 12, 8)
    b.add(timeseries("Task duration p95 by DAG", [prom_target(
        'histogram_quantile(0.95, sum by (le, dag_id) (rate(airflow_task_duration_bucket{dag_id!=""}[$__rate_interval])))',
        legend="{{dag_id}}")], unit="s"), 12, 8)
    b.add(timeseries("Executor slots", [
        prom_target("sum(airflow_executor_open_slots)", legend="open slots"),
        prom_target("sum(airflow_executor_running_tasks)", legend="running", ref="B"),
        prom_target("sum(airflow_executor_queued_tasks)", legend="queued", ref="C")]), 12, 8)
    b.add(timeseries("DAG run duration (avg) by DAG", [prom_target(
        'sum by (dag_id) (rate(airflow_dagrun_duration_sum{dag_id!=""}[$__rate_interval])) / '
        'sum by (dag_id) (rate(airflow_dagrun_duration_count{dag_id!=""}[$__rate_interval]))',
        legend="{{dag_id}}")], unit="s"), 12, 8)

    b.row("Scheduler & parsing")
    b.add(timeseries("Schedule delay by DAG", [prom_target(
        'sum by (dag_id) (rate(airflow_dagrun_schedule_delay_sum{dag_id!=""}[$__rate_interval])) / '
        'sum by (dag_id) (rate(airflow_dagrun_schedule_delay_count{dag_id!=""}[$__rate_interval]))',
        legend="{{dag_id}}")], unit="s", desc="time between the scheduled time and the actual start"), 12, 8)
    b.add(timeseries("DAG file parsing time", [prom_target(
        'sum by (dag_file) (rate(airflow_dag_processing_last_duration_sum{dag_file!=""}[$__rate_interval])) / '
        'sum by (dag_file) (rate(airflow_dag_processing_last_duration_count{dag_file!=""}[$__rate_interval]))',
        legend="{{dag_file}}")], unit="s",
        desc="Cosmos DAGs parse dbt projects: keep an eye on them (dbt deps is disabled at parse time)"), 12, 8)
    return b


# =====================================================================================================
# 3) Logs explorer (Loki)
# =====================================================================================================
def logs_explorer() -> Board:
    b = Board("datalabs-logs", "DataLabs · Logs Explorer",
              "Structured pipeline logs (JSON events) shipped by Promtail. Filter by DAG, level, pipeline and event.",
              ["datalabs", "logs", "loki"], refresh="30s", time_from="now-24h")
    b.links = [{"title": "Pipeline health", "type": "link", "url": "/d/datalabs-pipeline-health", "icon": "dashboard"}]

    def lvar(name, label, lbl):
        return {"name": name, "label": label, "type": "query", "datasource": LOKI,
                "query": {"label": lbl, "refId": "LokiVariableQueryEditor-VariableQuery", "stream": '{job="airflow"}', "type": 1},
                "definition": f"label_values({{job=\"airflow\"}}, {lbl})",
                "refresh": 2, "multi": True, "includeAll": True, "allValue": ".*",
                "current": {"selected": True, "text": ["All"], "value": ["$__all"]}, "sort": 1, "hide": 0}

    b.templating = [lvar("dag_id", "DAG", "dag_id"), lvar("level", "Level", "level"),
                    lvar("event", "Event", "event"),
                    {"name": "search", "label": "Search", "type": "textbox", "query": "",
                     "current": {"text": "", "value": ""}, "hide": 0}]
    sel = '{job="airflow", source="task", dag_id=~"$dag_id", level=~"$level"}'

    b.add(timeseries("Log volume by level", [loki_target(
        f'sum by (level) (count_over_time({sel} |~ "(?i)$search" [$__auto]))', legend="{{level}}")],
        draw="bars", stack=True, color_overrides={"ERROR": CRITICAL, "WARNING": WARN, "INFO": "#8e8e8e"}), 24, 7)
    b.add(logs("Events", f'{{job="airflow", source="task", dag_id=~"$dag_id", level=~"$level", event=~"$event"}} |~ "(?i)$search" '
               + LINE_PARSE + f' | line_format `[{{{{.level}}}}] {{{{.logger}}}} · {MSG}`'), 24, 14)
    b.add(logs("Raw task logs (everything, incl. Airflow and dbt output)", f'{sel} |~ "(?i)$search"'), 24, 12)
    return b


# =====================================================================================================
# 4) NF-e — operação dos lotes, qualidade e desempenho fiscal (IBS/CBS)
# =====================================================================================================
NFE_SAUDE = [{"type": "value", "options": {
    "processado": {"text": "✔ processado", "color": GOOD, "index": 0},
    "carregado": {"text": "▶ na fila", "color": "blue", "index": 1},
    "recebido": {"text": "… recebido", "color": NEUTRAL, "index": 2},
    "atrasado": {"text": "⏸ atrasado", "color": SERIOUS, "index": 3},
    "erro": {"text": "✖ erro", "color": CRITICAL, "index": 4},
}}]
NFE_STREAM_SAUDE = [{"type": "value", "options": {
    "consumindo": {"text": "▶ consumindo", "color": GOOD, "index": 0},
    "parado": {"text": "■ parado", "color": NEUTRAL, "index": 1},
    "parado_com_lag": {"text": "⏸ parado com lag", "color": WARN, "index": 2},
    "sem_heartbeat": {"text": "✖ sem heartbeat", "color": SERIOUS, "index": 3},
    "falhou": {"text": "✖ falhou", "color": CRITICAL, "index": 4},
}}]
NFE_TESTS = "test_unique_id ILIKE '%nfe%'"


def nfe_fiscal() -> Board:
    b = Board("datalabs-nfe", "DataLabs · NF-e (IBS/CBS)",
              "Pipeline de NF-e da reforma tributária: lotes (ctrl.nfe_lote), qualidade (dbt/Elementary, dq_nfe) "
              "e desempenho fiscal da camada gold. Dados 100% sintéticos.",
              ["datalabs", "nfe", "dbt", "fiscal"], refresh="1m", time_from="now-1y")
    b.links = [{"title": "Pipeline health", "type": "link", "url": "/d/datalabs-pipeline-health", "icon": "dashboard"},
               {"title": "RTC: aderência e fundamento legal", "type": "link", "url": "/d/datalabs-rtc",
                "icon": "dashboard"},
               {"title": "RTC (tabelas oficiais)", "type": "link", "url": "/d/datalabs-rtc", "icon": "dashboard"}]

    # ------------------------------------------------------------- operação
    b.row("Operação — lotes (ctrl.nfe_lote · obs.v_nfe_lote)")
    b.add(stat("Notas no DW", "SELECT COUNT(*) FROM silver.nfe_nota", unit="short", color_mode="none",
               desc="Notas distintas na silver (reenvios resolvidos)."), 4, 4)
    b.add(stat("Lotes processados", """
        SELECT COUNT(*) FROM obs.v_nfe_lote WHERE status = 'PROCESSADO' AND $__timeFilter(recebido_em)""",
               unit="short", color_mode="none"), 4, 4)
    b.add(stat("Lotes em erro", "SELECT COUNT(*) FROM obs.v_nfe_lote WHERE status = 'ERRO'", thresholds=ZERO_GOOD,
               desc="Saem da fila até correção: SELECT ctrl.fn_nfe_reprocessar_lote(id, 'motivo')."), 4, 4)
    b.add(stat("Lotes atrasados", "SELECT COUNT(*) FROM obs.v_nfe_lote WHERE saude = 'atrasado'",
               thresholds=ZERO_GOOD_WARN, desc="CARREGADO há mais de 1 h sem processamento."), 4, 4)
    b.add(stat("Arquivos rejeitados", """
        SELECT COALESCE(SUM(qtd_rejeitados), 0) FROM obs.v_nfe_lote WHERE $__timeFilter(recebido_em)""",
               thresholds=ZERO_GOOD_WARN, desc="XML malformado/truncado (quarentena na ingestão)."), 4, 4)
    b.add(stat("Latência p50 do lote", """
        SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY seg_total) FROM obs.v_nfe_lote
        WHERE status = 'PROCESSADO' AND $__timeFilter(recebido_em)""", unit="s", color_mode="none",
               desc="Da reserva do lote ao fim do dbt."), 4, 4)
    b.add(table("Últimos lotes", """
        SELECT lote_id, origem, nome_lote, saude, qtd_arquivos AS arquivos, qtd_carregados AS carregados,
               qtd_rejeitados AS rejeitados, qtd_reenvios AS reenvios,
               ROUND(seg_ingestao::numeric, 1) AS ingestao_s, ROUND(seg_transformacao::numeric, 1) AS dbt_s,
               recebido_em, mensagem
        FROM obs.v_nfe_lote ORDER BY lote_id DESC LIMIT 30""", status_cols=(),
                overrides=[{"matcher": {"id": "byName", "options": "saude"},
                            "properties": [{"id": "mappings", "value": NFE_SAUDE},
                                           {"id": "custom.cellOptions", "value": {"type": "color-text"}}]}]), 14, 9)
    b.add(timeseries("Arquivos por lote", [sql_target("""
        SELECT recebido_em AS time, qtd_carregados AS carregados, qtd_rejeitados AS rejeitados,
               qtd_reenvios AS reenvios
        FROM obs.v_nfe_lote WHERE $__timeFilter(recebido_em) ORDER BY 1""", fmt="time_series")],
        draw="bars", color_overrides={"rejeitados": CRITICAL, "reenvios": WARN}), 10, 9)

    # ------------------------------------------------------------- streaming (ADR 0023)
    b.row("Streaming — Kafka → bronze (ADR 0023 · obs.v_nfe_stream_*)")
    b.add(stat("Consumers com problema", """
        SELECT COUNT(*) FROM obs.v_nfe_stream_consumer
        WHERE saude IN ('falhou', 'sem_heartbeat', 'parado_com_lag')""", thresholds=ZERO_GOOD_WARN,
               desc="Falhou (reinicia sozinho), sem heartbeat há 2 min, ou parado com mensagens no tópico."), 5, 4)
    b.add(stat("Lag atual", """
        SELECT COALESCE(SUM(lag), 0) FROM obs.v_nfe_stream_consumer WHERE status = 'consumindo'""",
               unit="short", thresholds=ZERO_GOOD_WARN,
               desc="Mensagens no tópico que o grupo ainda não commitou."), 5, 4)
    b.add(stat("Mensagens consumidas", """
        SELECT COALESCE(SUM(mensagens), 0) FROM obs.v_nfe_stream_batch WHERE $__timeFilter(registrado_em)""",
               unit="short", color_mode="none"), 5, 4)
    b.add(stat("Para a DLQ", """
        SELECT COALESCE(SUM(dlq), 0) FROM obs.v_nfe_stream_batch WHERE $__timeFilter(registrado_em)""",
               thresholds=ZERO_GOOD_WARN,
               desc="Envelope inválido (sem chave, schema desconhecido) + XML inválido: tópico nfe.documento.dlq."), 5, 4)
    b.add(stat("Latência p95 produção → bronze", """
        SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY latencia_max_ms) / 1000.0 FROM obs.v_nfe_stream_batch
        WHERE $__timeFilter(registrado_em)""", unit="s", color_mode="none", decimals=1,
               desc="Do timestamp da mensagem ao commit na bronze (o gold anda no ritmo do dag_nfe)."), 4, 4)
    b.add(table("Consumers", """
        SELECT consumer, saude, lag, ROUND(seg_sem_heartbeat::numeric) AS seg_sem_heartbeat, heartbeat_em,
               iniciado_em, mensagem
        FROM obs.v_nfe_stream_consumer ORDER BY heartbeat_em DESC""", status_cols=(),
                overrides=[{"matcher": {"id": "byName", "options": "saude"},
                            "properties": [{"id": "mappings", "value": NFE_STREAM_SAUDE},
                                           {"id": "custom.cellOptions", "value": {"type": "color-text"}}]}]), 10, 8)
    b.add(timeseries("Mensagens por micro-lote", [sql_target("""
        SELECT registrado_em AS time, carregadas, reentregues, dlq
        FROM obs.v_nfe_stream_batch WHERE $__timeFilter(registrado_em) ORDER BY 1""", fmt="time_series")],
        draw="bars", stack=True, color_overrides={"dlq": CRITICAL, "reentregues": WARN},
        desc="reentregues: a mesma mensagem de novo (crash entre o commit no banco e o do offset), nunca duplicada."),
          7, 8)
    b.add(timeseries("Lag e latência", [sql_target("""
        SELECT registrado_em AS time, lag, latencia_max_ms / 1000.0 AS latencia_max_s
        FROM obs.v_nfe_stream_batch WHERE $__timeFilter(registrado_em) ORDER BY 1""", fmt="time_series")]), 7, 8)

    # ------------------------------------------------------------- qualidade
    b.row("Qualidade de dados — testes dbt (Elementary) e quarentena (dq_nfe)")
    b.add(stat("Testes NF-e com falha", f"""
        SELECT COUNT(*) FROM (
            SELECT DISTINCT ON (test_unique_id, column_name, test_sub_type) status
            FROM elementary.elementary_test_results WHERE {NFE_TESTS}
            ORDER BY test_unique_id, column_name, test_sub_type, detected_at DESC) t
        WHERE status IN ('fail', 'error')""", thresholds=ZERO_GOOD), 6, 4)
    b.add(stat("Testes NF-e com aviso", f"""
        SELECT COUNT(*) FROM (
            SELECT DISTINCT ON (test_unique_id, column_name, test_sub_type) status
            FROM elementary.elementary_test_results WHERE {NFE_TESTS}
            ORDER BY test_unique_id, column_name, test_sub_type, detected_at DESC) t
        WHERE status = 'warn'""", thresholds=ZERO_GOOD_WARN,
               desc="Inconsistências de negócio em notas autorizadas: sinalizadas, não rejeitadas."), 6, 4)
    b.add(stat("Registros sinalizados (último run)", f"""
        SELECT COALESCE(SUM(failures), 0) FROM (
            SELECT DISTINCT ON (test_unique_id, column_name, test_sub_type) status, failures
            FROM elementary.elementary_test_results WHERE {NFE_TESTS}
            ORDER BY test_unique_id, column_name, test_sub_type, detected_at DESC) t
        WHERE status <> 'pass'""", thresholds=ZERO_GOOD_WARN), 6, 4)
    b.add(stat("Execuções de teste NF-e", f"""
        SELECT COUNT(*) FROM elementary.elementary_test_results
        WHERE {NFE_TESTS} AND $__timeFilter(detected_at)""", unit="short", color_mode="none"), 6, 4)
    b.add(table("Último resultado dos testes não aprovados", f"""
        SELECT COALESCE(test_short_name, test_type) AS teste, table_name AS modelo, column_name AS coluna,
               status, failures AS registros, detected_at
        FROM (SELECT DISTINCT ON (test_unique_id, column_name, test_sub_type) *
              FROM elementary.elementary_test_results WHERE {NFE_TESTS}
              ORDER BY test_unique_id, column_name, test_sub_type, detected_at DESC) t
        WHERE status <> 'pass' ORDER BY failures DESC NULLS LAST""",
                desc="Detalhe das linhas: schema dq_nfe (store_failures), uma tabela por teste."), 14, 8)
    b.add(table("Arquivos rejeitados na ingestão", """
        SELECT lote_id, arquivo, LEFT(motivo, 80) AS motivo, rejeitado_em
        FROM obs.v_nfe_rejeitados ORDER BY rejeitado_em DESC LIMIT 50""", status_cols=()), 10, 8)

    # ------------------------------------------------------------- negócio
    b.row("Desempenho fiscal — gold (IBS/CBS, ano-teste 2026)")
    b.add(stat("IBS + CBS destacados", """
        SELECT SUM(v_ibs + v_cbs) FROM gold.ag_nfe_ibscbs_mensal""", unit="currencyBRL", color_mode="none"), 5, 4)
    b.add(stat("Líquido de devoluções", """
        SELECT SUM(v_ibscbs_liquido) FROM gold.ag_nfe_ibscbs_mensal""", unit="currencyBRL", color_mode="none",
               desc="Saídas menos devoluções (sinal_arrecadacao da dm_nfe_operacao)."), 5, 4)
    b.add(stat("Tributo diferido", """
        SELECT SUM(v_diferido) FROM gold.ag_nfe_ibscbs_mensal""", unit="currencyBRL", color_mode="none",
               desc="gDif: IBS/CBS cujo recolhimento foi postergado (insumos agropecuários, CST 515)."), 5, 4)
    b.add(stat("Carga efetiva", """
        SELECT 100 * SUM(v_ibs + v_cbs) / NULLIF(SUM(v_base_ibscbs), 0) FROM gold.ag_nfe_ibscbs_mensal""",
               unit="percent", decimals=3, color_mode="none",
               desc="Σ tributo / Σ base (nunca a média de percentuais). Referência 2026: 1% nominal."), 5, 4)
    b.add(stat("Emitentes", "SELECT COUNT(DISTINCT sk_emitente) FROM gold.ft_nfe_documento",
               unit="short", color_mode="none"), 4, 4)
    b.add(timeseries("IBS, CBS e diferimento por mês de emissão", [sql_target("""
        SELECT to_timestamp(ano_mes::text, 'YYYYMM') AS time,
               SUM(v_ibs) AS ibs, SUM(v_cbs) AS cbs, SUM(v_diferido) AS diferido
        FROM gold.ag_nfe_ibscbs_mensal GROUP BY 1 ORDER BY 1""", fmt="time_series")],
        unit="currencyBRL", draw="bars"), 24, 8)
    b.add(table("Por classificação tributária", """
        SELECT a.cst_ibscbs AS cst, a.cclasstrib, COALESCE(t.tipo_tributacao, '? não catalogado') AS tipo,
               SUM(a.qtd_itens) AS itens, ROUND(SUM(a.v_base_ibscbs), 2) AS base,
               ROUND(SUM(a.v_ibs), 2) AS ibs, ROUND(SUM(a.v_cbs), 2) AS cbs, ROUND(SUM(a.v_diferido), 2) AS diferido,
               ROUND(100 * SUM(a.v_ibs + a.v_cbs) / NULLIF(SUM(a.v_base_ibscbs), 0), 4) AS carga_pct
        FROM gold.ag_nfe_ibscbs_mensal a
        LEFT JOIN gold.dm_nfe_tributacao t ON t.sk_tributacao = a.cst_ibscbs || a.cclasstrib
        GROUP BY 1, 2, 3 ORDER BY base DESC""", status_cols=()), 12, 8)
    b.add(table("Top 10 emitentes (IBS + CBS)", """
        SELECT p.doc AS cnpj, p.nome, p.uf, COUNT(DISTINCT f.chave_acesso) AS notas,
               ROUND(SUM(f.v_ibs + f.v_cbs), 2) AS ibs_cbs,
               ROUND(100 * SUM(f.v_ibs + f.v_cbs) / NULLIF(SUM(f.vbc_ibscbs), 0), 4) AS carga_pct
        FROM gold.ft_nfe_item f
        JOIN gold.dm_nfe_participante v ON v.sk_participante = f.sk_emitente
        JOIN gold.dm_nfe_participante p ON p.doc = v.doc AND p.fl_vigente
        GROUP BY 1, 2, 3 ORDER BY ibs_cbs DESC LIMIT 10""", status_cols=()), 12, 8)

    return b


# =====================================================================================================
# 5) ANP — data product (operation · batch profile · quality · prices)
# =====================================================================================================
ANP_STEPS = "pipeline = 'anp'"
ANP_LANDING = "pipeline = 'anp' AND step IN ('landing_semanal', 'landing_mensal')"
ANP_TESTS = "(test_unique_id ILIKE '%anp%' OR table_name IN ('dm_postos', 'dm_produtos'))"
DAY_S = 86400


def anp_produto() -> Board:
    b = Board("datalabs-anp", "DataLabs · ANP (combustíveis)",
              "Produto de dados da ANP: cada carga (audit.pipeline_step_runs), perfil do lote, qualidade "
              "(health checks + dbt/Elementary) e preços (gold.ag_anp_preco_semanal).",
              ["datalabs", "anp", "dbt"], refresh="5m", time_from="now-90d")
    b.links = [{"title": "Pipeline health", "type": "link", "url": "/d/datalabs-pipeline-health", "icon": "dashboard"},
               {"title": "Logs explorer", "type": "link", "url": "/d/datalabs-logs", "icon": "doc"},
               {"title": "Airflow · dag_dbt_anp", "type": "link", "url": "http://localhost:8080/dags/dag_dbt_anp",
                "targetBlank": True, "icon": "external link"}]
    b.templating.append({
        "name": "uf", "label": "UF", "type": "query", "datasource": DW,
        "query": "SELECT DISTINCT uf FROM gold.ag_anp_preco_semanal ORDER BY 1",
        "definition": "SELECT DISTINCT uf FROM gold.ag_anp_preco_semanal ORDER BY 1",
        "multi": True, "includeAll": True, "current": {"text": ["All"], "value": ["$__all"]},
        "refresh": 1, "sort": 1})

    # ------------------------------------------------------------- operação
    b.row("Operação — cada carga (audit.pipeline_step_runs)")
    b.add(stat("Última carga", f"""
        SELECT EXTRACT(EPOCH FROM now() - MAX(finished_at)) FROM audit.pipeline_step_runs
        WHERE {ANP_LANDING} AND status = 'success'""", unit="s", decimals=0,
               thresholds=[{"color": GOOD, "value": None}, {"color": WARN, "value": 8 * DAY_S},
                           {"color": CRITICAL, "value": 15 * DAY_S}],
               desc="Tempo desde o último landing com sucesso. Fonte semanal: alerta em 8 dias, crítico em 15."), 4, 4)
    b.add(stat("Linhas na última carga", f"""
        SELECT rows_out FROM audit.pipeline_step_runs
        WHERE {ANP_LANDING} AND status = 'success' ORDER BY started_at DESC LIMIT 1""",
               unit="short", color_mode="none"), 4, 4)
    b.add(stat("Arquivos com falha", f"""
        SELECT COALESCE(SUM(files_failed), 0) FROM audit.pipeline_step_runs
        WHERE {ANP_LANDING} AND $__timeFilter(started_at)""", thresholds=ZERO_GOOD,
               desc="Arquivos rejeitados no landing (ex.: schema drift) no período."), 4, 4)
    b.add(stat("Sucesso dos steps", f"""
        SELECT 100.0 * COUNT(*) FILTER (WHERE status IN ('success', 'skipped')) / NULLIF(COUNT(*), 0)
        FROM audit.pipeline_step_runs WHERE {ANP_STEPS} AND status <> 'running' AND $__timeFilter(started_at)""",
               unit="percent", decimals=1, thresholds=GREEN_RED_RATE), 4, 4)
    b.add(stat("Última execução da DAG", """
        SELECT EXTRACT(EPOCH FROM end_date - start_date) FROM dag_run
        WHERE dag_id = 'dag_dbt_anp' AND end_date IS NOT NULL ORDER BY end_date DESC LIMIT 1""", ds=AF,
               unit="s", decimals=0, color_mode="none", desc="Duração ponta a ponta do último run da dag_dbt_anp."), 4, 4)
    b.add(stat("Coletas na gold", "SELECT COALESCE(SUM(qtd_coletas), 0) FROM gold.ag_anp_preco_semanal",
               unit="short", color_mode="none",
               desc="Lido do agregado (Σ qtd_coletas = linhas da fato; reconciliado por teste dbt)."), 4, 4)
    b.add(table("Cargas recentes", f"""
        SELECT started_at, step, status, ROUND(duration_s::numeric, 1) AS duracao_s,
               files_ok AS arquivos_ok, files_failed AS arquivos_falha, rows_in AS linhas_lidas,
               rows_out AS linhas_gravadas, rows_rejected AS rejeitadas, LEFT(error_message, 80) AS erro
        FROM audit.pipeline_step_runs WHERE {ANP_LANDING} AND $__timeFilter(started_at)
        ORDER BY started_at DESC LIMIT 30"""), 14, 8)
    b.add(table("Tasks mais lentas da dag_dbt_anp (média no período)", """
        SELECT task_id, COUNT(*) AS execucoes, ROUND(AVG(duration)::numeric, 1) AS media_s,
               ROUND(MAX(duration)::numeric, 1) AS max_s, MAX(end_date) AS ultima
        FROM task_instance
        WHERE dag_id = 'dag_dbt_anp' AND state = 'success' AND duration IS NOT NULL AND $__timeFilter(start_date)
        GROUP BY task_id ORDER BY media_s DESC LIMIT 12""", ds=AF, status_cols=(),
                desc="Onde o tempo da DAG vai: landing, modelos dbt (Cosmos) e checks."), 10, 8)
    b.add(timeseries("Duração por step", [sql_target(f"""
        SELECT started_at AS time, step AS metric, duration_s AS value
        FROM audit.pipeline_step_runs
        WHERE ({ANP_STEPS} OR (pipeline = 'obs' AND step = 'health_checks_anp'))
          AND status IN ('success', 'skipped') AND $__timeFilter(started_at)
        ORDER BY 1""", fmt="time_series")], unit="s", draw="points",
        desc="Cada ponto é uma execução. Ganhos de performance (índices, volumes) aparecem aqui."), 24, 7)

    # ------------------------------------------------------------- perfil do lote
    b.row("Perfil do lote — o dado mudou? (metrics → profile, gravado pelo landing)")
    b.add(timeseries("Linhas por produto em cada carga", [sql_target(f"""
        SELECT r.started_at AS time, p.key AS metric, p.value::numeric AS value
        FROM audit.pipeline_step_runs r
        CROSS JOIN LATERAL jsonb_each_text(r.metrics -> 'profile' -> 'rows_by_product') p
        WHERE {ANP_LANDING} AND r.status = 'success' AND $__timeFilter(r.started_at)
        ORDER BY 1""", fmt="time_series")], unit="short", draw="bars", stack=True), 12, 8)
    b.add(timeseries("Preço médio por produto no lote (antes do dbt)", [sql_target(f"""
        SELECT r.started_at AS time, p.key AS metric, p.value::numeric AS value
        FROM audit.pipeline_step_runs r
        CROSS JOIN LATERAL jsonb_each_text(r.metrics -> 'profile' -> 'avg_price_by_product') p
        WHERE {ANP_LANDING} AND r.status = 'success' AND $__timeFilter(r.started_at)
        ORDER BY 1""", fmt="time_series")], unit="currencyBRL", draw="points", min_zero=False,
        overrides=[{"matcher": {"id": "byName", "options": "GLP"},
                    "properties": [{"id": "custom.axisPlacement", "value": "right"}]}],
        desc="Perfil calculado no landing: um salto aqui, antes de chegar à gold, indica arquivo anômalo. "
             "GLP (botijão) no eixo da direita."), 12, 8)
    b.add(timeseries("Cobertura por carga", [sql_target(f"""
        SELECT r.started_at AS time,
               (r.metrics -> 'profile' ->> 'municipios')::int AS municipios,
               (r.metrics -> 'profile' ->> 'bandeiras')::int  AS bandeiras,
               (r.metrics -> 'profile' ->> 'cnpjs')::int      AS cnpjs
        FROM audit.pipeline_step_runs r
        WHERE {ANP_LANDING} AND r.status = 'success' AND r.metrics ? 'profile' AND $__timeFilter(r.started_at)
        ORDER BY 1""", fmt="time_series")], unit="short", draw="points",
        overrides=[{"matcher": {"id": "byName", "options": "cnpjs"},
                    "properties": [{"id": "custom.axisPlacement", "value": "right"}]}],
        desc="Queda brusca de municípios/postos = arquivo incompleto. CNPJs no eixo da direita."), 12, 8)
    b.add(table("Volume da última carga vs. mediana das 10 anteriores", f"""
        SELECT step, last_run_at AS ultima_carga, last_rows_out AS linhas,
               ROUND(median_rows_out::numeric) AS mediana_anteriores, deviation_pct AS desvio_pct
        FROM obs.v_step_volume_baseline WHERE {ANP_STEPS} ORDER BY step""", status_cols=(),
                overrides=[{"matcher": {"id": "byName", "options": "desvio_pct"},
                            "properties": [{"id": "custom.cellOptions", "value": {"type": "color-text"}},
                                           {"id": "thresholds", "value": {"mode": "absolute", "steps": [
                                               {"color": CRITICAL, "value": None}, {"color": WARN, "value": -50},
                                               {"color": GOOD, "value": -20}, {"color": WARN, "value": 20},
                                               {"color": CRITICAL, "value": 50}]}}]}]), 12, 8)

    # ------------------------------------------------------------- qualidade
    b.row("Qualidade — health checks (audit.data_quality_checks) e testes dbt (Elementary)")
    b.add(stat("Checks com falha/erro", """
        SELECT COUNT(*) FROM obs.v_check_last_result WHERE pipeline = 'anp' AND status IN ('fail', 'error')""",
               thresholds=ZERO_GOOD), 6, 4)
    b.add(stat("Checks em alerta", """
        SELECT COUNT(*) FROM obs.v_check_last_result WHERE pipeline = 'anp' AND status = 'warn'""",
               thresholds=ZERO_GOOD_WARN), 6, 4)
    b.add(stat("Checks suspensos", """
        SELECT COUNT(*) FROM obs.v_check_last_result
        WHERE pipeline = 'anp' AND status = 'skipped' AND message LIKE 'suspended:%'""",
               thresholds=ZERO_GOOD_WARN, desc="Suspensão explícita no checks.yml (com motivo). Dívida a quitar."), 6, 4)
    b.add(stat("Testes dbt ANP com falha", f"""
        SELECT COUNT(*) FROM (
            SELECT DISTINCT ON (test_unique_id, column_name, test_sub_type) status
            FROM elementary.elementary_test_results WHERE {ANP_TESTS}
            ORDER BY test_unique_id, column_name, test_sub_type, detected_at DESC) t
        WHERE status IN ('fail', 'error')""", thresholds=ZERO_GOOD), 6, 4)
    b.add(table("Health checks — último resultado", """
        SELECT check_name AS check, check_type AS tipo, status, severity AS severidade,
               observed_value AS observado, expected AS esperado, LEFT(message, 90) AS mensagem, checked_at
        FROM obs.v_check_last_result WHERE pipeline = 'anp' ORDER BY status, check_name"""), 14, 8)
    b.add(table("Testes dbt ANP — último resultado não aprovado", f"""
        SELECT COALESCE(test_short_name, test_type) AS teste, table_name AS modelo, column_name AS coluna,
               status, failures AS registros, detected_at
        FROM (SELECT DISTINCT ON (test_unique_id, column_name, test_sub_type) *
              FROM elementary.elementary_test_results WHERE {ANP_TESTS}
              ORDER BY test_unique_id, column_name, test_sub_type, detected_at DESC) t
        WHERE status <> 'pass' ORDER BY failures DESC NULLS LAST"""), 10, 8)

    # ------------------------------------------------------------- negócio
    b.row("Preços — gold.ag_anp_preco_semanal (filtro: UF)")
    b.add(stat("Semana mais recente", """
        SELECT EXTRACT(EPOCH FROM MAX(semana)::timestamp) * 1000 FROM gold.ag_anp_preco_semanal""",
               unit="dateTimeAsLocalNoDateIfToday", color_mode="none"), 6, 4)
    b.add(stat("Postos na última semana", """
        SELECT SUM(qtd_postos) FROM (
            SELECT uf, MAX(qtd_postos) AS qtd_postos FROM gold.ag_anp_preco_semanal
            WHERE uf IN ($uf) AND semana = (SELECT MAX(semana) FROM gold.ag_anp_preco_semanal) GROUP BY uf) t""",
               unit="short", color_mode="none",
               desc="Maior nº de postos entre os produtos de cada UF (um posto vende vários produtos)."), 6, 4)
    b.add(stat("Gasolina — preço médio (última semana)", """
        SELECT SUM(preco_medio * qtd_coletas) / NULLIF(SUM(qtd_coletas), 0) FROM gold.ag_anp_preco_semanal
        WHERE produto = 'GASOLINA' AND uf IN ($uf)
          AND semana = (SELECT MAX(semana) FROM gold.ag_anp_preco_semanal)""",
               unit="currencyBRL", decimals=3, color_mode="none",
               desc="Média ponderada pelas coletas (nunca a média das médias por UF)."), 6, 4)
    b.add(stat("Etanol / gasolina", """
        WITH s AS (SELECT produto, SUM(preco_medio * qtd_coletas) / NULLIF(SUM(qtd_coletas), 0) AS p
                   FROM gold.ag_anp_preco_semanal
                   WHERE produto IN ('ETANOL', 'GASOLINA') AND uf IN ($uf)
                     AND semana = (SELECT MAX(semana) FROM gold.ag_anp_preco_semanal) GROUP BY produto)
        SELECT 100 * MAX(p) FILTER (WHERE produto = 'ETANOL') / NULLIF(MAX(p) FILTER (WHERE produto = 'GASOLINA'), 0)
        FROM s""", unit="percent", decimals=1,
               thresholds=[{"color": GOOD, "value": None}, {"color": NEUTRAL, "value": 70}],
               desc="Regra de bolso: abaixo de 70% o etanol compensa."), 6, 4)
    b.add(timeseries("Preço médio semanal por produto", [sql_target("""
        SELECT semana::timestamp AS time, produto AS metric,
               SUM(preco_medio * qtd_coletas) / NULLIF(SUM(qtd_coletas), 0) AS value
        FROM gold.ag_anp_preco_semanal
        WHERE uf IN ($uf) AND $__timeFilter(semana)
        GROUP BY 1, 2 ORDER BY 1""", fmt="time_series")], unit="currencyBRL", min_zero=False,
        overrides=[{"matcher": {"id": "byName", "options": "GLP"},
                    "properties": [{"id": "custom.axisPlacement", "value": "right"}]}],
        desc="GLP (botijão 13 kg) no eixo da direita."), 24, 8)
    b.add(table("Maiores variações: última semana vs. anterior", """
        WITH s AS (
            SELECT uf, produto, semana, preco_medio,
                   LAG(preco_medio) OVER (PARTITION BY uf, produto ORDER BY semana) AS anterior,
                   ROW_NUMBER() OVER (PARTITION BY uf, produto ORDER BY semana DESC) AS rn
            FROM gold.ag_anp_preco_semanal
            WHERE uf IN ($uf) AND semana >= (SELECT MAX(semana) FROM gold.ag_anp_preco_semanal) - 7)
        SELECT uf, produto, semana, ROUND(preco_medio::numeric, 3) AS preco, ROUND(anterior::numeric, 3) AS anterior,
               ROUND((100 * (preco_medio / anterior - 1))::numeric, 2) AS variacao_pct
        FROM s WHERE rn = 1 AND anterior > 0
        ORDER BY ABS(preco_medio / anterior - 1) DESC LIMIT 15""", status_cols=(),
                overrides=[{"matcher": {"id": "byName", "options": "variacao_pct"},
                            "properties": [{"id": "custom.cellOptions", "value": {"type": "color-text"}},
                                           {"id": "thresholds", "value": {"mode": "absolute", "steps": [
                                               {"color": GOOD, "value": None}, {"color": WARN, "value": 2},
                                               {"color": CRITICAL, "value": 5}]}}]}]), 12, 9)
    b.add(table("Preço médio por UF (última semana)", """
        SELECT uf,
               ROUND(AVG(preco_medio) FILTER (WHERE produto = 'GASOLINA')::numeric, 3)   AS gasolina,
               ROUND(AVG(preco_medio) FILTER (WHERE produto = 'ETANOL')::numeric, 3)     AS etanol,
               ROUND(AVG(preco_medio) FILTER (WHERE produto = 'DIESEL S10')::numeric, 3) AS diesel_s10,
               ROUND(AVG(preco_medio) FILTER (WHERE produto = 'GNV')::numeric, 3)        AS gnv,
               ROUND(AVG(preco_medio) FILTER (WHERE produto = 'GLP')::numeric, 2)        AS glp,
               SUM(qtd_coletas) AS coletas
        FROM gold.ag_anp_preco_semanal
        WHERE uf IN ($uf) AND semana = (SELECT MAX(semana) FROM gold.ag_anp_preco_semanal)
        GROUP BY uf ORDER BY gasolina DESC NULLS LAST""", status_cols=()), 12, 9)

    return b


# =====================================================================================================
# 6) RAG · LC 214 (ADR 0010-0015): is the gate standing, are the metrics inside the contract, is anything degrading?
# =====================================================================================================
def rag_lc214() -> Board:
    b = Board("datalabs-rag-lc214", "DataLabs · RAG LC 214",
              "LC 214/2025 RAG: data contract, retrieval gate (lc05), answer gate (lc06), drift and cost, LLM usage per "
              "call, and the batch mode (rtc04: one explanation per official cClassTrib). Gate series come from "
              "audit.pipeline_step_runs (each gate records its own floor); token usage from ai.llm_call.",
              ["datalabs", "rag", "lc214", "observability"], time_from="now-30d")
    b.links = [{"title": "Pipeline health", "type": "link", "url": "/d/datalabs-pipeline-health", "icon": "dashboard"}]

    run = "pipeline = 'lc214' AND step = '{step}' AND status IN ('success','failed')"
    ev, gen = run.format(step="evaluate_retrieval"), run.format(step="generate_answers")

    def last(step_filter, expr):
        """expr over the metrics of the latest finished run of a gate (NULL until a run records it)."""
        return (f"SELECT {expr} FROM (SELECT metrics AS m, status, exit_code FROM audit.pipeline_step_runs "
                f"WHERE {step_filter} ORDER BY started_at DESC LIMIT 1) l")

    def f(key):
        return f"(m->>'{key}')::float"

    def margin(prefix_keys):
        return "LEAST(" + ", ".join(f"{f(k)} - {f('floor_' + k)}" for k in prefix_keys) + ")"

    def series(step_filter, pairs):
        """value x floor, long format. pairs = [(label, metric key, floor key | None)]."""
        parts = []
        for label, key, floor in pairs:
            parts.append(f"SELECT started_at AS time, '{label}' AS metric, {f2(key)} AS value "
                         f"FROM audit.pipeline_step_runs WHERE {step_filter} AND metrics ? '{key}' AND $__timeFilter(started_at)")
            if floor:
                parts.append(f"SELECT started_at AS time, '{label} · floor' AS metric, {f2(floor)} AS value "
                             f"FROM audit.pipeline_step_runs WHERE {step_filter} AND metrics ? '{floor}' "
                             f"AND $__timeFilter(started_at)")
        return sql_target(" UNION ALL ".join(parts) + " ORDER BY 1", fmt="time_series")

    def f2(key):
        return f"(metrics->>'{key}')::float"

    def ts(title, pairs, step_filter, desc, unit="percentunit", soft_max=None):
        # Runs are weekly and sparse: points always shown (two runs minutes apart draw a zero-length line), no
        # fill (a fill under one point is a vertical stripe to zero). Floors keep their points too, smaller:
        # a floor that is not visible cannot answer "is the gate standing?".
        p = timeseries(title, [series(step_filter, pairs)], unit=unit, desc=desc, min_zero=True,
                       overrides=[{"matcher": {"id": "byRegexp", "options": ".* · floor"},
                                   "properties": [{"id": "custom.lineStyle", "value": {"fill": "dash", "dash": [10, 10]}},
                                                  {"id": "custom.pointSize", "value": 5}]}])
        custom = p["fieldConfig"]["defaults"]["custom"]
        custom.update(showPoints="always", fillOpacity=0)
        if soft_max is None and unit == "percentunit":
            soft_max = 1
        if soft_max is not None:
            custom["axisSoftMax"] = soft_max
        return p

    b.add(text("**How to read.** Solid line = the run's metric; dashed = the gate floor "
               "(baseline − a tolerance of 1 case). Gate standing = the solid line does not cross the dashed one. "
               "*Margin* = the smallest distance to the floor. The model's wording changes between runs; its verdict "
               "does not (text drift is recorded, not a failure).", "Reading guide"), 24, 3)

    b.row("1 · Verdict of the latest run")
    # a stat panel does not show a text field: the verdict is a number with value mappings
    # 1 = passed the gate; 0 = the gate (or the step) failed; 2 = killed from outside (SIGTERM/SIGKILL: a stop, a
    # restart, the OOM killer): says nothing about quality, so it must not read as a failed gate
    verdict = [{"type": "value", "options": {"1": {"text": "✔ passing", "color": GOOD, "index": 0},
                                              "0": {"text": "✖ failed", "color": CRITICAL, "index": 1},
                                              "2": {"text": "⏸ interrupted", "color": SERIOUS, "index": 2}}},
               {"type": "special", "options": {"match": "null", "result": {"text": "no run yet", "color": NEUTRAL,
                                                                           "index": 3}}}]
    verdict_sql = "CASE WHEN status = 'success' THEN 1 WHEN exit_code IN (137, 143) THEN 2 ELSE 0 END"
    waiting = [{"type": "special", "options": {"match": "null", "result": {
        "text": "awaiting first run", "color": NEUTRAL, "index": 0}}}]
    b.add(stat("Retrieval gate (lc05)", last(ev, verdict_sql), mappings=verdict,
               thresholds=[{"color": CRITICAL, "value": None}, {"color": GOOD, "value": 1}],
               desc="Latest evaluate_retrieval result: passing = within the floor; failed = regression or step error; "
                    "interrupted = process killed from outside (SIGTERM), unrelated to quality."), 4, 4)
    b.add(stat("Answer gate (lc06)", last(gen, verdict_sql), mappings=verdict,
               thresholds=[{"color": CRITICAL, "value": None}, {"color": GOOD, "value": 1}],
               desc="Latest generate_answers result (dev subset, ADR 0015). Interrupted = process killed from outside "
                    "(SIGTERM): run it again, quality was not measured."), 4, 4)
    steps_margin = [{"color": CRITICAL, "value": None}, {"color": GOOD, "value": 0}]
    ret_keys = [f"{g}_{m}" for g in ("fiscal", "formal") for m in ("success_at_k", "mrr", "context_recall")]
    b.add(stat("Minimum margin · retrieval", last(ev, margin(ret_keys)), unit="percentunit", decimals=1,
               thresholds=steps_margin, mappings=waiting,
               desc="Smallest (metric − floor) across success@k, MRR and context_recall. Negative = regression. "
                    "A metric exactly on its baseline has a margin of 1 case (the tolerance): that is rest, not an alert. "
                    "Empty until the first run that records the floors."), 4, 4)
    gen_keys = [f"{g}_{m}" for g in ("fiscal", "formal") for m in ("refusal_accuracy", "citation_recall")]
    b.add(stat("Minimum margin · answers", last(gen, margin(gen_keys)), unit="percentunit", decimals=1,
               thresholds=steps_margin, mappings=waiting,
               desc="Smallest (metric − floor) across refusal accuracy and citation recall, per group. On the baseline the "
                    "margin is the tolerance of 1 case (14 pp in the fiscal group, 25 in the formal one)."), 4, 4)
    b.add(stat("False answers",
               last(gen, f"COALESCE({f('fiscal_false_answers')}, 0) + COALESCE({f('formal_false_answers')}, 0)"),
               thresholds=ZERO_GOOD, decimals=0, mappings=waiting,
               desc="An answer shown for a question the law does not answer. The error the 3 barriers exist to stop: "
                    "ceiling = 0, no tolerance."), 4, 4)
    b.add(stat("Data checks (latest round)", """
        SELECT COUNT(*) FILTER (WHERE status NOT IN ('pass','skipped')) AS failures FROM audit.data_quality_checks
        WHERE pipeline = 'lc214' AND check_run_id = (SELECT check_run_id FROM audit.data_quality_checks
                                                     WHERE pipeline = 'lc214' ORDER BY checked_at DESC LIMIT 1)""",
               thresholds=ZERO_GOOD, decimals=0, desc="lc214 health checks that did not pass in the latest round."), 4, 4)

    b.row("2 · Data contract (lc01 → lc04): what each step delivered")
    b.add(table("Latest state of each step", """
        SELECT s.step AS step, s.status, s.started_at AS started, ROUND(s.duration_s::numeric) AS duration_s,
               s.rows_in AS rows_in, s.rows_out AS rows_out,
               (SELECT MAX(started_at) FROM audit.pipeline_step_runs x
                WHERE x.pipeline = 'lc214' AND x.step = s.step AND x.status = 'success') AS last_success
        FROM (SELECT DISTINCT ON (step) * FROM audit.pipeline_step_runs WHERE pipeline = 'lc214'
              ORDER BY step, started_at DESC) s
        ORDER BY array_position(ARRAY['extract_source','parse_dispositivos','build_chunks','load_postgres',
                                      'embed_chunks','golden_contract','evaluate_retrieval','generate_answers'], s.step)""",
        desc="skipped (exit 99) = the output was already up to date for this input and code version; not a failure.",
        overrides=[{"matcher": {"id": "byName", "options": c}, "properties": [{"id": "custom.minWidth", "value": 150}]}
                   for c in ("started", "last_success")]), 12, 9)
    b.add(table("Health checks (latest round)", """
        SELECT check_name AS check, check_type AS type, status, severity AS severity,
               ROUND(observed_value::numeric, 3) AS observed, LEFT(message, 70) AS message
        FROM audit.data_quality_checks
        WHERE pipeline = 'lc214' AND check_run_id = (SELECT check_run_id FROM audit.data_quality_checks
                                                     WHERE pipeline = 'lc214' ORDER BY checked_at DESC LIMIT 1)
        ORDER BY check_name""",
        desc="Law × serving parity, single version, chunks × vectors parity, same law in the vectors, volume and freshness.",
        overrides=[{"matcher": {"id": "byName", "options": "check"}, "properties": [{"id": "custom.width", "value": 250}]},
                   {"matcher": {"id": "byName", "options": "message"}, "properties": [{"id": "custom.minWidth", "value": 260}]}]),
        12, 9)
    b.add(timeseries("Volumes: provisions, chunks", [sql_target("""
        SELECT started_at AS time, step AS metric, rows_out::float AS value FROM audit.pipeline_step_runs
        WHERE pipeline = 'lc214' AND step IN ('parse_dispositivos','build_chunks') AND status = 'success'
          AND $__timeFilter(started_at) ORDER BY 1""", fmt="time_series")], draw="points",
        desc="Parsed provisions (≥ 4,000 by the check) and chunks. An amendment moves these numbers; "
             "a drop with no amendment is a broken parser."), 12, 7)
    b.add(table("Routing and self-citations (golden contract)", """
        SELECT started_at AS started, status, rows_in AS cases, (metrics->>'routing_accuracy')::float AS routing,
               (metrics->>'self_ref_rate')::float AS self_citations
        FROM audit.pipeline_step_runs WHERE pipeline = 'lc214' AND step = 'golden_contract'
          AND status IN ('success','failed') AND $__timeFilter(started_at) ORDER BY started_at DESC LIMIT 10""",
        desc="Do the golden set labels still hold for the current law version? Routing must be 100%; "
             "resolved self-citations ≥ 99%."), 12, 7)

    b.row("3 · Retrieval gate (lc05): does the right provision reach the context?")
    for title, key, desc in (("Success@k", "success_at_k", "Every expected provision in the top-k. Gated."),
                             ("MRR", "mrr", "Position of the first hit (mean of the inverse rank). Gated."),
                             ("Context recall", "context_recall",
                              "Expected provisions in the context built for the LLM (token budget). Gated.")):
        pairs = [(g, f"{g}_{key}", f"floor_{g}_{key}") for g in ("fiscal", "formal")]
        b.add(ts(title, pairs, ev, desc), 8, 8)
    b.add(ts("Fiscal × formal gap (paired)", [("gap", "paired_gap", None)], ev,
             "success@k of the formal phrasing minus the same question in fiscal vocabulary. "
             "Measures the vocabulary the retriever does not cover; informational, not gated."), 12, 7)
    b.add(ts("Hit@k and Recall@k (informational)",
             [(f"{g} {m}", f"{g}_{m}", None) for g in ("fiscal", "formal") for m in ("hit_at_k", "recall_at_k")], ev,
             "Not gated: they help explain a drop in success@k."), 12, 7)

    b.row("4 · Answer gate (lc06): answers right, refuses when it should, cites what exists?")
    b.add(ts("Refusal accuracy",
             [(g, f"{g}_refusal_accuracy", f"floor_{g}_refusal_accuracy") for g in ("fiscal", "formal")], gen,
             "Verdict accuracy: answer when the law has an answer, refuse when it has not. Gated."), 8, 8)
    b.add(ts("Citation recall",
             [(g, f"{g}_citation_recall", f"floor_{g}_citation_recall") for g in ("fiscal", "formal")], gen,
             "Of the expected answers, how many cite the expected provision. Gated."), 8, 8)
    b.add(ts("Citation validity", [(g, f"{g}_citation_validity", None) for g in ("fiscal", "formal")], gen,
             "Citations that exist in the law AND were in the context shown. Below 100% = the model cited what "
             "it did not see."), 8, 8)
    b.add(ts("False answers and false refusals",
             [(f"{g} {k}", f"{g}_{k}", None) for g in ("fiscal", "formal") for k in ("false_answers", "false_refusals")],
             gen, "false_answers: ceiling 0 (strict gate). false_refusals: the cost of being conservative, "
                   "where quality is being lost today.", unit="none"), 12, 7)
    b.add(ts("Share of replies the model says it can answer",
             [(f"{g} model_says_answerable", f"{g}_model_says_answerable", None) for g in ("fiscal", "formal")], gen,
             "How often the model claims it can answer, before the barriers. Stuck near 0 = the model refuses everything."), 12, 7)

    b.row("5 · Drift and cost")
    b.add(ts("Drift since the baseline",
             [("verdict flips", "verdict_flips", None), ("texts reworded", "text_changed", None),
              ("expected citation changed", "cited_expected_changed", None)], gen,
             "A record, not a gate. Stable verdict + reworded text = non-reproducible wording; "
             "a verdict flip = behaviour changed.", unit="none", soft_max=11), 12, 7)
    b.add(ts("Latency per phrasing (s)",
             [(f"{g} p50", f"{g}_latency_p50_s", None) for g in ("fiscal", "formal")]
             + [(f"{g} max", f"{g}_latency_max_s", None) for g in ("fiscal", "formal")], gen,
             "CPU, qwen2.5:3b, num_ctx 6144. DAG budget: 90 min for 11 phrasings.", unit="s"), 12, 7)
    b.add(ts("Tokens per word (budget calibration)", [("measured", "tokens_per_word", None)], gen,
             "The retriever estimates 1.7 tokens/word; lc06 measures it with prompt_eval_count. An estimate below "
             "the measured value = context overflowing num_ctx.", unit="none"), 12, 7)
    b.add(table("Answer gate runs", """
        SELECT started_at AS started, status, ROUND(duration_s::numeric) AS duration_s, metrics->>'variant' AS variant,
               metrics->>'decision' AS rule, (metrics->>'fiscal_refusal_accuracy')::float AS fiscal_refusal_acc,
               (metrics->>'formal_citation_recall')::float AS formal_cit_recall,
               (metrics->>'verdict_flips')::int AS flips, exit_code, LEFT(error_message, 60) AS error
        FROM audit.pipeline_step_runs WHERE pipeline = 'lc214' AND step = 'generate_answers' AND status <> 'running'
          AND $__timeFilter(started_at) ORDER BY started_at DESC LIMIT 20""",
        desc="Includes skipped runs (--once: same fingerprint, nothing to generate). exit_code 143 = killed from "
             "outside (interrupted), 1 = the gate or the step failed."), 12, 7)

    # ADR 0018: one row per LLM request (lc06 + the ANP assistant), tokens as the model reported them
    b.row("6 · LLM usage per call (ai.llm_call): tokens per prompt, every app")
    calls = "FROM ai.llm_call WHERE $__timeFilter(called_at)"
    b.add(stat("LLM calls", f"SELECT COUNT(*) {calls}", unit="short", color_mode="none",
               desc="Requests sent to the LLM in the time range (routes sql/clarify never call it)."), 4, 4)
    b.add(stat("Prompt tokens", f"SELECT SUM(prompt_tokens) {calls}", unit="short", color_mode="none",
               desc="Input tokens: system + context + question, as the model counted them."), 4, 4)
    b.add(stat("Completion tokens", f"SELECT SUM(completion_tokens) {calls}", unit="short", color_mode="none",
               desc="Output tokens (eval_count)."), 4, 4)
    b.add(stat("Avg prompt tokens / call", f"SELECT ROUND(AVG(prompt_tokens)) {calls}", unit="short",
               color_mode="none", desc="Compare with num_ctx (6144 for lc06): the context budget in use."), 4, 4)
    b.add(stat("Reported share", f"SELECT AVG(CASE WHEN token_method = 'reported' THEN 1.0 ELSE 0.0 END) {calls}",
               unit="percentunit", decimals=0, mappings=NULL_NEUTRAL,
               thresholds=[{"color": CRITICAL, "value": None}, {"color": WARN, "value": 0.9}, {"color": GOOD, "value": 1}],
               desc="Calls whose tokens came from the model's own count. Below 100% = some numbers are estimates "
                    "(check llm_usage_estimated_calls)."), 4, 4)
    b.add(stat("Prompts at the context limit",
               f"SELECT COUNT(*) {calls} AND num_ctx IS NOT NULL AND prompt_tokens_reported >= num_ctx",
               thresholds=ZERO_GOOD_WARN, desc="Prompt reached num_ctx: the server truncated it before the model "
                                               "read it (check llm_prompt_fills_context)."), 4, 4)
    b.add(timeseries("Tokens per day, by app", [sql_target(f"""
        SELECT date_trunc('day', called_at) AS time, app || ' · prompt' AS metric, SUM(prompt_tokens) AS value
        {calls} GROUP BY 1, 2
        UNION ALL
        SELECT date_trunc('day', called_at), app || ' · completion', SUM(COALESCE(completion_tokens, 0))
        {calls} GROUP BY 1, 2 ORDER BY 1""", fmt="time_series")], unit="short", draw="bars", stack=True,
        desc="Daily consumption. Prompt dominates in RAG: the retrieved context is most of the input."), 12, 8)
    p = timeseries("Prompt tokens per call: reported vs estimate", [sql_target(f"""
        SELECT called_at AS time, app || ' · reported' AS metric, prompt_tokens_reported AS value
        {calls} AND prompt_tokens_reported IS NOT NULL
        UNION ALL
        SELECT called_at, app || ' · estimate (words × tokens/word)', prompt_tokens_estimate {calls}
        ORDER BY 1""", fmt="time_series")], unit="short",
        desc="One point per prompt. The gap is the error of the budget the retriever plans with "
             "(check llm_token_estimate_drift: median error ≤ 25%).")
    p["fieldConfig"]["defaults"]["custom"].update(drawStyle="points", showPoints="always", fillOpacity=0)
    b.add(p, 12, 8)
    b.add(table("Usage by app · model · route", f"""
        SELECT app, model, COALESCE(route, '–') AS route, COUNT(*) AS calls,
               ROUND(AVG(prompt_tokens)) AS avg_prompt, MAX(prompt_tokens) AS max_prompt,
               ROUND(AVG(completion_tokens)) AS avg_completion, SUM(total_tokens) AS total_tokens,
               ROUND((percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms) / 1000.0)::numeric, 1) AS p95_latency_s,
               COUNT(*) FILTER (WHERE done_reason = 'length') AS cut_by_num_predict
        {calls} GROUP BY 1, 2, 3 ORDER BY total_tokens DESC""",
        desc="Where the tokens go. cut_by_num_predict = replies truncated by the answer budget."), 12, 8)
    b.add(table("Latest calls (the prompt itself is never stored)", f"""
        SELECT called_at AS called, app, route, tags->>'case' AS "case", tags->>'phrasing' AS phrasing,
               prompt_tokens, completion_tokens, token_method AS method, prompt_tokens_estimate AS estimate,
               ROUND(latency_ms / 1000.0, 1) AS latency_s, done_reason, LEFT(prompt_sha256, 12) AS prompt_hash
        {calls} ORDER BY called_at DESC LIMIT 50""",
        desc="One row per prompt. The same prompt_hash = the same prompt sent again (repeatable run)."), 12, 8)

    # ADR 0018, value of the spend: lc06 records each call after its decision (tags.outcome)
    outcome = "COALESCE(tags->>'outcome', 'not recorded')"
    gen_calls = f"{calls} AND app = 'lc214_generate'"
    b.add(stat("Useful token share (lc06)", f"""
        SELECT SUM(total_tokens) FILTER (WHERE tags->>'outcome' = 'answered')::numeric
               / NULLIF(SUM(total_tokens), 0)
        {gen_calls} AND tags ? 'outcome'""", unit="percentunit", decimals=0, color_mode="none",
        mappings=NULL_NEUTRAL,
        desc="Tokens of calls that became an answer (with a valid citation) over all tokens lc06 spent. The rest "
             "went to refusals: the model's own, no valid citation, a truncated or unreadable reply. Not a quality "
             "gate (a refusal of an unanswerable question is correct): the cost side of the refusal rate."), 6, 8)
    b.add(table("Tokens by outcome (lc06)", f"""
        SELECT {outcome} AS outcome, COALESCE(tags->>'citations_from', '–') AS citations_from, COUNT(*) AS calls,
               SUM(total_tokens) AS total_tokens, ROUND(AVG(total_tokens)) AS avg_tokens,
               ROUND(100.0 * SUM(total_tokens) / NULLIF(SUM(SUM(total_tokens)) OVER (), 0), 1) AS pct_tokens,
               ROUND((SUM(latency_ms) / 1000.0)::numeric, 0) AS cpu_s
        {gen_calls} GROUP BY 1, 2 ORDER BY total_tokens DESC""",
        desc="Where lc06's tokens went. answered/text = the model left the citations field empty and cited in its "
             "text (read under the model_text rule). cpu_s = seconds of generation spent on each outcome."), 18, 8)

    # ------------------------------------------------------------- 7 batch mode: explanation per cClassTrib (ADR 0022)
    # ai.rtc_cclasstrib_explicacao: DDL table, empty until the AI profile runs dag_rtc_explain
    b.row("7 · Batch mode (rtc04): one explanation per cClassTrib, context chosen by the bridge, not by search")
    b.add(text("**Same model, same barriers, another way of serving.** Rows 3–4 are the online mode: a question, a "
               "vector search, an answer. This row is the batch mode: for each official cClassTrib the context is "
               "decided by data (the provisions the bridge linked), so the search is out of the experiment. A weak "
               "online answer with a strong batch explanation points at retrieval, not at the model.",
               "Online × batch"), 24, 3)
    b.add(stat("Explained", """
        SELECT 100.0 * COUNT(*) FILTER (WHERE outcome = 'explained')
               / NULLIF(COUNT(*) FILTER (WHERE outcome <> 'no_anchor'), 0)
        FROM ai.rtc_cclasstrib_explicacao WHERE NOT pendente""", unit="percent", decimals=1,
               desc="cClassTribs linked to a provision by the bridge whose explanation passed the barriers (it cites a "
                    "provision the context showed). The rest were refused and show the refusal text."), 6, 4)
    b.add(stat("Cite the bridge", """
        SELECT 100.0 * COUNT(*) FILTER (WHERE cita_ponte) / NULLIF(COUNT(*), 0)
        FROM ai.rtc_cclasstrib_explicacao WHERE outcome = 'explained' AND NOT pendente""", unit="percent",
               decimals=1, color_mode="none",
               desc="Explanations citing the provision the Receita points to (or a part of it), not a neighbour in "
                    "the same article. No colour on purpose: the explain gate judges a drop against the committed "
                    "baseline (explain_baseline.yml), not a fixed bar."), 6, 4)
    b.add(stat("Percentages without source", """
        SELECT COUNT(*) FROM ai.rtc_cclasstrib_explicacao
        WHERE outcome = 'explained' AND cardinality(numeros_sem_fonte) > 0 AND NOT pendente""",
               thresholds=[{"color": GOOD, "value": None}, {"color": WARN, "value": 1}],
               desc="Explanations stating a percentage that is neither in the Receita's table nor in the law's text."),
          6, 4)
    b.add(stat("Pending", """
        SELECT COUNT(*) FROM ai.rtc_cclasstrib_explicacao WHERE pendente""",
               thresholds=[{"color": GOOD, "value": None}, {"color": WARN, "value": 1}],
               desc="Planned and not reached yet: never generated (no text) or waiting to be regenerated (the previous "
                    "text stays visible). Each run spends at most RTC_EXPLAIN_MAX_MINUTES."), 6, 4)
    b.add(table("Explanations (source: LC 214/2025)", """
        SELECT e.cclasstrib, e.grupo_tributo AS grupo, e.outcome, e.cita_ponte,
               array_to_string(e.fontes, '; ') AS fontes, array_to_string(e.numeros_sem_fonte, ', ') AS sem_fonte,
               e.explicacao, e.model, e.generated_at
        FROM ai.rtc_cclasstrib_explicacao e
        ORDER BY (e.outcome = 'explained' AND e.cita_ponte AND cardinality(e.numeros_sem_fonte) = 0), e.cclasstrib,
                 e.grupo_tributo LIMIT 250""", status_cols=()), 24, 10)
    return b


# =====================================================================================================
# 7) RTC — official cClassTrib/NCM tables of the Receita calculator (ADR 0019, amendment 3)
# =====================================================================================================
# Columns of type date go out as DD/MM/YYYY text: Grafana reads a date as midnight UTC and a browser west of UTC
# shows the day before (2026-11-18 -> 2026-11-17 21:00).
# Reads only DDL objects (obs.v_rtc_*, ctrl.rtc_*, audit.*, elementary.*) and the Postgres catalog: never ref_rtc
# (created by rtc02) nor the RTC dbt models, so every panel works on a fresh clone and in the CI SQL test.
RTC_IN_USE = "SELECT carga_id FROM obs.v_rtc_carga WHERE in_use"
RTC_CCLASSTRIB = "table_name = 'CLASSIFICACAO_TRIBUTARIA'"
# dbt tests inherit the tags of their model: the domain tag rtc selects all of them (35 on table 1.7.2)
RTC_TESTS = "(tags ILIKE '%\"rtc\"%' OR test_unique_id ILIKE '%rtc%')"
RTC_CHECKS = "pipeline IN ('rtc', 'rtc_explain')"
RTC_FETCH = "pipeline = 'rtc' AND step = 'fetch_source'"
RTC_STEPS = "(pipeline = 'rtc' OR (pipeline = 'obs' AND step IN ('health_checks_rtc', 'health_checks_rtc_explain')))"
HOUR_S = 3600


def day_text(expr: str) -> str:
    """A date as text: a stat with a date unit shifts a midnight to the previous day in a browser west of UTC."""
    return f"to_char({expr}, 'DD/MM/YYYY')"


RTC_ADERENCIA = "gold.ag_nfe_aderencia_rtc_mensal"
ADERENCIA_MOTIVO = """CASE status_aderencia
    WHEN 'sem_cclasstrib' THEN 'sem cClassTrib' WHEN 'cclasstrib_inexistente' THEN 'cClassTrib inexistente'
    WHEN 'cclasstrib_fora_vigencia' THEN 'fora de vigência' WHEN 'cst_incompativel' THEN 'CST incompatível'
    WHEN 'ncm_inelegivel' THEN 'NCM inelegível' WHEN 'reducao_divergente' THEN 'redução divergente'
    ELSE status_aderencia END"""
# A motive is a category, not a state: never the status greens/yellows/oranges/reds (an error drawn in green reads
# as healthy). Fixed per motive, so a color means the same motive on every refresh. The three motives the data
# actually shows (CST, NCM, redução) get three different hues (blue, purple, cyan): tones of one hue cannot be told
# apart in a stacked bar. The rare ones take lighter/darker variants.
ADERENCIA_CORES = {"CST incompatível": "#3274D9", "NCM inelegível": "#A352CC", "redução divergente": "#00B5D8",
                   "sem cClassTrib": "#8AB8FF", "cClassTrib inexistente": "#1F3F8F", "fora de vigência": "#DEB6F2"}


def rtc_referencia() -> Board:
    b = Board("datalabs-rtc", "DataLabs · RTC (tabelas oficiais)",
              "Tabelas oficiais cClassTrib/NCM da calculadora RTC da Receita (ADR 0019). Pipeline (linhas 1-6): "
              "frescor da versão em uso e da vigilância da fonte, versões e coletas, tamanho das tabelas, vigência "
              "dos dados, testes e checks, lendo objetos do DDL (ctrl.rtc_*, obs.v_rtc_*, audit, elementary) e o "
              "catálogo do Postgres, e a ponte das referências legais à LC 214 (ADR 0021). Analytics (linha 7): a "
              "aderência dos itens de NF-e à tabela oficial, do gold.",
              ["datalabs", "rtc", "nfe", "observability", "data-quality"], refresh="5m", time_from="now-90d")
    b.links = [{"title": "Pipeline health", "type": "link", "url": "/d/datalabs-pipeline-health", "icon": "dashboard"},
               {"title": "NF-e (IBS/CBS)", "type": "link", "url": "/d/datalabs-nfe", "icon": "dashboard"},
               {"title": "Logs explorer", "type": "link", "url": "/d/datalabs-logs", "icon": "doc"},
               {"title": "Airflow · dag_rtc_ref", "type": "link", "url": "http://localhost:8080/dags/dag_rtc_ref",
                "targetBlank": True, "icon": "external link"},
               {"title": "Fonte: calculadora-rtc-regime-regular", "type": "link", "targetBlank": True,
                "url": "https://github.com/ReceitaFederal/calculadora-rtc-regime-regular", "icon": "external link"}]
    none_loaded = [{"type": "special", "options": {"match": "null", "result": {"text": "nenhuma carga",
                                                                               "color": NEUTRAL}}}]

    b.add(text("**Duas idades, duas perguntas.** *Versão publicada há* = idade da tabela em uso, contada do commit "
               "do espelho da Receita: sobe enquanto a Receita não publica (alerta acima de 45 dias). *Fonte "
               "verificada há* = quando o pipeline perguntou à fonte pela última vez (alerta acima de 30 h, DAG "
               "diária). Tabela velha com fonte verificada ontem = a Receita não publicou; fonte sem verificação = "
               "o pipeline parou de olhar. **Vigência** é a data do próprio dado (quando cada cClassTrib vale), "
               "avaliada hoje. **Ponte** (linha 6) liga cada referência legal da tabela ao dispositivo da LC 214. **Aderência** (linha 7) é o uso da tabela: os itens de NF-e seguem a classificação "
               "oficial? Faixas: *[observabilidade]* saúde da carga · *[dados]* o que chegou · "
               "*[qualidade]* o dado está certo? · *[analytics]* o que o dado responde", "Como ler"), 24, 4)

    # ------------------------------------------------------------- 1 freshness
    b.row("1 · Frescor — a versão em uso e a vigilância da fonte [observabilidade]")
    b.add(stat("Versão em uso", "SELECT release || ' · ' || database_version FROM obs.v_rtc_carga WHERE in_use",
               text_value=True, color_mode="none", mappings=none_loaded,
               desc="Release da calculadora (pom.xml) e última migração da base (V00nn) que ref_rtc tem agora."), 4, 4)
    b.add(stat("Versão publicada há", "SELECT EXTRACT(EPOCH FROM now() - published_at) FROM obs.v_rtc_carga WHERE in_use",
               unit="dtdurations", decimals=0, mappings=none_loaded,
               thresholds=[{"color": GOOD, "value": None}, {"color": WARN, "value": 45 * DAY_S}],
               desc="Desde o commit do espelho da Receita que trouxe a versão em uso (source_committed_at; built_at "
                    "para versões carregadas antes da emenda 3). Check rtc_reference_age_days: alerta acima de 45 "
                    "dias."), 4, 4)
    b.add(stat("Fonte verificada há", f"""
        SELECT EXTRACT(EPOCH FROM now() - MAX(finished_at)) FROM audit.pipeline_step_runs
        WHERE {RTC_FETCH} AND status IN ('success', 'skipped')""", unit="dtdurations", decimals=0,
               thresholds=[{"color": GOOD, "value": None}, {"color": WARN, "value": 30 * HOUR_S},
                           {"color": CRITICAL, "value": 54 * HOUR_S}],
               desc="Último fetch_source que terminou: success (versão nova) ou skipped (mesmo sha). Check "
                    "rtc_source_watch_freshness: alerta com 30 h (uma execução diária perdida)."), 4, 4)
    b.add(stat("Carregada no DW em", "SELECT EXTRACT(EPOCH FROM loaded_at) * 1000 FROM obs.v_rtc_carga WHERE in_use",
               unit="dateTimeAsLocal", color_mode="none",
               desc="Quando rtc02 trocou o conteúdo de ref_rtc por esta versão (uma transação)."), 4, 4)
    b.add(stat("Última mudança nos dados (fonte)", f"""
        SELECT {day_text('MAX(applied_on)')} FROM ctrl.rtc_carga_migracao WHERE carga_id = ({RTC_IN_USE})""",
               text_value=True, color_mode="none",
               desc="Data mais recente em VERSAO_BASE_DADO da versão em uso: quando a Receita diz ter alterado as "
                    "próprias tabelas. As datas não seguem a ordem das versões (V0066 é posterior à V0067); "
                    "V0008-V0012 gravam a hora do replay e ficam sem data."), 4, 4)
    b.add(stat("Versões carregadas", "SELECT COUNT(*) FROM ctrl.rtc_carga", color_mode="none",
               desc="Uma linha por versão em ctrl.rtc_carga (recarregar uma versão substitui a linha dela)."), 4, 4)

    # ------------------------------------------------------------- 2 versions and collections
    b.row("2 · Versões e coletas — o que chegou e quando (ctrl.rtc_carga · fetch_source) [dados]")
    b.add(table("Histórico de versões", """
        SELECT CASE WHEN v.in_use THEN 'em uso' ELSE '' END AS uso, v.release AS versao, v.database_version AS base,
               LEFT(v.sha, 12) AS sha, v.contract_version AS contrato, v.source_committed_at AS publicada,
               to_char(v.release_date, 'DD/MM/YYYY') AS data_changelog, v.loaded_at AS carregada, to_char(v.latest_row_update, 'DD/MM/YYYY') AS linha_atualizada_ate,
               v.total_rows AS linhas, v.cclasstrib_rows AS cclasstrib,
               v.cclasstrib_rows - p.cclasstrib_rows AS delta_cclasstrib, v.tables_recreated AS tabelas_recriadas
        FROM obs.v_rtc_carga v LEFT JOIN obs.v_rtc_carga p ON p.carga_id = v.previous_carga_id
        ORDER BY v.loaded_at DESC, v.carga_id DESC LIMIT 50""", status_cols=(),
                desc="publicada = commit do espelho (a data de frescor); data_changelog = a data que o CHANGELOG da "
                     "Receita dá à release (o commit da 1.6.1 não tem entrada para ela); linha_atualizada_ate = maior "
                     "CLTR_DATA_ATUALIZACAO; delta = contra a carga anterior; tabelas_recriadas = schema drift."),
          24, 7)
    b.add(table("Coletas da fonte (fetch_source): quando o pipeline perguntou e o que veio", f"""
        SELECT started_at AS coletado_em,
               CASE status WHEN 'success' THEN 'versão nova' WHEN 'skipped' THEN 'sem mudança'
                           WHEN 'failed' THEN 'falhou' ELSE status END AS resultado,
               metrics ->> 'source_sha' AS sha, metrics ->> 'release' AS versao,
               CASE WHEN metrics ? 'backfill' THEN 'backfill' ELSE '' END AS tipo,
               ROUND(duration_s::numeric, 1) AS duracao_s, dag_id, LEFT(error_message, 80) AS erro
        FROM audit.pipeline_step_runs WHERE {RTC_FETCH} AND $__timeFilter(started_at)
        ORDER BY started_at DESC LIMIT 60""", status_cols=(),
                overrides=[{"matcher": {"id": "byName", "options": "resultado"},
                            "properties": [{"id": "custom.cellOptions", "value": {"type": "color-text"}},
                                           {"id": "mappings", "value": [{"type": "value", "options": {
                                               "versão nova": {"text": "✔ versão nova", "color": "blue"},
                                               "sem mudança": {"text": "⏭ sem mudança", "color": NEUTRAL},
                                               "falhou": {"text": "✖ falhou", "color": CRITICAL}}}]}]}],
                desc="Cada linha é um git ls-remote na fonte. backfill = uma release antiga construída de propósito "
                     "(param source_sha da DAG)."), 12, 9)
    b.add(table("Mudanças da Receita trazidas pela versão em uso", f"""
        SELECT m.version AS versao_base, {day_text('m.applied_on')} AS data, m.description AS descricao
        FROM ctrl.rtc_carga_migracao m
        WHERE m.carga_id = ({RTC_IN_USE})
          AND NOT EXISTS (SELECT 1 FROM ctrl.rtc_carga_migracao p JOIN obs.v_rtc_carga v ON v.in_use
                          WHERE p.carga_id = v.previous_carga_id AND p.version = m.version)
        ORDER BY m.version DESC""", status_cols=(),
                overrides=[{"matcher": {"id": "byName", "options": "descricao"},
                            "properties": [{"id": "custom.minWidth", "value": 420}]}],
                desc="Migrações de VERSAO_BASE_DADO que a versão em uso tem e a carga anterior não tinha. Sem carga "
                     "anterior, aparecem todas."), 12, 9)
    b.add(timeseries("Coletas por dia", [sql_target(f"""
        SELECT $__timeGroupAlias(started_at, '1d'),
               CASE status WHEN 'success' THEN 'versão nova' WHEN 'skipped' THEN 'sem mudança'
                           WHEN 'failed' THEN 'falhou' ELSE status END AS metric, COUNT(*) AS value
        FROM audit.pipeline_step_runs WHERE {RTC_FETCH} AND $__timeFilter(started_at)
        GROUP BY 1, 2 ORDER BY 1""", fmt="time_series")], draw="bars", stack=True,
        color_overrides={"versão nova": "blue", "sem mudança": "#8e8e8e", "falhou": CRITICAL},
        desc="Uma barra por dia com coleta. Um dia sem barra = a DAG não rodou (rtc_source_watch_freshness)."), 24, 5)

    # ------------------------------------------------------------- 3 size
    # every RTC relation, whoever created it: DDL (ctrl, ai), rtc02 (ref_rtc), dbt (stg/silver/gold, dq_nfe)
    rtc_catalog = """
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid"""
    rtc_relations = """
        c.relkind IN ('r', 'p', 'v', 'm')
        AND (n.nspname = 'ref_rtc'
             OR (n.nspname IN ('ctrl', 'stg', 'silver', 'gold', 'ai', 'dq_nfe') AND c.relname LIKE '%rtc%')
             OR (n.nspname = 'gold' AND c.relname = 'dm_nfe_tributacao'))"""
    rtc_objects = f"{rtc_catalog} WHERE {rtc_relations}"
    b.row("3 · Tamanho — tabelas do projeto por camada (catálogo do Postgres + carga) [dados]")
    b.add(stat("Objetos RTC no banco", f"SELECT COUNT(*) {rtc_objects}", color_mode="none",
               desc="Tabelas e views de ref_rtc, controle (ctrl.rtc_*), staging, silver, gold, ponte/IA e quarentena."),
          6, 4)
    b.add(stat("Espaço em disco", f"""
        SELECT SUM(pg_total_relation_size(c.oid)) {rtc_objects} AND c.relkind IN ('r', 'p', 'm')""",
               unit="bytes", color_mode="none", desc="pg_total_relation_size: dados + índices + TOAST."), 6, 4)
    b.add(stat("Linhas da referência (versão em uso)", "SELECT total_rows FROM obs.v_rtc_carga WHERE in_use",
               unit="short", color_mode="none",
               desc="Soma das linhas das 17 tabelas oficiais carregadas (contagem exata da carga, ctrl.rtc_carga)."),
          6, 4)
    b.add(stat("cClassTrib na versão em uso", "SELECT cclasstrib_rows FROM obs.v_rtc_carga WHERE in_use",
               unit="short", color_mode="none",
               desc="Linhas de CLASSIFICACAO_TRIBUTARIA (código × grupo de tributo × início de vigência)."), 6, 4)
    b.add(table("Tabelas e views RTC por camada", f"""
        SELECT CASE n.nspname WHEN 'ctrl' THEN '0 · controle' WHEN 'ref_rtc' THEN '1 · ref_rtc (cópia crua)'
                              WHEN 'stg' THEN '2 · staging' WHEN 'silver' THEN '3 · silver' WHEN 'gold' THEN '4 · gold'
                              WHEN 'ai' THEN '5 · ponte / IA' WHEN 'dq_nfe' THEN '6 · quarentena (testes)'
                              ELSE n.nspname END AS camada,
               n.nspname || '.' || c.relname AS objeto,
               CASE c.relkind WHEN 'v' THEN 'view' WHEN 'm' THEN 'mat. view' ELSE 'tabela' END AS tipo,
               CASE WHEN c.relkind <> 'v' THEN s.n_live_tup END AS linhas_estatistica,
               t.row_count AS linhas_na_carga,
               CASE WHEN c.relkind <> 'v' THEN pg_total_relation_size(c.oid) END AS tamanho,
               GREATEST(s.last_analyze, s.last_autoanalyze) AS ultima_analise
        {rtc_catalog}
        LEFT JOIN obs.v_rtc_carga_tabela t ON t.in_use AND n.nspname = 'ref_rtc' AND lower(t.table_name) = c.relname
        WHERE {rtc_relations}
        ORDER BY camada, tamanho DESC NULLS LAST, objeto""", status_cols=(),
                overrides=[{"matcher": {"id": "byName", "options": "tamanho"},
                            "properties": [{"id": "unit", "value": "bytes"}]},
                           {"matcher": {"id": "byName", "options": "objeto"},
                            "properties": [{"id": "custom.minWidth", "value": 300}]}],
                desc="linhas_estatistica = n_live_tup (coletor de estatísticas, aproximado); linhas_na_carga = "
                     "contagem exata da versão em uso (ref_rtc), reconciliada com a silver pelo check "
                     "rtc_serving_parity. Views não ocupam espaço."), 24, 10)
    b.add(table("Linhas por tabela: versão em uso × anterior", """
        SELECT table_name AS tabela, previous_row_count AS anterior, row_count AS atual,
               row_count - previous_row_count AS delta,
               ROUND(100.0 * (row_count - previous_row_count) / NULLIF(previous_row_count, 0), 1) AS delta_pct
        FROM obs.v_rtc_carga_tabela WHERE in_use
        ORDER BY ABS(row_count - COALESCE(previous_row_count, row_count)) DESC, table_name""", status_cols=(),
                overrides=[{"matcher": {"id": "byName", "options": "delta_pct"},
                            "properties": [{"id": "custom.cellOptions", "value": {"type": "color-text"}},
                                           {"id": "thresholds", "value": {"mode": "absolute", "steps": [
                                               {"color": CRITICAL, "value": None}, {"color": WARN, "value": -10},
                                               {"color": NEUTRAL, "value": -0.0001}]}}]}],
                desc="O que a release mudou, tabela a tabela. Uma queda forte (vermelho abaixo de -10%) numa tabela "
                     "que a aderência usa merece leitura antes de qualquer outra coisa."), 12, 8)
    b.add(table("Modelos dbt RTC (última execução)", """
        SELECT DISTINCT ON (name) name AS modelo, materialization AS materializacao, rows_affected AS linhas,
               ROUND(execution_time::numeric, 2) AS duracao_s, status, created_at AS executado_em
        FROM elementary.dbt_run_results
        WHERE resource_type = 'model' AND (name LIKE '%rtc%' OR name = 'dm_nfe_tributacao')
        ORDER BY name, created_at DESC""",
                desc="Do dbt (Elementary): linhas escritas e duração de staging, silver e gold do RTC. Views: sem "
                     "linhas."), 12, 8)
    p = timeseries("Linhas por tabela ao longo das versões (eixo log)", [sql_target("""
        SELECT published_at AS time, table_name AS metric, row_count AS value
        FROM obs.v_rtc_carga_tabela WHERE $__timeFilter(published_at) ORDER BY 1""", fmt="time_series")],
        unit="short", legend="table",
        desc="Um ponto por versão carregada, na data em que a fonte a publicou. Escala log: TRIBUTO (4) e "
             "NCM_APLICAVEL (1.372) no mesmo eixo.")
    p["fieldConfig"]["defaults"]["custom"].update(showPoints="always", fillOpacity=0, axisSoftMin=None,
                                                  scaleDistribution={"type": "log", "log": 10})
    b.add(p, 24, 8)

    # ------------------------------------------------------------- 4 validity
    vig = f"FROM obs.v_rtc_vigencia WHERE {RTC_CCLASSTRIB}"
    b.row("4 · Vigência — as datas do próprio dado (versão em uso, avaliada hoje) [qualidade]")
    b.add(stat("cClassTrib vigentes hoje", f"SELECT in_force {vig}", unit="short", color_mode="none",
               desc="início ≤ hoje e (fim vazio ou fim ≥ hoje)."), 4, 4)
    b.add(stat("Entram em vigor depois", f"SELECT future {vig}", unit="short", color_mode="none",
               desc="Início no futuro: passam a valer sem nova carga (a contagem muda sozinha no dia)."), 4, 4)
    b.add(stat("Próxima entrada em vigor", f"SELECT {day_text('next_start')} {vig}", text_value=True,
               color_mode="none", mappings=NULL_NEUTRAL, desc="Menor início de vigência depois de hoje."), 4, 4)
    b.add(stat("Encerradas", f"SELECT ended {vig}", unit="short", color_mode="none",
               desc="Fim de vigência antes de hoje."), 4, 4)
    b.add(stat("Vigência de um dia ou menos", f"SELECT one_day_or_less {vig}", decimals=0,
               thresholds=[{"color": GOOD, "value": None}, {"color": WARN, "value": 4}],
               desc="fim ≤ início: retiradas antes de valer. Linha de base 3 (220001-220003, 1.6.1 e 1.7.2); "
                    "a 4ª alerta (check rtc_cclasstrib_one_day_validity). A aderência é inclusiva: um item emitido "
                    "nesse dia ainda conta como vigente."), 4, 4)
    b.add(stat("Linha atualizada até", f"SELECT {day_text('latest_row_update')} FROM obs.v_rtc_carga WHERE in_use",
               text_value=True, color_mode="none", mappings=NULL_NEUTRAL,
               desc="Maior CLTR_DATA_ATUALIZACAO: o carimbo da própria Receita em cada cClassTrib."), 4, 4)
    b.add(table("Vigência por tabela (todas as tabelas com início de vigência)", """
        SELECT table_name AS tabela, row_count AS linhas, in_force AS vigentes, future AS futuras, ended AS encerradas,
               one_day_or_less AS um_dia_ou_menos, to_char(first_start, 'DD/MM/YYYY') AS primeiro_inicio,
               to_char(last_start, 'DD/MM/YYYY') AS ultimo_inicio, to_char(next_start, 'DD/MM/YYYY') AS proximo_inicio
        FROM obs.v_rtc_vigencia ORDER BY table_name""", status_cols=(),
                desc="vigentes + futuras + encerradas = linhas. Vazio = versão em uso carregada antes do perfil "
                     "(check rtc_reference_profile_recorded: rode a DAG com force)."), 14, 8)
    b.add(table("Faixas de vigência (início → fim)", f"""
        SELECT table_name AS tabela, to_char(valid_from, 'DD/MM/YYYY') AS inicio,
               COALESCE(to_char(valid_to, 'DD/MM/YYYY'), 'aberta') AS fim,
               row_count AS linhas
        FROM ctrl.rtc_carga_vigencia WHERE carga_id = ({RTC_IN_USE})
        ORDER BY table_name, valid_from, valid_to NULLS FIRST""", status_cols=(),
                desc="As datas como a Receita publicou, agrupadas: cada linha é um par (início, fim) e quantas linhas "
                     "da tabela o têm."), 10, 8)

    # ------------------------------------------------------------- 5 quality and execution
    latest_tests = f"""
        FROM (SELECT DISTINCT ON (test_unique_id, column_name, test_sub_type) *
              FROM elementary.elementary_test_results WHERE {RTC_TESTS}
              ORDER BY test_unique_id, column_name, test_sub_type, detected_at DESC) t"""
    b.row("5 · Testes, checks e execução — o dado está certo? a carga está saudável? [qualidade · observabilidade]")
    b.add(stat("Checks com falha/erro", f"""
        SELECT COUNT(*) FROM obs.v_check_last_result WHERE {RTC_CHECKS} AND status IN ('fail', 'error')""",
               thresholds=ZERO_GOOD), 4, 4)
    b.add(stat("Checks em alerta", f"""
        SELECT COUNT(*) FROM obs.v_check_last_result WHERE {RTC_CHECKS} AND status = 'warn'""",
               thresholds=ZERO_GOOD_WARN), 4, 4)
    b.add(stat("Testes dbt RTC com falha", f"SELECT COUNT(*) {latest_tests} WHERE status IN ('fail', 'error')",
               thresholds=ZERO_GOOD), 4, 4)
    b.add(stat("Testes dbt RTC com alerta", f"SELECT COUNT(*) {latest_tests} WHERE status = 'warn'",
               thresholds=ZERO_GOOD_WARN,
               desc="Regras de negócio da aderência (warn): itens de NF-e fora da tabela oficial. Sinal, não erro."),
          4, 4)
    b.add(stat("Registros sinalizados", f"SELECT COALESCE(SUM(failures), 0) {latest_tests} WHERE status <> 'pass'",
               unit="short", thresholds=ZERO_GOOD_WARN, desc="Linhas na quarentena (dq_nfe) dos testes não aprovados."),
          4, 4)
    b.add(stat("Steps RTC com falha", f"""
        SELECT COUNT(*) FROM audit.pipeline_step_runs
        WHERE {RTC_STEPS} AND status = 'failed' AND $__timeFilter(started_at)""",
               thresholds=ZERO_GOOD, desc="No período selecionado."), 4, 4)
    b.add(table("Health checks RTC — último resultado", f"""
        SELECT check_name AS check, check_type AS tipo, status, severity AS severidade,
               ROUND(observed_value::numeric, 2) AS observado, expected AS esperado, LEFT(message, 90) AS mensagem,
               checked_at
        FROM obs.v_check_last_result WHERE {RTC_CHECKS}
        ORDER BY CASE status WHEN 'fail' THEN 0 WHEN 'error' THEN 1 WHEN 'warn' THEN 2 WHEN 'pass' THEN 3 ELSE 4 END,
                 check_name""",
                overrides=[{"matcher": {"id": "byName", "options": "check"},
                            "properties": [{"id": "custom.minWidth", "value": 250}]}],
                desc="pipelines/observability/checks.yml (rtc, rtc_explain). skipped = requer o perfil AI."), 12, 9)
    b.add(table("Testes dbt RTC — último resultado não aprovado", f"""
        SELECT COALESCE(test_short_name, test_type) AS teste, table_name AS modelo, column_name AS coluna, status,
               failures AS registros, detected_at
        {latest_tests} WHERE status <> 'pass' ORDER BY failures DESC NULLS LAST""",
                desc="Detalhe das linhas: schema dq_nfe (store_failures)."), 12, 9)
    b.add(table("Steps do pipeline (última execução)", f"""
        SELECT pipeline, step, health AS status, started_at, ROUND(elapsed_s::numeric, 1) AS duracao_s, rows_out AS linhas,
               dag_id, LEFT(error_message, 100) AS erro
        FROM obs.v_step_last_run WHERE {RTC_STEPS}
        ORDER BY array_position(ARRAY['fetch_source', 'load_reference', 'link_lc214', 'health_checks_rtc',
                                      'explain_cclasstrib', 'health_checks_rtc_explain'], step), started_at DESC""",
                desc="skipped (exit 99) = nada novo para aquele step; não é falha. explain_cclasstrib é a dag_rtc_explain "
                     "(perfil AI)."), 12, 8)
    p = timeseries("Duração por step (eixo log)", [sql_target(f"""
        SELECT started_at AS time, step AS metric, duration_s AS value
        FROM audit.pipeline_step_runs
        WHERE {RTC_STEPS} AND status IN ('success', 'skipped') AND $__timeFilter(started_at)
        ORDER BY 1""", fmt="time_series")], unit="s", draw="points",
        desc="Cada ponto é uma execução. Escala log: a carga leva segundos, a explicação com o LLM local até 80 min.")
    p["fieldConfig"]["defaults"]["custom"].update(axisSoftMin=None, scaleDistribution={"type": "log", "log": 10})
    b.add(p, 12, 8)
    b.add(table("Execuções da dag_rtc_ref", """
        SELECT run_id, run_type AS tipo, state AS status, start_date AS inicio,
               ROUND(EXTRACT(EPOCH FROM end_date - start_date)::numeric) AS duracao_s
        FROM dag_run WHERE dag_id = 'dag_rtc_ref' AND $__timeFilter(start_date)
        ORDER BY start_date DESC LIMIT 20""", ds=AF,
                desc="Do banco de metadados do Airflow. Uma execução de backfill traz o param source_sha."), 24, 6)

    # ------------------------------------------------------------- 6 bridge to the LC 214 (ADR 0021)
    # reads only ai.rtc_lc214_fundamento (DDL table, exists empty on a fresh clone); the per-cClassTrib view with the
    # law text is gold.br_cclasstrib_lc214. Empty until the law is served (AI profile) and dag_rtc_ref links it.
    b.row("6 · Ponte — cada referência legal oficial resolvida em dispositivo da LC 214 (ai.rtc_lc214_fundamento) "
          "[dados · qualidade]")
    b.add(stat("Citações resolvidas", """
        SELECT 100.0 * COUNT(*) FILTER (WHERE outcome IN ('resolved', 'resolved_by_text'))
               / NULLIF(COUNT(*) FILTER (WHERE outcome IN ('resolved', 'resolved_by_text', 'ambiguous', 'not_found')), 0)
        FROM ai.rtc_lc214_fundamento""", unit="percent", decimals=1, thresholds=GREEN_RED_RATE,
               desc="Citações da LC 214 nas referências oficiais que resolvem para UM dispositivo (outra lei e "
                    "'Regra Geral' fora da conta)."), 6, 4)
    b.add(stat("Citam dispositivo revogado/vetado", """
        SELECT COUNT(*) FROM ai.rtc_lc214_fundamento WHERE outcome IN ('resolved', 'resolved_by_text') AND status_lei <> 'vigente'""",
               thresholds=[{"color": GOOD, "value": None}, {"color": WARN, "value": 1}],
               desc="cClassTrib oficial fundamentada num dispositivo que a lei servida já revogou ou vetou."), 6, 4)
    b.add(stat("Transcrição diverge da lei", """
        SELECT COUNT(*) FROM ai.rtc_lc214_fundamento WHERE texto_check = 'diverges'""",
               thresholds=[{"color": GOOD, "value": None}, {"color": WARN, "value": 1}],
               desc="O texto do dispositivo citado não está na transcrição da Receita (< 90% das palavras)."), 6, 4)
    b.add(stat("Versões da ponte", """
        SELECT COALESCE(MAX(LEFT(rtc_sha, 7) || ' × ' || LEFT(law_sha256, 12)), 'sem ponte')
        FROM ai.rtc_lc214_fundamento""", color_mode="none",
               desc="Tabela oficial (sha) × lei servida (sha256) de que a ponte foi construída."), 6, 4)
    b.add(table("Referências a revisar (ambíguas na fonte, não resolvidas, revogadas ou com texto divergente)", """
        SELECT f.referencia, f.citacao, f.outcome, f.status_lei, f.texto_check,
               ROUND(100 * f.cobertura_texto, 1) AS cobertura_pct, f.dispositivo_id
        FROM ai.rtc_lc214_fundamento f
        WHERE f.outcome IN ('ambiguous', 'resolved_by_text', 'not_found') OR f.status_lei <> 'vigente'
           OR f.texto_check = 'diverges'
        ORDER BY f.outcome, f.referencia LIMIT 50""", status_cols=()), 24, 8)

    # ------------------------------------------------------------- 7 adherence (the use of the table)
    b.row("7 · Aderência — as NF-e seguem a classificação oficial? (gold.ag_nfe_aderencia_rtc_mensal) [analytics]")
    b.add(stat("Itens aderentes", f"""
        SELECT 100.0 * SUM(itens) FILTER (WHERE status_aderencia = 'aderente') / NULLIF(SUM(itens), 0)
        FROM {RTC_ADERENCIA}""", unit="percent", decimals=1, color_mode="none",
               desc="Itens de NF-e cuja cClassTrib existe, está vigente na emissão, combina com o CST, aceita o NCM "
                    "e declara a redução oficial (ADR 0019). Resultado de negócio, não saúde da carga: a massa "
                    "sintética planta erros de propósito, então 100% não é a meta aqui. Todo o período carregado."),
          6, 8)
    b.add(timeseries("Itens não aderentes por motivo e mês de emissão", [sql_target(f"""
        SELECT mes_emissao::timestamp AS time, {ADERENCIA_MOTIVO} AS metric, SUM(itens) AS value
        FROM {RTC_ADERENCIA} WHERE status_aderencia <> 'aderente'
        GROUP BY 1, 2 ORDER BY 1""", fmt="time_series")], unit="short", draw="bars", stack=True,
        color_overrides=ADERENCIA_CORES,
        desc="O primeiro motivo que falha, na ordem das regras: sem cClassTrib → inexistente → fora de vigência "
             "→ CST incompatível → NCM inelegível → redução divergente. Mês da emissão da nota; amplie o período "
             "do board para ver meses mais antigos."), 18, 8)
    b.add(table("cClassTrib com mais itens não aderentes", f"""
        WITH t AS (
            SELECT cclasstrib, status_aderencia, MAX(cclasstrib_descricao) AS descricao,
                   SUM(itens) AS itens, SUM(valor_ibscbs) AS valor_ibscbs
            FROM {RTC_ADERENCIA} GROUP BY 1, 2),
        p AS (SELECT *, 100.0 * itens / SUM(itens) OVER (PARTITION BY cclasstrib) AS pct FROM t)
        SELECT COALESCE(cclasstrib, '(vazia)') AS cclasstrib, LEFT(descricao, 70) AS descricao,
               {ADERENCIA_MOTIVO} AS motivo, itens, ROUND(pct, 1) AS pct_dos_itens_da_cclasstrib,
               ROUND(valor_ibscbs, 2) AS ibs_cbs_destacado
        FROM p WHERE status_aderencia <> 'aderente'
        ORDER BY itens DESC, cclasstrib LIMIT 15""", sort="itens",
                overrides=[{"matcher": {"id": "byName", "options": "pct_dos_itens_da_cclasstrib"},
                            "properties": [{"id": "unit", "value": "percent"}, {"id": "decimals", "value": 1}]},
                           {"matcher": {"id": "byName", "options": "ibs_cbs_destacado"},
                            "properties": [{"id": "unit", "value": "currencyBRL"}, {"id": "decimals", "value": 2}]}],
                desc="Onde corrigir primeiro: cClassTrib × motivo, com a fatia dos itens daquela cClassTrib que "
                     "falham e o IBS/CBS destacado nesses itens (o valor que a classificação errada coloca em "
                     "dúvida). Sem CNPJ: o detalhe por emitente fica na fato ft_nfe_item_aderencia_rtc."), 24, 8)
    return b


if __name__ == "__main__":
    for board in (pipeline_health(), airflow_platform(), logs_explorer(), nfe_fiscal(), anp_produto(), rag_lc214(),
                  rtc_referencia()):
        print("wrote", board.write())
