# Observability, in depth

[back to the README](../README.md)

## Four signals, one place

| Signal | How it is produced | Where it lives | Question it answers |
|---|---|---|---|
| **Logs** | every script logs a readable line with a JSON tail (`event=file_loaded`, `schema_drift_missing_columns`, `step_finished`…), with `dag_id/run_id/task_id` attached automatically; Airflow 3 wraps each task log line in its own JSON envelope | Loki (Promtail unpacks Airflow's envelope, then parses our line into `level`/`event`/`pipeline` labels) | *What happened, exactly?* |
| **Metrics** | Airflow StatsD → `statsd-exporter` (labelled by `dag_id`/`task_id`) | Prometheus | *Is the platform healthy?* scheduler heartbeat, queue, p95 task duration, import errors |
| **Step facts** | the runner wraps every script and records status, duration, rows in/out/rejected, files ok/failed | `audit.pipeline_step_runs` | *How much data moved, and is it normal?* (baseline = median of the last 10 runs) |
| **Data health** | dbt tests + Elementary anomalies at build time; `checks.yml` on a schedule | `elementary.*`, `audit.data_quality_checks` | *Is the data fresh, complete and consistent between layers?* |

## Zero-touch instrumentation

Every task runs its script through one wrapper. The script itself does not change. It can optionally report volumes:

```python
# airflow: observed_script("landing_semanal", "anp", "anp/anp_03_anp_landing_semanal.py")
from pipelines.observability import current_step

step = current_step()
step.add(rows_in=df.height, files_total=len(files))
step.add(rows_out=written)          # -> audit.pipeline_step_runs + step_finished event
```

Exit codes keep their Airflow meaning: `0` success, `99` skipped (*no new data*), anything else failed.

Each task declares the services its script needs, and the runner checks them **before** the script runs:

```python
observed_script("landing_estabelecimentos", "rfb", "rfb/rfb07_dw_landing_estabelecimentos.py", requires=("s3", "pg"))
# -> python -u -m pipelines.observability.run rfb .../rfb07_....py --requires s3,pg
```

A service that is down fails the step with exit code `75` (EX_TEMPFAIL: the retry is the right reaction) and ONE
`dependency_unavailable` event with the cause (`pg: cannot connect to postgres:5432/datalab: connection refused`),
instead of a stack trace somewhere inside the script. The latency of each check goes to the step's
`metrics.preflight_ms`. Only the base stack is a preflight (`pg`, `s3`: `pipelines/commons/dependencies.py`); the
optional LLM layer is not, because lc06 / rtc04 skip (99) on purpose when Ollama is not up.

## Data health checks (`pipelines/observability/checks.yml`)

```yaml
- name: anp_silver_to_gold_reconciliation   # did rows get lost between layers?
  type: reconciliation
  query: SELECT COUNT(*) FROM silver.anp_combustivel
  compare_query: SELECT COUNT(*) FROM gold.ft_anp_combustiveis
  tolerance_pct: 0

- name: anp_gold_data_freshness               # is the source still publishing?
  type: freshness
  query: SELECT MAX(data_coleta) FROM gold.ft_anp_combustiveis
  warn_after_hours: 240
  error_after_hours: 408
```

43 checks run at the end of every pipeline **and** every 6 hours in `dag_observability_health`, so a source that
silently stops publishing is detected even when no DAG runs. Each check carries guardrails: `timeout_s` (a slow query
ends as `error`, never hangs the DAG), `cost: heavy` (full scans run after their own pipeline, not in the 6-hourly
sweep) and `suspended: "<reason>"` (recorded as `skipped` with the reason, visible in Grafana).

## Dashboards (versioned as code: `grafana/dashboards-src/build.py`)

| Dashboard | Content |
|---|---|
| **Pipeline Health** (home) | success rate, failed steps, rows loaded, failing checks, data age · last run of every step · volume vs. baseline · check status · dbt/Elementary test results · slowest models · Airflow DAG runs and task failures · error logs |
| **Airflow Platform** | scheduler heartbeat, import errors, executor slots, task outcomes, p95 duration per DAG, schedule delay, DAG parse time |
| **Logs Explorer** | filter by DAG / level / event / free text, parsed JSON events and raw logs |
| **ANP (combustíveis)** | every load (files, rows, duration, slowest tasks) · batch profile per load · health checks incl. suspended ones · dbt tests · weekly prices by UF |
| **NF-e (IBS/CBS)** | batches (`ctrl.nfe_lote`), quarantine, dbt/Elementary tests, tax performance of the gold layer |
| **RTC (tabelas oficiais)** | freshness of the version in use (mirror commit) and of the source watch · version history and every collection · what a release changed (rows per table, the Receita's change log) · size of every RTC relation by layer · validity of the data evaluated today · rtc checks and dbt tests · steps and DAG runs · the bridge to the LC 214 (references resolved, cited provisions revoked, transcription × law) · adherence of the NF-e items |
| **RAG LC 214** | is the gate standing? lc05 retrieval and lc06 answer gates (metric × floor, minimum margin), false answers (ceiling 0), data contract per step, health checks, verdict/text drift, latency, tokens per call · the batch mode (one explanation per cClassTrib: explained, cites the bridge, percentages without source) |

Grafana reads Postgres through a **read-only role** (`grafana_ro`), and Airflow metadata lives in its own database.

## Alerting

Configure one channel in `.env` (`TELEGRAM_BOT_TOKEN`/`TELEGRAM_CHAT_ID` or `ALERT_WEBHOOK_URL`). Alerts are designed
to fire **once, on the root cause**:

* task failure → Airflow callback **after the last retry**
* partial load (some files failed) → runner
* failing / warning data checks → checks
* missed run deadline on the ANP DAG (3 h from queue; Airflow 3 `DeadlineAlert`, which replaced SLAs,
  [ADR 0017](adr/0017-airflow-3-migration.md))
* the final audit task **fails the DAG run** when any task failed (an `ALL_DONE` leaf would otherwise mark the run
  green), and it does not send an alert of its own

## Performance measured on the lab (Docker Desktop on Windows, single machine)

| What | Before | After | Fix |
|---|---|---|---|
| ANP health checks | ~7 min, 2 timeouts | 2.0 s | Postgres on a Docker volume ([ADR 0008](adr/0008-stateful-services-in-docker-volumes.md)) |
| stg → silver reconciliation (all bronze) | > 5 min (timeout) | 35 s | same |
| DAG parsing with Cosmos | `dbt ls` at parse time, 120 s timeouts (DAGs disappearing) | manifest read, no `dbt` call | `dbt parse` once at init, `LoadMode.DBT_MANIFEST` |
| `dbt deps` | every run, often timing out | once at init | packages on a Docker volume |
| RFB ZIP → bronze, `dev_mode` (25 files, 10M rows) | first file still extracting at ~3 MB/s | 8 min | stream from the ZIP instead of extracting |
| LC 214 answers on CPU (WSL) | 130 s per answer with 4 of 8 cores | 88 s with 8 | `processors` in `.wslconfig` ([ADR 0015](adr/0015-lc214-answer-generation.md)) |

After a wipe ([runbook](runbook-rebuild.md)): `dag_rfb_dw_dbt` in 9 min (5M establishments, landing = gold
reconciled), ANP 789,803 rows silver = gold.
