# ⛽ ANP — fuel prices

`dag_dbt_anp`, Mondays 06:00 · board *ANP (combustíveis)* · [back to the README](../../README.md)

**What it shows:** data engineering on a messy public source: late-arriving files, schema drift, an incremental
star schema.

| Lane | |
|---|---|
| **Data** | scrape (weekly + monthly files) → landing (Postgres) → dbt: stg → silver → gold star schema (`ft_anp_combustiveis`, `dm_postos`, `dm_produtos`) → two serving marts |
| **Observability** | every load in `audit.pipeline_step_runs` (files, rows, duration), Loki events (`file_loaded`, `schema_drift_*`), a 3 h run deadline, board *ANP (combustíveis)* with the batch profile of each load |
| **Quality** | dbt tests + Elementary (volume, freshness, column anomalies); 8 health checks: freshness of source and gold, load volume, UF coverage, invalid prices, stg → silver → gold reconciliation, orphan facts; the marts are reconciled with the fact by tests |

## Design points

* **Late-arriving data:** the monthly closed file arrives weeks later with old survey dates. The incremental fact
  uses the *ingestion* watermark, not the business date, so those rows are not silently dropped.
* **Schema drift:** files are validated against the expected contract. A file with missing columns is rejected (and
  alerted), and extra columns are dropped with a warning.
* **History preserved:** the weekly file keeps the same name every week, so each load is keyed by survey reference
  instead of being overwritten.
* **Serving layer** ([ADR 0016](../adr/0016-anp-streamlit-analytics-layer.md)): `ag_anp_preco_posto_atual` (latest
  price per station × product) and `ag_anp_preco_municipio_diario` (day × city × product, exact roll-ups). Both are
  granted to a read-only role, `anp_app_ro`, which is denied the fact (checked in CI).

## Run it

```bash
make demo             # unpauses the ANP, setup and health DAGs and runs dag_dbt_anp once (real data, gov.br/anp)
make demo-offline     # no internet: synthetic ANP files (real layout) -> landing -> dbt -> checks
```

`make demo-offline` refuses to write synthetic files over a database that already holds real loads
(`scripts/anp_sample_guard.py`; `FORCE=1` overrides).

## Optional: a small app over the serving marts

A Streamlit app (UF → city → bairro → station, product cards, price line) reads only the two marts, as `anp_app_ro`.
It is a consumer of the serving layer, not a product of its own. It runs in its own venv, outside the Airflow image:

```bash
make dashboard-anp    # http://localhost:8501 (creates .venv-anp on first use)
```

Without `make`: `python -m venv .venv-anp`, `.venv-anp/bin/pip install -r apps/anp_dashboard/requirements.txt`,
then `cd apps/anp_dashboard && ../../.venv-anp/bin/streamlit run app.py --server.port 8501` (reads `ANP_APP_DB_*`
from `.env`).
