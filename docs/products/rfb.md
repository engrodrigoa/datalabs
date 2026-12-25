# 🏢 RFB — CNPJ open data

`dag_rfb` → `dag_rfb_dw_dbt`, manual · board *Pipeline Health* · [back to the README](../../README.md)

**What it shows:** volume on a single node: tens of millions of rows streamed from ZIPs with Polars, from a source
that cannot be listed.

| Lane | |
|---|---|
| **Data** | WebDAV ZIPs (a fixed contract of 37 files per month) → bronze parquet (S3) → silver parquet (typed, audited) → DW landing (`COPY`) → dbt gold (`ft_receita_federal` + dimensions) |
| **Observability** | one step per entity and file with bytes, rows and the failure cause by name (link rotated, month not published, file missing); landing emits the asset `datalabs://landing/rfb`, which triggers the dbt DAG |
| **Quality** | 8 health checks (reference freshness, shifted-column rows %, duplicated keys, landing → gold reconciliation, volume vs history per entity), the heavy ones run after the load, not every 6 h; unique indexes on every gold key and a dbt test that the address dimension joins the fact |

## Design points

* Tens of millions of rows on a single node with Polars + PyArrow batches ([ADR 0002](../adr/0002-polars-single-node.md)).
* **CSV read as a stream straight from the ZIP:** nothing is extracted to disk. With `dev_mode` (500k rows per big
  entity), the reader stops at the limit without decompressing the rest. Each Estabelecimentos file loads in ~35 s
  (extracting a 2.2 GB ZIP to the bind mount ran at ~3 MB/s before reading a single row).
* **Resumable bronze:** a file counts as done only when its parquet exists in S3, uploaded after the whole file was
  read. A re-run continues from the first missing file.
* **One flow, one contract per entity:** `rfb03`-`rfb06` declare columns, types and cleaning rules; listing, download with a
  size check, batches, schema validation and upload live once in `pipelines/commons/silver_rfb.py`.
* **The gold is the latest month:** the landing keeps every reference month it loaded, the staging views read only the
  most recent one (macro `rfb_mes_atual`). Surrogate keys are built once, in the staging; the gold only selects them.
* **Download driven by a file contract** ([ADR 0009](../adr/0009-rfb-source-contract.md)): the source stopped
  listing its folders and answers intermittently under bursts, so the step fetches the files every month must have,
  with retries and backoff, and accepts a local file only if it is a readable ZIP of the announced size.

## Run it

`dev_mode` is on by default (500k rows per big entity); the download takes ~21 min.

```bash
docker compose exec -T airflow-scheduler airflow dags unpause dag_setup_infrastructure
docker compose exec -T airflow-scheduler airflow dags unpause dag_rfb_dw_dbt    # runs on the landing asset
docker compose exec -T airflow-scheduler airflow dags unpause dag_rfb
docker compose exec -T airflow-scheduler airflow dags trigger dag_rfb --conf '{"ref_month": "2026-08"}'
```

Measured after a wipe ([runbook](../runbook-rebuild.md)): `dag_rfb_dw_dbt` in 9 min (5M establishments, landing =
gold reconciled).
