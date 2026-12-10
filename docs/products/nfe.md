# 🧾 NF-e — tax reform DW (IBS/CBS/IS)

`dag_nfe`, FileSensor every 10 min · board *NF-e (IBS/CBS)* · [back to the README](../../README.md) ·
design notes in Portuguese: [docs/nfe/README.md](../nfe/README.md)

**What it shows:** the 2026 tax reform as data, built in SQL + dbt: batch control, SCD2, fiscal quality rules and a
quarantine. Each item is then checked against the official classification tables by the [RTC](rtc.md) product.

| Lane | |
|---|---|
| **Data** | simulated issuer (`gen_nfe.py`) → inbox → batch (`ctrl.nfe_lote`) → bronze via SQL (`pg_read_file`, insert-only) → dbt: `XMLTABLE` silver → participant SCD2 → gold star schema (`ft_nfe_item`, `ft_nfe_documento`, `ag_nfe_ibscbs_mensal`) |
| **Observability** | each batch moves `CARREGADO → PROCESSADO` and is a step run in `audit.pipeline_step_runs` (the ingestion goes through the observability runner: files, loaded, rejected, resends); rejected files are rows in `ctrl.nfe_arquivo_rejeitado`; health checks after each batch (batch stuck in `CARREGADO`, batch in `ERRO`, % rejected files, bronze × silver keys); Elementary volume monitor; board *NF-e (IBS/CBS)* |
| **Quality** | contracts on silver; custom tests (access-key and CNPJ check digits, cClassTrib × CST, header × item reconciliation of IBS/CBS bases and totals, the 2026 IBS/CBS base rule: vProd − ICMS − PIS − COFINS); business anomalies as `warn` + `store_failures` quarantine in `dq_nfe`; all scoped to the batch in flight |

## Design points

* **SQL + dbt only:** ingestion is a PL/pgSQL function and parsing is `XMLTABLE` in dbt. Python only orchestrates and
  simulates the source system. The XML is validated against the official XSDs (IBS/CBS/IS groups, alphanumeric CNPJ).
* **Batch-level control instead of a per-row flag:** corrected batches are re-queued and merged idempotently
  ([ADR 0006](../adr/0006-nfe-incremental-lotes.md)).
* **SCD2 that survives late-arriving notes:** the participant version key comes from the note's own attributes, with
  no date-range join.
* **The tax classification dimension is official:** `gold.dm_nfe_tributacao` is built from the Receita's table loaded
  by the RTC product, not from a hand-made seed.

## Where the data comes from

There is no public NF-e dataset, so [`scripts/nfe/gen_nfe.py`](../../scripts/nfe/gen_nfe.py) plays the *source
system*: XSD-valid notes with a stable register of fictitious companies, dated register changes for the SCD2 and
plausible anomalies on demand. Only public codes (IBGE, NCM, CFOP, CST) are real. The injected defects are the answer
key the quality rules are measured against.

## Run it

| Make target | Simulates |
|---|---|
| `make nfe-quickstart` | from zero: Elementary tables, 2,000 notes Jan–Sep/2026 with anomalies, then triggers the DAG |
| `make nfe-demo` | one arrival of 500 notes |
| `make nfe-stream` | continuous arrival: 12 batches of 200, one every 5 min |
| `make nfe-backfill` | history: 5,000 notes Jan–Sep/2026 |

The generator needs only the Python standard library, so it also runs on the host:
`python scripts/nfe/gen_nfe.py 100 --sujo --agora` (100 notes with anomalies, triggers `dag_nfe`; `--help` for the rest).
