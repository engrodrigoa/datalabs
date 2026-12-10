# DataLabs — observable data pipelines, from DW to RAG

[![ci](https://github.com/engrodrigoa/datalabs/actions/workflows/ci.yml/badge.svg)](https://github.com/engrodrigoa/datalabs/actions/workflows/ci.yml)
![Airflow](https://img.shields.io/badge/Airflow-3.3-017CEE?logo=apacheairflow&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-1.11%20%2B%20Elementary-FF694B?logo=dbt&logoColor=white)
![Polars](https://img.shields.io/badge/Polars-1.x-CD792C?logo=polars&logoColor=white)
![Postgres](https://img.shields.io/badge/Postgres-15%20%2B%20pgvector-4169E1?logo=postgresql&logoColor=white)
![Grafana](https://img.shields.io/badge/Grafana-Loki%20·%20Prometheus-F46800?logo=grafana&logoColor=white)

A production-style data platform that runs on one machine with Docker Compose. Five data products share one
platform (Airflow 3, dbt, Postgres + pgvector, S3) and one observability layer (logs, metrics, an audit trail and
data health checks, all in Grafana).

> **The question this project answers:** *is the data right, complete and on time, and how would I know if it wasn't?*

![Pipeline health dashboard](docs/images/pipeline-health.png)

---

## The five products

| Product | What it proves | Details |
|---|---|---|
| ⛽ **ANP fuel prices** | a messy public source done right: late-arriving files, schema drift, an incremental star schema | [anp.md](docs/products/anp.md) |
| 🏢 **RFB CNPJ registry** | volume on a single node: tens of millions of rows streamed from ZIPs with Polars, resumable, from a source that cannot be listed | [rfb.md](docs/products/rfb.md) |
| 🧾 **NF-e tax reform DW** | the 2026 tax reform (IBS/CBS/IS) in SQL + dbt: batch control, SCD2, fiscal quality rules, quarantine; arrives as files or as a Kafka stream, one bronze rule for both | [nfe.md](docs/products/nfe.md) |
| 📋 **RTC official tables** | a regulation as a versioned source: the Receita's cClassTrib/NCM tables loaded by commit, and every NF-e item checked against them | [rtc.md](docs/products/rtc.md) |
| ⚖️ **RAG over the LC 214** | AI data engineering: the tax reform law as a governed source, a deterministic citation router, gated answers served online and in batch | [lc214-rag.md](docs/products/lc214-rag.md) |

Every product is planned in the same three lanes, and each product page is written that way:

| Lane | Question |
|---|---|
| **Data** | where does the data come from, and what does each layer add? |
| **Observability** | did the load run, how much moved, and is that normal? |
| **Quality** | is the data right: complete, consistent between layers, inside the business rules? |

### How the tax products connect

```
NF-e item ── cClassTrib ──▶ RTC Analytics
                            is the code valid, in force,
                            right for this NCM and CST?
                                  │
RTC Pipeline                      │ adherent item
official table ── legal ref ──▶ bridge (router, no LLM)
"Art. 146, § 1º, I"              │
                                  ▼
                            LC 214: the provision that
                            grounds the item's taxation
```

**Measured** on 7,000 synthetic notes whose injected defects are the answer key: 64/64 benefits on an ineligible
NCM, 63/63 incoherent codes and 27/27 divergent reductions found, **0 false positives**; 236 of 236 citations of a
provision in the official table linked to the law.

![RTC adherence of the NF-e items](docs/images/rtc-adherence.png)

*RTC board, row 7: 99.7% of the items adherent. The motives per month follow the defects the generator injected in each batch: they are the answer key, not real errors.*

### AI: one capability, two ways of serving it

The law becomes text an auditor can verify: every statement cites a provision the model was shown, or the system
says "não consta". The model is small, local and frozen (`qwen2.5:3b` on CPU); only the way the context reaches it
changes:

| Mode | Context comes from | Measured |
|---|---|---|
| **Online** (question → answer) | a router, then vector search over the law | 2 of 9 answered, **0 invented** (bar: 3/9, not met) |
| **Batch** (one explanation per official cClassTrib) | data: the provisions the RTC bridge linked, no search | **94.5% explained, 0 numbers without source**, 10/10 golden approved |

Same model, same barriers, so the difference isolates one variable: **retrieval**. The retrieval gate shows it
upstream (the auditor's phrasings reach the right provision less often than the law's own wording: 0.32 × 0.48), so
the next step is a fiscal → legal glossary, not a bigger model. Gates against committed baselines, a ceiling of 0
false answers and every LLM call as a row with its tokens: [lc214-rag.md](docs/products/lc214-rag.md).

![RAG LC 214 gates](docs/images/rag-lc214-gates.png)

*RAG board, row 1: both gates standing against their baselines, 0 false answers. Rows 1–6 are the online mode, row 7 the batch mode.*

---

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    ANP[gov.br/anp<br/>weekly + monthly CSV]
    RFB[Receita Federal<br/>WebDAV ZIPs]
    NFE[NF-e XML<br/>simulated issuer → inbox or Kafka]
    RTC[Receita tax calculator<br/>Flyway scripts, by sha]
    LAW[LC 214/2025<br/>PDF, versioned by sha256]
  end

  subgraph Orchestration[Airflow 3.3 + Cosmos]
    RUN[observability runner<br/>pipelines.observability.run]
  end

  subgraph Storage
    MINIO[(S3 · Silo<br/>bronze/silver parquet · LC 214 lake)]
    PG[(Postgres 15<br/>landing · stg · silver · gold · ctrl)]
    VEC[(pgvector<br/>ai.lc214_chunk)]
  end

  subgraph Transform[dbt + Elementary]
    DBT[models + tests<br/>anomaly detection]
  end

  ANP --> RUN --> PG
  RFB --> RUN --> MINIO --> PG
  NFE -- FileSensor · batch · pg_read_file --> PG
  NFE -- Kafka · consumer · offsets after the commit --> PG
  RTC -- SQLite replay · contract --> RUN
  PG --> DBT --> PG
  LAW --> RUN --> MINIO -- provisions · chunks --> EMB[embeddings<br/>e5-small, incremental] --> VEC --> RAG[citation router<br/>+ gates + Ollama]
  PG -.->|"cClassTrib legal basis · router, no LLM"| RAG

  subgraph Observability
    LOKI[Loki] --- GRAF[Grafana]
    PROM[Prometheus] --- GRAF
    AUD[(audit.* · elementary.* · ai.llm_call)] --- GRAF
    ALERT[alerts<br/>Telegram/Slack/Discord]
  end

  RUN -. structured logs .-> LOKI
  Orchestration -. StatsD .-> PROM
  RUN -. step runs, checks .-> AUD
  DBT -. test results .-> AUD
  RUN -. failures, drift, stale data .-> ALERT
```

## Observability

| Signal | Where it lives | Question it answers |
|---|---|---|
| **Logs**: one readable line + a JSON tail per event, with `dag_id/run_id/task_id` | Loki | *what happened, exactly?* |
| **Metrics**: Airflow StatsD | Prometheus | *is the platform healthy?* |
| **Step facts**: every script runs through one wrapper that records status, duration, rows and files | `audit.pipeline_step_runs` | *how much moved, and is it normal?* (baseline = median of the last 10 runs) |
| **Data health**: dbt tests + Elementary at build time, 47 checks on a schedule | `elementary.*`, `audit.data_quality_checks` | *is the data fresh, complete and consistent between layers?* |

* **Zero-touch instrumentation:** scripts do not change to be observed; exit codes keep their meaning (`0` success,
  `99` skipped: no new data, anything else failed).
* **Nothing new is not a success:** the ANP DAG has two sources (weekly and monthly files). A source with no new file
  is *skipped*, dbt runs only if at least one of them loaded, and the health checks run every time, so a source that
  stopped publishing turns its freshness check red instead of leaving a green, empty run.
* **Checks run after every pipeline and every 6 hours**, so a source that silently stops publishing is detected even
  when no DAG runs. Each check has a timeout, a cost class and an explicit `suspended: "<reason>"` instead of being
  deleted.
* **Alerts fire once, on the root cause** (after the last retry, partial loads, failing checks, a missed run
  deadline), and a run with any failed task is red.
* **Dashboards are code** (`grafana/dashboards-src/build.py`) and read Postgres as a read-only role; CI executes every
  panel's SQL as that role.

In depth: [docs/observability.md](docs/observability.md).

## What the observability caught

Three real incidents, each shown by a signal before it was understood, and fixed so it does not come back silently.

| Incident | How it showed up | Root cause | Fix |
|---|---|---|---|
| **RFB:** the Receita changed the CNPJ share without notice (fresh-machine test) | the run failed with a misleading `WebDAV did not return valid XML` | the folder listing now answers `200` with an empty body for any path; files flip `200`/`404` under bursts | download by a fixed 37-file contract with retries and backoff; each cause is its own event (`source_auth_failed`, `source_month_not_published` = skipped, `source_incomplete`…) ([ADR 0009](docs/adr/0009-rfb-source-contract.md)) |
| **RFB:** the bronze step went silent for about an hour on its first archive | the last log line in Loki was `Processing archive: Estabelecimentos0.zip`, with nothing after it | every CSV was extracted in full to the Windows bind mount (~3 MB/s) before a single row was read | read the CSV as a stream from the ZIP, and log progress every 1M rows so a stalled step is visible: `dev_mode` (25 files, 10M rows) in 8 min |
| **RTC:** the board said the official table had changed *today*, and that it was 0.007 days old right after a rebuild | the "last change in the source" and reference-age panels | some of the Receita's scripts stamp `datetime('now')`, our replay's clock; the age read our build time | the replay drops clock stamps; freshness comes from the source's commit date, never from the load time ([ADR 0019](docs/adr/0019-rtc-official-reference-tables.md), amendment 3) |

---

## How to run

Requirements: Docker with Compose v2, 6 GB of RAM for Docker (**8 GB** with the AI profile), ~15 GB of disk,
internet. On Windows, clone inside WSL (`~/datalabs`), not under `/mnt/c`
([setup](docs/dev-setup-windows.md)).

```bash
git clone https://github.com/engrodrigoa/datalabs.git && cd datalabs
make preflight   # creates .env (random passwords), checks Docker, memory, DNS/TLS and the pinned images
make up          # Postgres, S3, Airflow 3, Grafana, Loki, Prometheus
make creds       # the logins for this machine
```

Grafana on http://localhost:3000, Airflow on http://localhost:8080 (DAGs start paused; the targets below unpause what
they need). Then run any product, in any order:

| Product | Command | Board |
|---|---|---|
| ANP | `make demo` (real data) or `make demo-offline` | *ANP (combustíveis)* |
| RFB | trigger `dag_rfb` ([commands](docs/products/rfb.md#run-it)) | *Pipeline Health* |
| NF-e | `make nfe-quickstart` (files) · `make up-streaming` + `make nfe-kafka` (Kafka) | *NF-e (IBS/CBS)* |
| RTC | `make rtc-ref` (after the NF-e) | *RTC (tabelas oficiais)* |
| RAG LC 214 | `make up-ai`, then trigger `dag_rag_lc214` ([commands](docs/products/lc214-rag.md#run-it)) | *RAG LC 214* |

`make doctor` checks the running stack for silent failures, `make health` runs every data health check now,
`make urls` lists every address, `make down` stops (keeps the data), `make help` lists every target.
No `make` (PowerShell), rebuilding from zero and troubleshooting a fresh machine: [runbook](docs/runbook-rebuild.md).

## Testing & CI

Every push and pull request runs four jobs (`.github/workflows/ci.yml`):

1. **lint + unit tests**: ruff (incl. the Airflow 3 rules) and pytest; the RAG parser, router and gates on fixtures
   (no LLM in CI); dashboards regenerated from code with no diff allowed.
2. **compose**: `docker compose config` for the default, AI and GPU variants.
3. **airflow-dags**: every DAG parsed by Airflow 3.3.2 with its official constraints: no import errors, callbacks on
   every task, asset wiring.
4. **data integration**: real Postgres + pgvector, synthetic ANP files through the runner, `dbt build` with
   Elementary, health checks, audit assertions, and every Grafana query executed as `grafana_ro`.

A weekly job checks that every pinned image still exists ([ADR 0004](docs/adr/0004-object-storage.md): MinIO's image
was deleted from Docker Hub).

## Engineering decisions

23 ADRs in [docs/adr](docs/adr). The ones that shape the platform:
[observability](docs/adr/0001-observability-architecture.md) ·
[Polars on a single node](docs/adr/0002-polars-single-node.md) ·
[volumes, not bind mounts](docs/adr/0008-stateful-services-in-docker-volumes.md) ·
[a source that cannot be listed](docs/adr/0009-rfb-source-contract.md) ·
[NF-e batch control](docs/adr/0006-nfe-incremental-lotes.md) ·
[official tables by commit](docs/adr/0019-rtc-official-reference-tables.md) ·
[router before retrieval](docs/adr/0012-lc214-question-router.md) ·
[gates against a baseline](docs/adr/0014-lc214-retrieval-evaluation-gate.md) ·
[Airflow 3](docs/adr/0017-airflow-3-migration.md).

## Roadmap

- [ ] RAG answers to their acceptance bar (2/9 → 3/9): a fiscal → legal glossary for the auditor's vocabulary
- [ ] Each NF-e item joined to the explanation of its classification, in dbt
- [ ] Airflow logs on a Docker volume + Grafana Alloy + Loki 3 (Promtail is EOL, [ADR 0003](docs/adr/0003-promtail-to-alloy.md))

## Author

**Rodrigo Arruda Carneiro**, Data Engineer: from traditional DW to vector databases, focused on observability and data
quality through DataOps and CI/CD.
[GitHub](https://github.com/engrodrigoa) · [LinkedIn](https://www.linkedin.com/in/rodrigoarruda89)

<sub>Data sources: ANP — Série histórica de preços de combustíveis; Receita Federal — Dados Abertos do CNPJ and the
tax calculator's reference tables; Câmara dos Deputados — LC 214/2025 (norma atualizada). Public data, used for study
purposes. NF-e data is synthetic.</sub>
