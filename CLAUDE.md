# CLAUDE.md — DataLabs

Context for AI-assisted development. Read this before changing anything. Facts about the user-facing
project live in `README.md`; the *why* behind each design lives in `docs/adr/`. This file holds the
rules that keep changes consistent with both.

## What this is

A portfolio data platform (owner: Rodrigo Arruda, Data Engineer) that runs on one machine with Docker
Compose, every step observable in Grafana. Five products: ANP fuel prices and Receita Federal CNPJ (public data →
medallion layers → dbt gold); a synthetic NF-e DW with the tax reform groups (IBS/CBS/IS); RTC, the official
cClassTrib/NCM tables of the Receita calculator (ADR 0019), split into RTC Pipeline (load, versions, and the bridge
that resolves each legal reference into LC 214 provisions, ADR 0021) and RTC Analytics (adherence of every NF-e
item); and a RAG over the LC 214/2025 on pgvector (the lab's only AI product since ADR 0020).
Guiding question: *is the data right, complete and on time, and how would I know if it wasn't?*

Host: Windows + Docker Desktop (WSL2), PowerShell without `make` is the common case. Give commands that
work there (the runbooks show the `docker compose exec -T airflow-scheduler ...` form).

## Stack (pinned on purpose — do not bump versions as a side effect)

| Layer | Version / detail |
|---|---|
| Orchestration | Airflow 3.3.2 (Python 3.12, LocalExecutor; api-server, scheduler, dag-processor, triggerer — ADR 0017) + astronomer-cosmos 1.15.1 |
| Transform | dbt-core 1.11.15, dbt-postgres 1.11.0, Elementary 0.25.1 (CLI = package version), isolated venv `/opt/airflow/dbt_venv` |
| Processing | Polars 1.x + PyArrow, single node (ADR 0002) |
| Storage | Postgres 15 + pgvector (`pg_data` volume, `shm_size: 1g`), Silo (community MinIO fork, pinned by digest, ADR 0004) |
| AI | sentence-transformers on CPU torch, `intfloat/multilingual-e5-small` (384 dims, pinned to HF commit `614241f6`), Ollama `qwen2.5:3b` (`LC214_GEN_MODEL`, profile `ai`) |
| Analytics app | Streamlit 1.66.1 (+ Altair), own venv `.venv-anp`, `apps/anp_dashboard` (ADR 0016) |
| Observability | Loki 2.9.2 + Promtail 2.9.2 (EOL, ADR 0003), statsd-exporter → Prometheus v2.53.0, Grafana 12.0.0 |
| Streaming | `apache/kafka:4.3.2` single-node KRaft (profile `streaming`) + `confluent-kafka` 2.15.1 (pinned by the Airflow constraints), ADR 0023 |

Airflow deps are resolved against the official Airflow constraints; AI deps are installed with every
existing package frozen as a constraint. Keep it that way (see `Dockerfile`).

## Repository map

- `airflow/dags/` — `dag_dbt_anp` (Mon 06:00, 3 h run deadline), `dag_rfb` (manual, params `ref_month`, `dev_mode`) → asset
  `datalabs://landing/rfb` → `dag_rfb_dw_dbt`, `dag_nfe` (every 10 min: FileSensor 60 s for files, then every CARREGADO batch, file or Kafka, ADR 0023), `dag_rag_lc214` (Mon 06:40,
  LC 214 lc01→lc04a/lc04c + golden contract → lc05 gate → lc06 generation; asset `datalabs://silver/lc214`),
  `dag_rtc_ref` (daily 06:20 OR asset `datalabs://serving/lc214` emitted by `dag_rag_lc214.load_postgres`; official
  cClassTrib/NCM tables -> `ref_rtc` -> `link_lc214` (rtc03, ADR 0021) -> NF-e adherence, ADR 0019; `publish_rtc`
  emits `datalabs://gold/rtc` -> `dag_rtc_explain`, rtc04, ADR 0022; param `source_sha` = backfill of an older
  release, which does not publish),
  `dag_observability_health` (every 6 h), `dag_setup_infrastructure`
- `pipelines/{anp,rfb,nfe,rag/lc214,rtc}/` — numbered scripts, one per task (`nfe`: orchestration only, the work is
  SQL; `rag/lc214`: legislation RAG, ADR 0010; `rtc`: Receita calculator reference tables, `flyway_replay.py`
  rebuilds its SQLite from the Flyway scripts, ADR 0019)
- `pipelines/commons/` — `env_loader` (single config source), `logger` (structured events), `dependencies`
  (pg / s3 reachability, the runner's preflight), `s3_client`, `kafka_client` (topics, client configs), `pg_copy`,
  `silver_rfb` / `dw_landing_rfb` (the bronze -> silver and silver -> DW flows; the `rfb03-11` scripts only declare contracts),
  `ai/` (embeddings, context sync, `llm_usage`: shared by the LC 214 steps)
- `pipelines/observability/` — runner, step tracker, `checks.py` + `checks.yml`, alerting, Airflow callbacks, `dag_helpers`
- `pipelines/dbt_projects/` — staging (views, `stg`) → silver (tables) → gold (star schemas); tags `anp`, `rfb`, `nfe`, `rtc`
- `apps/anp_dashboard/` — Streamlit over `gold.ag_anp_preco_posto_atual` / `ag_anp_preco_municipio_diario` as `anp_app_ro`;
  `logic.py` pure Polars (tested), `data.py` the only SQL, `app.py` layout
- `infra/postgres/init/` — bootstrap + idempotent DDL (the single source of truth for non-dbt tables)
- `grafana/dashboards-src/build.py` — dashboards as code → `grafana/dashboards/*.json` (`rag_lc214`: the RAG board;
  `rtc_referencia`: the RTC board, rows 1-6 pipeline incl. the bridge, row 7 adherence from the gold; the RAG board's row 7 is
  the batch mode, rtc04)
- `docs/case-study/lc214-rag.md` — end-to-end study guide of the LC 214 RAG (pt-BR): why each step, metric, failure mode
- `README.md` is written for a technical reviewer: short, one row per product. Detail lives in
  `docs/products/<product>.md` (three lanes each), `docs/observability.md` and the runbook; keep it that way
- `docs/adr/` (0001–0023), `docs/runbook-rebuild.md` (start without make, rebuild, troubleshooting),
  `docs/nfe/README.md`, `tests/`

## Architecture decisions (summaries — read the ADR before contradicting one)

- **0001 Observability:** four signals — logs (Loki), platform metrics (Prometheus), step facts
  (`audit.pipeline_step_runs`), data health (`elementary.*`, `audit.data_quality_checks`). Observability never
  breaks the pipeline (audit writes are best-effort). The final `end` task fails the run if any task failed.
  Alert once, on the root cause. `run_id` stays in the payload, never a Loki label.
- **0002 Polars single node:** batches (`iter_batches` + Parquet), bounded by batch size env vars,
  `POLARS_MAX_THREADS` and `max_active_tasks=2` in `dag_rfb`. No Spark.
- **0003 Promtail → Grafana Alloy + Loki 3:** planned; Promtail polls the `./airflow/logs` bind mount (high CPU on Windows).
- **0004 Object storage:** `minio/minio` was deleted from Docker Hub (2026-09-11); the lab runs Silo (`pgsty/silo`, drop-in MinIO
  fork, tag + digest). All S3 access goes through `boto3` in `s3_client.py`, so a swap is a compose change. RustFS is the fallback.
- **0005 RAG router (superseded by 0020):** ANP RAG, retired. Principle kept: exact questions → SQL, vectors only where
  similarity is the question (the LC 214 router applies it).
- **0006 NF-e:** control per batch (`ctrl.nfe_lote`: `CARREGADO → PROCESSADO`), insert-only bronze, ingestion in
  PL/pgSQL (`pg_read_file`), parsing with `XMLTABLE` in dbt. Participant SCD2 keyed by the note's own attributes
  (no date-range join). Tests scoped to the batch in flight; business anomalies are `warn` + `store_failures` in `dq_nfe`.
- **0007 RAG incremental (superseded by 0020 as code):** the set-difference sync survives in
  `commons/ai/context_sync.plan_sync` (embed `desired − store`, delete `store − desired`, full rebuild only on empty
  store, model change or `--full-refresh`), used by `lc04_embed` (ADR 0013).
- **0008 Volumes, not bind mounts:** every stateful service uses a named volume (`pg_data`, `minio_data`,
  `hf_cache`, `ollama_data`, `dbt_vol`, `grafana_data`, `prometheus_data`, `loki_data`). Bind mounts only for code
  and input files (`./datasource`). Input files are **streamed** (e.g. `zipfile.open`), temporaries go to the
  container disk or a volume. The Windows bind mount is ~260× slower for small-file I/O.
- **0009 RFB source contract:** the Receita share (Nextcloud WebDAV) cannot be listed (`PROPFIND` answers 200 + empty
  body for any path and any credentials), so `rfb01` downloads a fixed contract of 37 files per month, with retries
  and backoff (the source flips 200/404). The source check is a 1-byte ranged `GET` on `Cnaes.zip`: 206 present,
  401 link rejected, 404 missing (previous month present → exit 99, not published yet). The share token is static
  and public (`RFB_SHARE_URL`); the browser's session cookie / CSRF token belong to the web UI, not to WebDAV.

- **0010 Legislation RAG (LC 214):** structural source contract + sha256 versions (lc01); `pdftotext -layout`, the
  indentation is a parser signal; one row per provision with ids from the printed labels, notes as columns (lc02);
  source defects only via `pipelines/rag/lc214/known_anomalies.yml` (anything else fails the run); small-to-big
  chunks under the 512-token limit (lc03). Revoked/vetoed provisions are rows, never vectors. `dag_rag_lc214`: each
  step exits 99 when its own input and code version are unchanged, and the next steps run anyway (`NONE_FAILED`),
  so a `PARSER_VERSION`/`CHUNKER_VERSION` bump applies without a new PDF; the AI gate is a ShortCircuit. Storage:
  the lake only (`pipelines/rag/lc214/lake.py`): `landing/lc214` (PDF versions + manifest), `bronze/lc214/text`,
  `silver/lc214/<sha12>/`; reports/manifest written last (commit point); `LC214_LAKE=file:///dir` for tests.
  Golden set (`golden_set.yml`) = labelled data: its provision ids are re-checked against the current law on every run.
- **0011 LC 214 serving load:** `lc04_load` projects the current silver into `ai.lc214_dispositivo` /
  `ai.lc214_artigo` by upsert + orphan delete in one transaction (readers never blocked, unlike TRUNCATE).
  `row_hash` over content only (not version stamp, not `ordem`/`pagina`), so the step reports inserted/updated/
  deleted/restamped per amendment. Guards: `silver_inconsistent`, `mass_delete_blocked` (>5%). Checks:
  `lc214_serving_parity`, `lc214_serving_single_version`.
- **0012 LC 214 router:** `router.py` routes before retrieval: `sql` (citation only / its text, status, previous
  wording), `combined` (citation + question: the cited provision is an anchor, vectors complete), `vector` (no
  LC 214 citation; another law is `foreign`, never an anchor), `clarify` (ambiguous or missing: ask, never guess).
  Citations in chat and legal order, lists, caput convention only when it leaves one candidate. Deterministic, so
  the golden contract checks it exactly: R1 route, R2 anchors/options, R3 the law's self-citations (≥ 99%: 1,350 of
  1,352 since the list/range reading of ADR 0021; 796/799 before).
- **0013 LC 214 vector search:** `lc04_embed` syncs `ai.lc214_chunk` by set difference on the chunk_id (same id =
  same text = same vector: a new version or parser only restamps), DELETE + INSERT in one transaction (no TRUNCATE),
  guards `chunks_estimated` and `store_shrink` (net loss > 5%; churn allowed). Exact cosine search, no HNSW (867
  vectors: 1-3 ms; an ANN index would add its misses to the lc05 baseline). `retriever.py`: anchors first, then hits
  by rank, one block per article, whole up to `LC214_ANCHOR_MAX_TOKENS` (2,000 ≈ 1,170 words, chosen by lc05)
  else in layers (caput, cited subtree, ranked chunks, labels left out); greedy budget in LLM tokens, ESTIMATED as
  words × 1.7 until the generation step calibrates it with `prompt_eval_count`. Checks: `lc214_vector_parity`,
  `lc214_vector_same_law`.
- **0014 LC 214 retrieval gate:** `lc05_eval` runs the golden set through `retrieve()`; success@k / hit@k / recall@k /
  MRR on the top-k chunks (route vector), context_recall on the blocks (vector + combined), per phrasing group
  (fiscal 31, formal 25) + the paired fiscal × formal gap. Thresholds = `eval_baseline.yml` (committed, written by
  `--write-baseline`) minus `LC214_EVAL_TOLERANCE_CASES` (1 case ≈ 3-4 pp); improvements are logged, never fail;
  no baseline = failure. Report per phrasing in the lake (`silver/lc214/<sha12>/eval/`). Every retrieval change is
  an experiment of one variable against this baseline.
- **0015 LC 214 answer generation:** `lc06_generate` (task `generate_answers`, after the lc05 gate). Model
  `LC214_GEN_MODEL` qwen2.5:3b (its own setting; the only LLM the lab calls), JSON Schema
  (`answerable`, `answer`, `citations[{artigo, dispositivo}]`), `temperature 0` + `LC214_GEN_SEED`, `num_ctx` 6144
  (same recall as 8192, swept by lc05). "Não consta" by three barriers: no LLM call on `clarify` / no context block;
  the model's `answerable`; no citation of the context left. Citations are resolved by the router's `parse_citations`
  + `Index.resolve` (valid | outside_context | not_found | foreign), from the field and the answer's text: decision
  rule `LC214_GEN_DECISION=model_text`; the text is never read without the flag (refusals name provisions too).
  Route `sql` answers by structure, never by the LLM. Prompt = named variant (`LC214_GEN_VARIANT=answer_default`),
  in the fingerprint; the decision rule is not (every report scores all rules, `--rescore` re-decides old reports
  with no LLM). The DAG runs the dev subset (`dev: true`, 11 phrasings, ~40 min CPU) with `--once --gate`: refusal
  accuracy / citation recall within `LC214_GEN_TOLERANCE_CASES`, false answers never above `answer_baseline.yml`;
  drift (verdict flips, reworded texts) logged and stored, not gated: greedy decoding rewords across runs (11/11
  texts), verdicts held (11/11). Measured level: 2 of 9 answerable phrasings shown with the expected provision and a
  correct text (bar was 3/9), 0 invented; the gap is fiscal vocabulary (literal "não trata especificamente").
  Each gate records the floor it judged against in the step's `metrics` (`floor_<group>_<metric>`,
  `ceiling_<group>_false_answers`), which the RAG dashboard plots against the value. Prompt experiments: `--golden --dev --variant X`. CPU-bound: WSL needs every core (`.wslconfig processors`).
- **0016 ANP analytics layer (proposed):** two serving marts, one per reader question: latest price per station ×
  product (no date filter in the model; the app applies a recency window, default 30 days) and day × city × product
  with `soma_valor_venda` for exact roll-ups (history stops at the city). Role `anp_app_ro` reads only those two,
  through dbt `grants` re-applied on every build. App decoupled from `pipelines/` (own venv and `ANP_APP_DB_*`).
  Publishing (Parquet snapshot vs. hosted replica) is open.
- **0017 Airflow 3:** imports from `airflow.sdk` (`DAG`, `Asset`, `Param`, `TriggerRule`) and
  `airflow.providers.standard` (operators, FileSensor); `ruff` `AIR3` enforces it. Tasks never touch the metadata
  DB (Execution API only: `ti.get_task_states()`, never `dag_run.get_task_instances()`). Manual / asset /
  TriggerDagRun runs have no logical date and no `ds`/`ts`/`ts_nodash` keys: templates use `RUN_TS`
  (`dag_helpers`), never `{{ ts_nodash }}` (guarded by `tests/test_airflow3_guardrails.py`). SLAs are gone:
  `DAG(deadline=run_deadline(...))` (event `sla_missed`). Task logs are JSON lines; Promtail unpacks them and also
  ships `logs/dag_processor/` and `logs/executor_callbacks/`. `AIRFLOW__API_AUTH__JWT_SECRET` must be shared by
  every component (compose refuses to start without it). UI links are `/dags/<dag_id>` (no `/grid` route).
- **0018 LLM usage per call:** every LLM request goes through `pipelines/commons/ai/llm_usage.py` (`from_ollama` +
  `record_llm_call`) into `ai.llm_call`: one row per request, `prompt_tokens` = the model's `prompt_eval_count`
  (`token_method=reported`), else words × tokens-per-word (`estimated`); the estimate is kept on every row. Prompt
  and reply are never stored (sha256 + size only). Best-effort write on its own connection; linked to the runner's
  `step_run_id`. Consumer: lc06 (`lc214_generate`). A new LLM call site records through the same module. Checks
  `llm_usage_recorded`, `llm_usage_estimated_calls`, `llm_prompt_fills_context`, `llm_token_estimate_drift`; RAG board
  row 6. lc06 records after its decision with `tags.outcome` (answered | refusal | error) and `citations_from`:
  useful token share. No cost (local LLM, no price dimension yet).
- **0019 RTC reference tables:** official CST / cClassTrib / NCM tables from the Receita Federal tax calculator
  (`ReceitaFederal/calculadora-rtc-regime-regular`, MIT, a squashed mirror). rtc01: `git ls-remote` (same sha -> 99),
  sparse `git fetch --depth 1 <sha>` of `flyway/sql`, replay in SQLite without Java (each `V<n>` in its own
  transaction, a script with `PRAGMA foreign_keys` outside one, numeric order), structural contract
  (`CONTRACT_MIN_ROWS`, 0 FK violations), lake `landing/rtc/<sha12>/` + manifest last. rtc02: raw copy into `ref_rtc`
  in ONE transaction + `ctrl.rtc_carga` (release, `V00nn`, sha); changed columns -> DROP CASCADE + CREATE
  (`schema_drift_table_recreated`). Key = (tax group IBSCBS|IS, cClassTrib, start of validity): the code alone repeats.
  `gold.ft_nfe_item_aderencia_rtc`: one status per item, first failing rule (inexistente -> fora_vigencia ->
  cst_incompativel -> ncm_inelegivel); NCM rule = prefix minus exceptions, point in time (calculator's own rule).
  Signals are dbt `warn` in `dq_nfe`. Generator defect `beneficio_ncm_inelegivel` is the answer key (30/30, 0 FP).
  Contract v2 (`CONTRACT_VERSION` in both steps' skip rule; version = sha + contract): official reductions per tax
  (`silver.rtc_percentual_reducao`, long format) + treatments; rule 6 `reducao_divergente` (IBSUF `pRedAliq`, CBS
  derived from `pAliqEfet`, tol. 0.01 / 1 p.p.), defect `reducao_divergente` (27/27, 0 FP).
  `gold.dm_nfe_tributacao` comes from the official table (type 1, key `cst || cclasstrib`, tags nfe + rtc, empty
  when the reference is not loaded yet); seed `nfe_ref_classtrib` and its snapshot were removed.
  Amendment 3 (time of a version): freshness from the mirror's commit date (`source_committed_at`, never `built_at`);
  rtc02 records validity spans + the Receita's change log per version (`ctrl.rtc_carga_vigencia` / `_migracao`,
  views `obs.v_rtc_*`) and skips only when the manifest's version is the one IN USE; `--sha` backfill. Checks
  `rtc_source_watch_freshness`, `rtc_reference_profile_recorded`, `rtc_cclasstrib_one_day_validity`; board *RTC*.
- **0020 Retire the ANP RAG:** "which station is cheapest" is SQL (and the Streamlit app, ADR 0016), not retrieval;
  everything it taught is in the LC 214. Removed code, DAG, 3 checks, dashboard rows, `OLLAMA_MODEL`. Data cleanup in
  `infra/postgres/init/sql/04_retire_anp_rag.sql` (drops + deletes scoped to pipeline `rag` / app `anp_assistant`).
  Do not add a second RAG: new AI work extends the LC 214 (next: the NF-e bridge via cClassTrib).
- **0021 NF-e × LC 214 bridge:** `rtc03_lc214` (task `link_lc214` in `dag_rtc_ref`, after the load, NONE_FAILED)
  reads `ref_rtc.fundamentacao_legal.fdlg_texto_curto` with the LC 214 router (`parse_citations` + `Index.resolve`,
  no LLM) into `ai.rtc_lc214_fundamento`: one row per citation, outcome resolved | resolved_by_text | ambiguous |
  not_found | foreign | unparsed, `status_lei`, `texto_check` (Receita's transcription `fdlg_texto` × law text by
  words: match | near ≥ 90% | diverges | no_transcription). Rebuilt (DELETE + INSERT, one tx) when (rtc sha, law sha256,
  `BRIDGE_VERSION`) changes; exit 99 otherwise or when the law is not served (no AI profile). Router reads lists and
  ranges (", X", " e X", " a X" after a bare roman or the plural "incisos"/"§§"/"parágrafos"; numeric article
  ranges expanded, ≤ 60; "31-A a 31-E" keeps its ends); a legal-order segment closes at its article. Measured
  (table 1.7.2): 238 citations, 235 resolved + 1 `resolved_by_text` (amendment 1: an ambiguous reference whose
  transcription contains exactly ONE candidate's whole text; candidates kept; `BRIDGE_VERSION` 2), 3 transcriptions
  diverge. dbt:
  `gold.br_cclasstrib_lc214`, `gold.vw_nfe_item_fundamento_lc214` (via `cltr_id`, now in
  `ft_nfe_item_aderencia_rtc`). Checks `rtc_lc214_*` (requires: ai, warn).
- **0022 cClassTrib explanation (the batch mode of the LC 214 AI product; RAG board row 7):** `rtc04_explain` (DAG `dag_rtc_explain` on asset `datalabs://gold/rtc`, emitted by
  `dag_rtc_ref.publish_rtc` after dbt_rtc). Input = a cClassTrib (`silver.rtc_cclasstrib` row); context = the articles
  of the bridge's provisions via `retriever.build_block` with no hits (no vector search), law first, table facts last
  (reductions only > 0, annex in roman); lc06's schema, options, barriers and `model_text` rule; no linked provision
  -> fixed text, no LLM (`no_anchor`). Output `ai.rtc_cclasstrib_explicacao`: text + `fontes` (the law as source),
  `cita_ponte` (strict: anchor or inside it, not the caput of an anchored §), `numeros_sem_fonte`. Incremental by a
  fingerprint per row (prompt + prompt version + model digest + `EXPLAIN_VERSION`), one commit per row, placeholder
  / `pendente` rows, `RTC_EXPLAIN_MAX_MINUTES` (80) per run, golden cases first then grouped by anchors (shared
  prefix). Gate vs `explain_baseline.yml` (measured 2026-12-02: 94.5% explained, 0 numbers without source);
  10 golden cases with a human `review` (verdict + sha). Checks `rtc_explain_*`.
- **0023 NF-e streaming (Kafka):** a second way into the NF-e, not a new product. `apache/kafka` KRaft single node
  (profile `streaming`, volume `kafka_data`, auto-create off: `kafka_client.ensure_topics` owns `nfe.documento` (3
  partitions, key = access key) and `nfe.documento.dlq`). Producer `gen_nfe.py --sink kafka` (acks=all, idempotent,
  header `schema_version=1`, `--envelope-invalido-rate`). Consumer `pipelines/nfe/stream_consumer.py`, service
  `nfe-stream-consumer` (not a DAG task): envelope contract at the edge -> `ctrl.fn_nfe_ingerir_mensagens` (the SAME
  per-XML rule as files, `ctrl.fn_nfe_ingerir_xml`) with `arquivo = kafka:<topic>:p<NNN>:o<NNNNNNNNNNNN>` (zero-padded:
  the silver's `arquivo desc` is offset order; unique: redelivery = `reentregue`) -> `ctrl.nfe_stream_batch` row ->
  DB commit -> DLQ flush -> offset commit; any failure exits (let it crash, resume from the committed offset). The
  batch is a `ctrl.nfe_lote` with `origem = 'kafka'`; `dag_nfe.lotes_pendentes` (NONE_FAILED, so also on runs with
  no file) sets the dbt ceiling to the highest CARREGADO batch of either origin. No Spark (ADR 0002). Checks
  `nfe_stream_*` (consumer health, landed = bronze, DLQ %, produce -> bronze latency); board *NF-e* row Streaming.
  Not covered yet: NF-e events (cancellation), Schema Registry, CDC.

## Development rules

**Pipelines**
- Every script runs through the observability runner (`observed_script` / `observed_module` in `dag_helpers.py`).
  Exit codes: `0` success, `99` skipped (no new data), `75` a required service is down, anything else failed.
  Never return 0 when nothing loaded.
- Declare the services a step needs in the DAG (`requires=("pg", "s3")`); the runner checks them before the script
  (`pipelines/commons/dependencies.py`). Scripts do not call `test_pg_connection()` / `test_s3_connection()`.
  Optional layers (Ollama) are never a preflight: their steps skip (99) when the layer is not up.
- Report volumes with `current_step().add(rows_in=..., rows_out=..., files_total=...)`; log with `log_event()`
  and a stable `event` name (`file_loaded`, `schema_drift_*`, `step_finished`…). `add()` sums counters and numeric
  metrics (`bytes_downloaded`), `set()` overwrites, `label()` keeps every distinct value (a step over several
  entities). A step that loops over entities must not `set()` per-entity totals (it reported the last one only).
- External sources: check them with the request the step really makes (a ranged `GET` of a real file), never with
  a listing or metadata endpoint, and name each failure cause in its own event. Verify a source's behaviour with
  live requests before coding against it; record what was measured, and when, in the ADR.
- Configuration comes from `pipelines/commons/env_loader.py` (env > `.env` > defaults). New env vars go in
  `.env.example` with a comment.
- Loads are idempotent and resumable: a re-run skips what already landed. Keep it true for new steps.
- Polars, not pandas, for new code. Large inputs: batches or streaming, never load-all or extract-to-disk.

**dbt**
- New or renamed model/tag → `make dbt-parse` (Cosmos reads the manifest in `dbt_vol`, `LoadMode.DBT_MANIFEST`).
  DAGs never run `dbt deps` or `dbt ls`; `make dbt-deps` only when `packages.yml` changes.
- Put the domain tag on every model; multi-parent tests run in their own tasks (`should_detach_multiple_parents_tests`).
- Incremental facts use the ingestion watermark, not the business date (late-arriving data).

**Data quality**
- Cross-layer and time-based rules go in `pipelines/observability/checks.yml` (types: freshness, threshold,
  reconciliation, volume_anomaly — the last one for full-snapshot steps only); model contracts go in dbt tests.
  Guardrails per check: `timeout_s`, `cost: heavy` (full scans: run after their pipeline, not every 6 h),
  `suspended: "<reason>"` (temporary, shows in Grafana).
  Current state: 51 checks, 0 suspended (`tests/test_checks.py` fails when this number drifts from checks.yml). Suspending a check needs a reason and a follow-up.

**Database / Grafana**
- DDL lives in `infra/postgres/init/sql/*.sql`, idempotent (`IF NOT EXISTS`, `CREATE OR REPLACE`); applied on an empty
  volume and re-applied by `dag_setup_infrastructure` / `make db-bootstrap`.
- Dashboards: edit `grafana/dashboards-src/build.py`, then `make dashboards`. Never hand-edit the JSON (CI fails on drift).

**Reproducibility (a fresh clone must work)**
- A new external dependency (download host, container image, model) is added to `scripts/preflight.sh`, so a
  blocked or deleted dependency fails *before* `make up` with its cause, not inside a build or a DAG.
- Silent failures (empty bind mounts, missing model, `.env` passwords rejected by an older volume) belong in
  `scripts/doctor.sh`.
- `.env` and the volumes are a pair: the compose project name is fixed (`datalabs`), so a clone in ANY folder reuses
  the same `datalabs_*` volumes, and Postgres applies the `.env` passwords only when it creates `pg_data`. Keeping
  the volumes means keeping (copying) the old `.env`; a new `.env` needs new volumes. `make env` never overwrites an
  existing `.env`, adds only missing keys and never regenerates `AIRFLOW__CORE__FERNET_KEY`.
- On Windows/WSL, clone inside the WSL filesystem (`~/datalabs`), not under `/mnt/c`: drvfs breaks `chown`, is slow
  and can mount empty after `wsl --shutdown` (`make preflight` warns).
- Selective cleanup keeps the expensive downloads: remove `pg_data`/`minio_data`/`dbt_vol`/`grafana_data`/
  `prometheus_data`/`loki_data` by name, keep `hf_cache`, `ollama_data` and `./datasource` (RFB ZIPs ~21 min).
  Removing `pg_data` also drops the audit history Grafana trends on and the LC 214 serving tables and vectors.
- Optional layers degrade explicitly: no AI image -> RAG DAG exits 99 and its checks are `skipped` (`requires: ai`).
  Streaming is a compose profile (`streaming`): without it the NF-e arrives only as files, nothing else changes.
- Images stay pinned (by digest when the publisher is not well established); `image-availability.yml` checks weekly
  that every pinned image still exists.

**Tests & CI** (`.github/workflows/ci.yml`, must be green before merge; `image-availability.yml` runs weekly)
- `ruff check .` (line length 120, incl. `AIR3`) and `pytest`; dashboards regenerated with no diff; `docker compose config` for
  default and AI/GPU variants; `airflow-dags` (Airflow 3.3.2 + official constraints, DagBag integrity:
  `tests/test_dag_integrity.py`); data integration on real Postgres + pgvector (ANP landing → dbt + Elementary →
  NF-e batch → health checks → audit assertions → every Grafana query as `grafana_ro`).
- New behaviour gets a unit test in `tests/`. New Grafana SQL is covered by `tests/test_dashboards_sql.py`.

## Security

- **Secrets only in `.env`** (gitignored, together with every `.env.*` except `.env.example`). `make env` generates
  random passwords. Never commit, print, log or paste secret values; never read `.env` to answer a question —
  `.env.example` documents every key. Sensitive keys: `DB_PASSWORD`, `GRAFANA_DB_PASSWORD`, `AIRFLOW_ADMIN_PASSWORD`,
  `ANP_APP_DB_PASSWORD`, `AIRFLOW__API__SECRET_KEY`, `AIRFLOW__API_AUTH__JWT_SECRET`, `AIRFLOW__CORE__FERNET_KEY` (never regenerate a set Fernet key),
  `MINIO_*`, `TELEGRAM_BOT_TOKEN`, `ALERT_WEBHOOK_URL`. `RFB_SHARE_URL` is a public link (configuration, not a secret).
- `profiles.yml` is committed because it only reads `env_var(...)`. Keep it free of literals.
- **Least privilege:** Grafana uses the read-only role `grafana_ro`. A new schema that Grafana reads must be added
  to the grant loop in `infra/postgres/init/00_bootstrap.sh`. Airflow metadata stays in its own `airflow` database.
  `AIRFLOW__API__EXPOSE_CONFIG` stays `false`.
- **SQL injection:** any value from a user, a question or an LLM is a bind parameter (`text(sql)` + params).
  f-strings in SQL only for trusted config (e.g. a schema name from `env_loader`) or fixed identifiers.
- **NF-e data is 100% synthetic and fictitious** (`scripts/nfe/gen_nfe.py`). Never add real documents, CNPJs or CPFs.
  `pg_read_file` works because the lab user is superuser and `./datasource/nfe` is mounted read-only; a non-lab
  deployment needs a dedicated role (`pg_read_server_files`) instead.
- TLS verification stays on (pip, requests, boto3, Hugging Face, Ollama). Container images stay pinned. On a network
  with TLS inspection (corporate machine) the AI layer cannot download its models: that is a limit of the network,
  not a bug to work around. Never add `verify=False`, `CURL_CA_BUNDLE=""`, a custom CA bundle or
  `--trusted-host`; run the AI layer on another machine, or `make models-export` there and `make models-import` here.
- Lab-only caveats: all ports bind to every host interface and the object store is a young community fork. Review port bindings and
  the object store before exposing the stack on a network (e.g. the dedicated lambda server).
- **Destructive commands need explicit confirmation:** `make clean` / `docker compose ... down -v` (deletes every volume),
  dropping schemas, `--full-refresh` on large models, `dag_rag_lc214` with `force=True` (re-parses the law and
  re-runs the answer generation, ~40 min of CPU), force-push.

## Git workflow

- Branch from `master`: `feat/`, `fix/`, `perf/`, `docs/`, `chore/` + short topic. One concern per PR, merged via GitHub PR.
- Conventional Commits with scope, in English: `perf(rfb): stream CSVs from zip instead of extracting to the bind mount`.
  Body says *why*; measured numbers when it is a performance change (and update the ADR/README tables).
- Commit trailer: `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
  **Never** include the Claude session link (`Claude-Session:` / `claude.ai/code/session...`) in commits or PR descriptions.
- When work is delivered as a patch (cloud session without push access), generate it with `git format-patch` and give
  the apply command with the full Windows path: `git am C:\Users\engro\Downloads\<patch-file-name>.patch`.
- Architecture changes get an ADR (`docs/adr/NNNN-kebab-title.md`: Status, Context, Decision, Consequences).

## Working with Claude on this repo

- Model: **Claude Opus 5.5** (`claude-opus-5-5`) for all development; pinned for Claude Code in `.claude/settings.json`.
- Language: code, docs and commits in English; NF-e docs and some code comments are in Portuguese (keep the file's language).
- Be direct, show results (row counts, durations, check status), and say when a request drifts from the ADRs.
- Verify before claiming: run the test, the check or the query; quote the numbers.

## Open threads (keep short; move to README roadmap when planned)

- Grafana `$uf` variable error on the ANP dashboard; `force_transform` param on `dag_dbt_anp`.
- Airflow logs on a Docker volume + Grafana Alloy (Promtail CPU on the bind mount).
- RFB bronze stores `dev_mode` / row count in S3 object metadata, so a full run reprocesses dev-mode files.
- LC 214 retrieval quality: hybrid search (FTS + vectors, RRF), similarity threshold. Fiscal phrasings miss the
  law's vocabulary (content-03: "matriz/filial" vs "estabelecimentos do mesmo contribuinte"), measured by lc05.
- LC 214 generation (ADR 0015): below its bar (2/9 vs 3/9, fiscal phrasings refused as "não trata
  especificamente"). Next: a fiscal -> legal glossary (retrieval and generation), labelled context lines; the full
  golden run (~3.5 h) on the lambda server. Calibrate `LC214_LLM_TOKENS_PER_WORD` (1.79 llama / 1.83 qwen measured;
  now measured per call in `ai.llm_call`, check `llm_token_estimate_drift`).
- Dedicated lambda server: full RFB load with reference history (SCD2 by snapshot diff).
- Fresh-machine test (2026-10-12): `blocked` events for `dag_setup_infrastructure` in the Airflow audit log, cause unknown.
  Same day: RFB, ANP and NF-e ran end to end on a clean clone (RFB dev_mode: download 21 min, `dag_rfb_dw_dbt` 5m18s,
  landing × gold reconciliation 0.0%); RAG blocked by corporate TLS inspection, to be tested on a personal machine.
- `gold.dm_socios` has 4,999,952 rows for 5,000,000 in landing (dev_mode): confirm the 48 are an intended dedup.
- Default `ref_month` is 2026-08 while 2026-09 is published (`rfb_reference_freshness` warns, as designed).
- Ideas, not planned (taken off the README roadmap 2026-12-04 to keep it to three items): OpenLineage → Marquez,
  dbt `contract: enforced` on the gold, a public read-only demo, answer-level faithfulness eval, an RFB download
  that tolerates an unavailable source when the month is complete on disk.
