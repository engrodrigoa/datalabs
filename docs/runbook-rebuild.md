# Runbook — start, rebuild from zero, troubleshoot

Everything in the lab is derived data: public sources (ANP, RFB), generators (NF-e) and the
pipelines that turn them into silver/gold/vectors. Rebuilding from zero is a supported operation
(and the best proof that the project is reproducible).

## 0. Start without `make` (PowerShell or any shell)

```bash
cp .env.example .env            # then replace every change-me value (passwords and the Airflow keys)
./scripts/preflight.sh          # bash: WSL, Linux, macOS or Git Bash
docker compose up -d --build                                       # make up
$env:INSTALL_AI = "true"; docker compose --profile ai up -d --build  # make up-ai (PowerShell)
docker compose exec -T airflow-scheduler airflow dags unpause dag_dbt_anp
docker compose exec -T airflow-scheduler airflow dags trigger dag_dbt_anp
```
`make env` is the safe way to create `.env`: it generates the three Airflow keys, which compose refuses to start
without. `make up-gpu` runs the AI profile with Ollama on an NVIDIA GPU (needs nvidia-container-toolkit); the default
stack needs no GPU.

| Service | URL | |
|---|---|---|
| Grafana | http://localhost:3000 | home = *DataLabs · Pipeline Health*; one board per product |
| Airflow | http://localhost:8080 | **DAGs start paused** |
| S3 console (Silo) | http://localhost:9091 | buckets `landing` · `bronze` · `silver` · `gold` · `audit` (the LC 214 lake lives under `*/lc214/`) |
| Prometheus | http://localhost:9090 | |

The first start takes a while (image build, `airflow-init` migrates the metadata DB, installs the dbt packages and
generates the dbt manifest). Wait until `docker compose ps` shows `airflow-init` as *Exited (0)*. Changed a dbt model?
`make dbt-parse`: the DAGs render from the dbt manifest, so a new or renamed model only shows up in Airflow after the
manifest is regenerated.

## 1. Wipe (Docker volumes + legacy folders)

```bash
make clean          # down -v: deletes pg_data, minio_data, hf_cache, ollama_data, dbt_vol, grafana...
```
PowerShell (no `make`):
```powershell
docker compose --profile ai --profile tools down -v
Remove-Item -Recurse -Force .\datalake -ErrorAction SilentlyContinue   # pre-ADR-0008 bind mounts
```

## 2. Start (with the AI image if you use the RAG)

```bash
make up-ai          # or: make up  (without RAG)
```
PowerShell:
```powershell
$env:INSTALL_AI = "true"; docker compose --profile ai up -d --build
```
On an empty `pg_data`, Postgres runs `infra/postgres/init` (databases, roles, schemas, DDL) and
`airflow-init` installs the dbt packages and generates the Cosmos manifest. Wait for it:
```powershell
docker compose ps airflow-init     # Exited (0)
```

## 3. Elementary tables

Automatic: on an empty database `airflow-init` runs `dbt run --select elementary` (its anomaly tests read
those tables and fail with `relation "none" does not exist` without them). Check the init log for
`elementary models already installed` or the dbt run summary. Manual refresh, if ever needed:
```powershell
docker compose exec -T airflow-scheduler bash -c "cd /opt/airflow/pipelines/dbt_projects && /opt/airflow/dbt_venv/bin/dbt run --select elementary --profiles-dir ."
```
(`make elementary` does the same.)

## 4. Repopulate

| Order | DAG | What it builds | Notes |
|---|---|---|---|
| 1 | `dag_dbt_anp` | ANP bronze → silver → gold + `ag_anp_preco_semanal` | real data from gov.br/anp (internet) |
| 2 | `dag_rfb` → `dag_rfb_dw_dbt` | RFB landing (MinIO) → DW | large download; trigger when needed |
| 3 | `dag_nfe` | NF-e lots → silver/gold | `gen_nfe.py 2000 --agora` (or `make nfe-quickstart`) |
| 4 | `dag_rtc_ref` | official cClassTrib/NCM tables → `ref_rtc` → silver → NF-e adherence (+ the LC 214 bridge when the law is served) | `make rtc-ref`; after 3, so there are items to check |
| 5 | `dag_rag_lc214` | LC 214 lake → `ai.lc214_*` + vectors → lc05/lc06 gates | AI profile only (`make up-ai`): PDF from the Câmara → parse → 867 vectors → gates; the answer step (lc06) is the long one, ~40 min on CPU |

```powershell
docker compose exec -T airflow-scheduler airflow dags unpause dag_setup_infrastructure
docker compose exec -T airflow-scheduler airflow dags unpause dag_dbt_anp
docker compose exec -T airflow-scheduler airflow dags unpause dag_observability_health
docker compose exec -T airflow-scheduler airflow dags trigger dag_dbt_anp
```
(`make demo` does the same.) The LC 214 RAG, with the AI profile up:
```powershell
docker compose exec -T airflow-scheduler airflow dags unpause dag_rag_lc214
docker compose exec -T airflow-scheduler airflow dags trigger dag_rag_lc214
```

## 5. Verify

- Grafana `/d/datalabs-pipeline-health`, `/d/datalabs-anp`, `/d/datalabs-nfe`, `/d/datalabs-rtc` (and `/d/datalabs-rag-lc214`) show fresh data.
- `obs.v_check_last_result`: health checks pass (suspended ones show their reason).
- `lc214_serving_parity` / `lc214_vector_parity`: the served law and the vectors match the current parse.

## 6. Troubleshooting a fresh machine

Every case below happened on a clean clone. `make preflight` detects most of these before `make up`; `make doctor` detects the silent ones afterwards.

| Symptom | Cause | Fix |
|---|---|---|
| `pull access denied for minio/minio, repository does not exist` | the image was deleted from Docker Hub (2026-09-11) | already fixed: the stack uses Silo pinned by digest ([ADR 0004](adr/0004-object-storage.md)); a weekly CI job checks every pinned image |
| pip fails with `SSLEOFError` / `UNEXPECTED_EOF` on `files.pythonhosted.org` during the build | the ISP/router DNS resolves it to a `100.64.0.0/10` address | Docker Desktop → Settings → Docker Engine: add `"dns": ["1.1.1.1", "8.8.8.8"]` at the **top level** of the JSON, *Apply & restart* (no Windows admin needed) |
| `x509: certificate signed by unknown authority` / `self-signed certificate in certificate chain` (Hugging Face, Ollama) | TLS inspection by a corporate proxy/antivirus | use another network, or `make models-export` on a machine with access + `make models-import` here + `HF_HUB_OFFLINE=1`. Do **not** disable TLS verification |
| Docker/host memory at ~97% | the WSL2 VM has no limit and keeps its page cache | [docs/wslconfig.example](wslconfig.example), then `wsl --shutdown` |
| Grafana shows an empty *DataLabs* folder / no logs in Loki after `wsl --shutdown` | containers restarted by their restart policy mounted the bind mounts **empty** | `docker compose up -d --force-recreate grafana promtail prometheus` (`make doctor` detects it); cloning under `~/` avoids it |
| Elementary anomaly tests fail with `relation "none" does not exist` | Elementary tables missing on an empty database | fixed: `airflow-init` creates them; manual refresh: `make elementary` |
| Edited `.env` but nothing changed | `.env` is read when a container is **created** | `docker compose up -d` (recreates the containers whose configuration changed) |
| `dag_rag_lc214` tasks skipped | the image was built without the AI layer (or a later `make up` rebuilt it without) | `make up-ai`, and `INSTALL_AI=true` + `COMPOSE_PROFILES=ai` in `.env` to keep it |
| `airflow-init` exits 1: `password authentication failed for user "datalab"` | the `pg_data` volume was created with another `.env` (new clone in another folder, deleted `.env`): Postgres applies the passwords only when it creates the volume | restore the old `.env`, or, with nothing to keep, `docker compose down -v` and `make up` (`make preflight` warns, `make doctor` confirms) |
| Task log in the UI: `Could not read served logs: 403 FORBIDDEN` (+ a `secret_key` warning) | the Airflow containers had no shared `AIRFLOW__API__SECRET_KEY`, so each made its own | `make env` adds it to an existing `.env`, then `docker compose up -d` |
| Every task fails at start with `403` / `Invalid auth token` from the Execution API | no shared `AIRFLOW__API_AUTH__JWT_SECRET` (an Airflow 2 `.env`): compose stops with `missing in .env, run make env` | `make env` generates the Airflow 3 keys into the existing `.env`, then `docker compose up -d` ([ADR 0017](adr/0017-airflow-3-migration.md)) |
| Upgrading an Airflow 2.9 install | the metadata DB in `pg_data` is from 2.9; the old `airflow_webserver` container still holds port 8080 | `make down` first (removes the orphaned webserver), then `sudo rm -rf airflow/logs/dag_id=* airflow/logs/scheduler` (Airflow 2 logs, written by the container user), then `make env && make up`. Nothing to drop: `airflow-init` migrates the DB in place, run history included. A run left *running* by the old stack blocks DAGs with `max_active_runs=1` (e.g. `dag_nfe`): mark it failed in the UI |
| AI build fails: `ResolutionImpossible`, `sentence-transformers ... depends on numpy<2.0.0` | pip blames numpy while backtracking; the real conflict is `tokenizers` pinned by the Airflow image vs. transformers 4.x | already fixed: `sentence-transformers>=5` (ADR 0017, decision 9); the CI dry-runs the AI layer against the Airflow constraints |
| `make up`: `Bind for 0.0.0.0:8080 failed: port is already allocated` | the Airflow 2 `airflow_webserver` container is still running (no longer in the compose file, so `up` does not touch it) | `make down` (it runs `down --remove-orphans`), then `make up` |
| `dag_rag_anp` still listed in Airflow after updating | the ANP RAG was retired ([ADR 0020](adr/0020-retire-anp-rag.md)); its file is gone but its run history is not | `docker compose exec -T airflow-scheduler airflow dags delete dag_rag_anp -y` (once); its tables and audit rows are cleaned by `dag_setup_infrastructure` / `make db-bootstrap` |
