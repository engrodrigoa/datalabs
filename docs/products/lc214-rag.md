# ⚖️ RAG over the LC 214/2025

`dag_rag_lc214`, Mondays 06:40 · board *RAG LC 214* · [back to the README](../../README.md) ·
study guide (pt-BR): [case study](../case-study/lc214-rag.md)

An auditor's question is answered from the law or refused, and every refusal names the barrier that decided it. The
design starts from *when not to answer*: **false answers have a ceiling of 0**, refusals of answerable questions are
measured as the cost.

| Lane | |
|---|---|
| **Data** | PDF from the Câmara, versioned by sha256 (lc01) → one row per provision, ids from the printed labels (lc02) → small-to-big chunks under the 512-token limit (lc03) → `ai.lc214_dispositivo` / `ai.lc214_artigo` by upsert (lc04a) and `ai.lc214_chunk` by set difference (lc04c) → router → retriever → `qwen2.5:3b` → cited JSON (lc06) |
| **Observability** | each step exits *skipped* when its input and code version are unchanged; the gates record the floor they judged against; every LLM call is a row in `ai.llm_call` (tokens reported by the model, the estimate next to it, prompt as a hash); board *RAG LC 214* |
| **Quality** | source contract (pages, sha256); parser invariants with known source defects listed in code; golden contract (routing 87/87 phrasings, 1,350 of the law's 1,352 self-citations resolved); 10 health checks (serving and vector parity, single law version, LLM usage); **retrieval gate** (lc05) and **answer gate** (lc06) against committed baselines |

| | measured (2026-10) |
|---|---|
| corpus | 4,223 provisions, 867 chunks (0 over the 512-token limit), golden contract 87/87 phrasings |
| retrieval gate (lc05) | fiscal / formal success@k 0.39 / 0.48, context recall 0.65 / 0.77; fiscal × formal gap 0.16 |
| answers (lc06, dev subset of 11 phrasings) | llama3.2:1b 0/9 (invented a calculation), **qwen2.5:3b 2/9, 0 invented**; acceptance bar was 3/9 and is **not met** |
| reproducibility | last DAG run: 0 verdict flips, 0/11 texts reworded against the baseline |

* **Router before retrieval** ([ADR 0012](../adr/0012-lc214-question-router.md)): a citation goes to SQL (exact
  text, status), a citation + question is *combined* (the cited provision anchors the context), a question goes to
  vectors, and an ambiguous citation is asked back, never guessed. It reads lists and ranges ("I, II e XIII",
  "I a XVIII", "§§ 3º e 4º", "incisos I e II do caput"), the form the official cClassTrib table cites the law in:
  the law's own self-citations it reads went from 799 to 1,352 (ADR 0021).
* **Two gates, one rule** ([ADR 0014](../adr/0014-lc214-retrieval-evaluation-gate.md),
  [ADR 0015](../adr/0015-lc214-answer-generation.md)): thresholds are a committed baseline minus a tolerance **in
  cases**; improvements never fail, raising the baseline is a deliberate commit, a missing baseline fails the run.
* **Three barriers to "não consta":** nothing to ground on (no LLM call), the model's own `answerable`, and a citation
  check against the provisions the context actually showed (valid | outside_context | not_found | foreign).
* **What failed, in the open:** the small model refuses fiscal phrasings with "o contexto não trata
  especificamente": the auditor's vocabulary against the law's (ADR 0015, "Where it stands").
* **Tokens per prompt** ([ADR 0018](../adr/0018-llm-usage-per-call.md)): four checks watch them: lost writes, calls
  without the model's count, prompts truncated at `num_ctx`, and the drift of the estimate the retriever budgets with.
* Study guide, step by step with the metric and the failure mode of each step:
  [case study (pt-BR)](../case-study/lc214-rag.md).

## Batch mode: why each cClassTrib has its treatment

* **Why each classification has its treatment** ([ADR 0022](../adr/0022-cclasstrib-explanation.md)): `rtc04_explain`
  gives the local LLM (qwen2.5:3b) the articles the bridge linked plus the table's facts, and keeps the LC 214
  generator's barriers: an explanation is shown only when it cites a provision it was shown, with the law as the
  source (`fontes`). No vector search: the context is decided by data, so the auditor-vocabulary gap of the RAG does
  not apply. Per row it checks that the citation falls on the bridge's provision and that every percentage stated is
  in the table or the law. Incremental by a fingerprint per row (prompt, model digest), resumable in 80-min runs
  (`dag_rtc_explain`, on the asset `datalabs://gold/rtc`). 202 classifications: 200 with a provision, 2 "Regra Geral"
  with a fixed text; context p50 439 tokens, max 1,938.

```bash
make rtc-explain      # AI profile: ~3 h of CPU the first time, in 80-min runs
```

## Run it

Needs the AI profile (sentence-transformers on CPU + Ollama with `qwen2.5:3b`):
```bash
./scripts/preflight.sh --ai   # also checks the AI downloads (PyTorch wheels, Hugging Face, Ollama registry)
make up-ai                    # rebuilds the image with the AI layer, starts Ollama and pulls qwen2.5:3b
make models                   # downloads the embedding model now, not inside the first DAG run
docker compose exec -T airflow-scheduler airflow dags unpause dag_rag_lc214
docker compose exec -T airflow-scheduler airflow dags trigger dag_rag_lc214
```
The run downloads the law from the Câmara, parses it, embeds 867 chunks and runs both gates. The answer step is
CPU-bound (~40 min for the 11-phrasing dev subset); on WSL give it every core (`processors` in
`%USERPROFILE%\.wslconfig`). `make up-ai` builds with `INSTALL_AI=true` for that call only: a later `make up` rebuilds
**without** the AI layer. To keep it, set `INSTALL_AI=true` and `COMPOSE_PROFILES=ai` in `.env`.

Without the AI image the LC 214 DAG stops at its AI gate and its checks are recorded as *skipped*
(`requires: ai`), not as warnings: the AI layer is opt-in by design.
