# ⚖️ RAG over the LC 214/2025

`dag_rag_lc214`, Mondays 06:40 · `dag_rtc_explain`, on the RTC asset · board *RAG LC 214* ·
[back to the README](../../README.md) · study guide (pt-BR): [case study](../case-study/lc214-rag.md)

**One capability, two ways of serving it.** The lab turns the tax reform law into text an auditor can verify: every
statement cites a provision the model was shown, or the system says "não consta". The model is local, small and
frozen (`qwen2.5:3b` on CPU, no fine-tuning). What changes is how the context reaches it:

```
same model, same barriers
(cite what you were shown, or refuse)
            │
     ┌──────┴───────┐
     ▼              ▼
  ONLINE          BATCH
  lc06            rtc04
  a question      a row of the official
  → router          cClassTrib table
  → vector        → context decided by
    search          data (the bridge's
  → answer          provisions), no search
     │              │
  answer gate     explain gate
  2 of 9          94.5% explained
  0 invented      0 numbers without source
```

**What the two modes show together.** They are not the same task, so the numbers are not a score to compare. They
isolate one variable. When the context is right by construction (batch), the small model explains 94.5% of the
official classifications with no invented number. When the context depends on a search with the auditor's words
(online), it answers 2 of 9. The retrieval gate measures the same gap upstream: fiscal phrasings reach the right
provision less often than formal ones (success@5 0.32 × 0.48 on the same 25 questions). **The bottleneck is
retrieval vocabulary, not the model**, so the next step is a fiscal → legal glossary, not a bigger model.

## Three lanes

| Lane | |
|---|---|
| **Data** | PDF from the Câmara, versioned by sha256 (lc01) → one row per provision, ids from the printed labels (lc02) → small-to-big chunks under the 512-token limit (lc03) → `ai.lc214_dispositivo` by upsert (lc04a) and `ai.lc214_chunk` by set difference (lc04c) → online: router → retriever → cited JSON (lc06) · batch: bridge provisions → `ai.rtc_cclasstrib_explicacao` (rtc04) |
| **Observability** | each step exits *skipped* when its input and code version are unchanged; the batch is incremental by a fingerprint per row (prompt, model digest) and resumable in 80-min runs; the gates record the floor they judged against; every LLM call is a row in `ai.llm_call` (tokens reported by the model, the estimate next to it, prompt as a hash); board *RAG LC 214* (rows 1–6 online, row 7 batch) |
| **Quality** | source contract (pages, sha256); parser invariants with known source defects listed in code; golden contract (routing 87/87 phrasings, 1,350 of the law's 1,352 self-citations resolved); serving and vector parity checks; **retrieval gate** (lc05), **answer gate** (lc06) and **explain gate** (rtc04) against committed baselines; 10 golden explanations read and approved by a human |

## Measured

![RAG LC 214 gates](../images/rag-lc214-gates.png)

*RAG board, row 1: both gates standing against their baselines, 0 false answers. Rows 1–6 are the online mode, row 7 the batch mode.*

| | |
|---|---|
| corpus | 4,223 provisions, 867 chunks (0 over the 512-token limit) |
| retrieval gate (lc05, 2026-10) | context recall fiscal / formal 0.65 / 0.77; paired success@5 0.32 / 0.48 |
| online answers (lc06, dev subset, 2026-10) | llama3.2:1b 0/9 (invented a calculation), **qwen2.5:3b 2/9, 0 invented**, both unanswerable questions refused; the acceptance bar was 3/9 and is **not met** |
| batch explanations (rtc04, 2026-12) | 200 classifications with a provision: **94.5% explained, 0 numbers without source**, 87.3% cite exactly the provision the Receita points to; golden 10/10 approved (4 with a precision remark), against a criterion fixed before the run |
| reproducibility | greedy decoding rewords texts between runs; verdicts held (0 flips), so drift is recorded, not gated |

## Design points

* **Router before retrieval** ([ADR 0012](../adr/0012-lc214-question-router.md)): a citation goes to SQL (exact
  text, status), a citation + question is *combined* (the cited provision anchors the context), a question goes to
  vectors, and an ambiguous citation is asked back, never guessed. The same router resolves the official table's
  legal references for the RTC bridge, with no LLM.
* **Three barriers to "não consta":** nothing to ground on (no LLM call), the model's own `answerable`, and a citation
  check against the provisions the context actually showed (valid | outside_context | not_found | foreign). Both
  modes use them ([ADR 0015](../adr/0015-lc214-answer-generation.md), [ADR 0022](../adr/0022-cclasstrib-explanation.md)).
* **Gates against a baseline** ([ADR 0014](../adr/0014-lc214-retrieval-evaluation-gate.md)): thresholds are a
  committed baseline minus a tolerance **in cases**; improvements never fail, raising the baseline is a deliberate
  commit, a missing baseline fails the run. False answers have a ceiling of 0.
* **Batch inference as a pipeline step:** the explanation is a generated column with lineage (fingerprint per row),
  idempotent (unchanged rows are skipped), resumable (one commit per row, a time budget per run) and gated. It runs
  after every RTC publish and regenerates only the rows whose fingerprint changed.
* **Tokens per prompt** ([ADR 0018](../adr/0018-llm-usage-per-call.md)): four checks watch lost writes, calls without
  the model's count, prompts truncated at `num_ctx` and the drift of the estimate the retriever budgets with.

## Run it

Needs the AI profile (sentence-transformers on CPU + Ollama with `qwen2.5:3b`):

```bash
./scripts/preflight.sh --ai   # also checks the AI downloads (PyTorch wheels, Hugging Face, Ollama registry)
make up-ai                    # rebuilds the image with the AI layer, starts Ollama and pulls qwen2.5:3b
make models                   # downloads the embedding model now, not inside the first DAG run
docker compose exec -T airflow-scheduler airflow dags unpause dag_rag_lc214
docker compose exec -T airflow-scheduler airflow dags trigger dag_rag_lc214   # online: ~40 min of CPU
make rtc-explain              # batch, after `make rtc-ref`: ~3 h of CPU the first time, in 80-min runs
```

The online run downloads the law, parses it, embeds 867 chunks and runs both gates on the 11-phrasing dev subset. On
WSL give it every core (`processors` in `%USERPROFILE%\.wslconfig`). `make up-ai` builds with `INSTALL_AI=true` for
that call only: a later `make up` rebuilds **without** the AI layer. To keep it, set `INSTALL_AI=true` and
`COMPOSE_PROFILES=ai` in `.env`.

Without the AI image the LC 214 DAG stops at its AI gate and its checks are recorded as *skipped*
(`requires: ai`), not as warnings: the AI layer is opt-in by design.
