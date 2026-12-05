# 📋 RTC — official tax classification tables

`dag_rtc_ref`, daily 06:20 · board *RTC (tabelas oficiais)* · [back to the README](../../README.md)

**The problem.** Every NF-e item carries a **cClassTrib**, the code that decides how IBS/CBS apply to it (full rate,
a 60% reduction, an exemption…). A wrong or outdated code means a wrong tax, and the authorising server does not
block the subtle case: a valid code used on a product it does not cover. The official table changes by technical
note every few weeks.

**The source.** In Nov/2026 the Receita Federal published its tax calculator on GitHub (MIT,
`ReceitaFederal/calculadora-rtc-regime-regular`). Its reference tables are not a dataset but **Flyway migrations for
SQLite**, one script per change of the regulation: a versioned, auditable changelog, and the first automatable source
of it ([ADR 0019](../adr/0019-rtc-official-reference-tables.md)).

The product has two parts, planned and shown separately on the same board.

## RTC Pipeline — did the official reference arrive whole and current?

```
rtc01  git ls-remote (same sha → skipped)
       sparse fetch of flyway/sql
       replay in SQLite, no Java
       structural contract, 0 FK violations
         │
rtc02  ref_rtc in ONE transaction
       ctrl.rtc_carga: sha, release, contract
       validity spans + Receita's change log
         │
dbt    stg → silver.rtc_* (validity history)
         │
rtc03  bridge: each legal reference
       ("Art. 146, § 1º, I e II") resolved
       into LC 214 provisions, no LLM
```

| Lane | |
|---|---|
| **Data** | Flyway scripts by commit sha → SQLite replay → `ref_rtc` → `silver.rtc_cclasstrib`, `rtc_ncm_regra`, `rtc_percentual_reducao` → bridge `ai.rtc_lc214_fundamento` |
| **Observability** | one row per official version in `ctrl.rtc_carga` (sha, release, contract, the mirror's commit date); a run with the same sha exits *skipped*; freshness from the source's commit date, never the load time; an older release can be backfilled into the history (`make rtc-backfill`); board rows 1–3 (freshness, versions and collections, size per layer) |
| **Quality** | structural contract (minimum rows, 0 FK violations); validity profile and one-day validities; serving parity; bridge: citation resolved to one provision, cited provision still in force, Receita's transcription × law text (board rows 4–6; `rtc_*` and `rtc_lc214_*` checks) |

**The bridge** ([ADR 0021](../adr/0021-cclasstrib-lc214-bridge.md)) is integration between two sources, so it lives
in the pipeline: it runs when either side changes, a new official version (daily) or a new law version (asset
`datalabs://serving/lc214`). It reuses the deterministic citation router of the [LC 214 RAG](lc214-rag.md). Measured
on the official table 1.7.2: 238 citations from 202 references; the 236 that name a provision are **all linked to
one (100%)**, the other 2 are "Regra Geral"; 0 revoked; 3 transcriptions that differ from the law's text. One reference is ambiguous *in the
source* ("Art. 80 II": two §§ have an inciso II); the Receita's own transcription quotes one of them, so the bridge
links it as `resolved_by_text` and keeps both candidates.

## RTC Analytics — is each NF-e item classified right, and which law grounds it?

| Output | Question |
|---|---|
| `gold.ft_nfe_item_aderencia_rtc` | one status per item, point in time (validity on the issue date): `aderente`, or the first failing rule: `cclasstrib_inexistente` → `cclasstrib_fora_vigencia` → `cst_incompativel` → `ncm_inelegivel` → `reducao_divergente` (or `sem_cclasstrib`) |
| `gold.ag_nfe_aderencia_rtc_mensal` | % adherent and non-adherent items by motive, month by month (board row 7) |
| `gold.dm_nfe_tributacao` | the NF-e tax classification dimension, from the official table |
| `gold.vw_nfe_item_fundamento_lc214` | each adherent item → the provision of the law that grounds its taxation |

**Measured** on 7,000 synthetic notes (22,038 items), where the generator's injected defects are the answer key:
**64/64** benefits on an ineligible NCM, **63/63** incoherent cClassTrib and **27/27** divergent reductions found,
**0 false positives**. The NCM rule is the calculator's own (prefix minus exceptions); the reductions are compared
with the official percentages (IBS `pRedAliq`, CBS derived from `pAliqEfet`, tolerance 1 p.p.).

![RTC adherence of the NF-e items](../images/rtc-adherence.png)

*RTC board, row 7: 99.7% of the items adherent. The motives per month follow the defects the generator injected in each batch: they are the answer key, not real errors.*

*Why* a classification has its treatment (a 60% reduction, an exemption) is explained in text, citing the law,
by the batch mode of the [LC 214 AI product](lc214-rag.md).

## Run it

```bash
make nfe-quickstart   # NF-e first: the adherence needs items to check
make rtc-ref          # official tables -> silver -> bridge -> adherence of every item
make rtc-backfill SHA=150cccbe414d4a5edea703e4f7a424af5aa222c7   # optional: release 1.6.1 into the version history
```

The bridge needs the LC 214 served (AI profile, see the [LC 214 RAG](lc214-rag.md)). Without it, `rtc03` exits
*skipped* and its checks are recorded as skipped (`requires: ai`); the adherence does not depend on it.
