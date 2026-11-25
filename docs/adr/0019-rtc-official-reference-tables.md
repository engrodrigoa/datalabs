# ADR 0019 — Official CST / cClassTrib / NCM tables from the Receita Federal tax calculator, and NF-e adherence

**Status:** accepted, amended 2026-11-18 (contract v2; star dimension) and 2026-11-24 (time of a version, RTC board; below) (`pipelines/rtc/`, `dag_rtc_ref`, schema `ref_rtc` + `ctrl.rtc_carga` in
`infra/postgres/init/sql/08_rtc.sql`, dbt tag `rtc`, checks `rtc_*`).

**Context.** The NF-e domain classified items with a 3-row seed (`nfe_ref_classtrib.csv`, "simplified descriptions,
check against the official table"). The official table exists, changes by technical note every few weeks, and had
no machine-readable source: the Portal NF-e publishes it as spreadsheets. On 2026-11-13 (Portaria Cotec nº 342/2026)
the Receita Federal published the source of its tax calculator on GitHub under MIT
(`ReceitaFederal/calculadora-rtc-regime-regular`). Its reference tables are not a dataset but Flyway migrations for
SQLite: a 2 MB baseline (`B0001`) and one `V<n>` script per change of the official tables, named by publication
date ("nova tabela cClassTrib 15/04/2026"). That makes the repository a versioned, auditable changelog of the
regulation — and the first automatable source of it.

The question for the lab: *can the items of a note be checked against the official table, point in time, and can
the case the authorising server does not block — a valid classification used on a product it does not cover — be
found?*

**Measured before deciding (2026-11-17, release 1.6.1, sha `150cccbe414d`).**

| | |
|---|---|
| Mirror history | 8 commits up to 1.6.1 (squashed: the mirror receives releases, not the internal history) |
| Internal cadence (CHANGELOG) | 1.5.0 2026-09-08, 1.5.1 09-10, 1.5.4 09-30, 1.6.0 10-13 |
| `git ls-remote` + sparse `git fetch --depth 1` | works; `api.github.com` and `codeload.github.com` answered 403 on the test network |
| Replay without Java | 61 scripts, 0.6-0.7 s, 0 foreign key violations |
| Contents | 193 cClassTrib (46 with an NCM list), 1,372 NCM rules, 76 exceptions, 821 annex items |
| Code is not a key | 14 codes repeat (`000001` exists for IBS/CBS from 2026 and for IS from 2027) |
| Generator catalogue | all 8 agro items eligible (Annex IX items 2, 5, 6, 7): the synthetic data was right |

**Decisions.**

1. **Replay the Flyway scripts with Python, do not run the calculator.** The tables are what the lab needs; Java,
   Maven and a Spring service are not. `flyway_replay.py` follows the two Flyway behaviours the scripts depend on,
   each found by a failing script: every `V<n>` runs in its own transaction (`PRAGMA defer_foreign_keys` in V0011
   needs one), and a script that contains `PRAGMA foreign_keys` runs outside a transaction (`flyway.mixed=true`;
   V0044 adds a `REFERENCES` column with a default, accepted only with foreign keys off). Order is numeric.
2. **Source check = the request the step makes: `git ls-remote`.** Same sha as the manifest → exit 99. A new sha is
   fetched by that sha (sparse: `flyway/sql`, `pom.xml`, `CHANGELOG.md`), so what is built is what was checked.
   git and not the REST API: no token, no 60/h limit, and it worked where the API did not.
3. **Structural source contract** (`CONTRACT_MIN_ROWS`, ~70% of 1.6.1): every table the pipeline reads exists with
   a floor of rows, and the replay has no foreign key violation. A rejected release is not landed (the manifest is
   the commit point, as in ADR 0010). Overlapping validity inside one tax group is reported, not fatal: the source
   is authoritative, and the dbt test `assert_rtc_cclasstrib_vigencia_sem_sobreposicao` makes it visible.
4. **Raw copy in `ref_rtc`, typing in dbt.** `rtc02_load` replaces every table in ONE transaction and records the
   version in `ctrl.rtc_carga` (release, `V00nn`, sha, row counts): every reference row has a lineage. Same columns →
   DELETE + COPY (dependent views survive); changed columns → DROP CASCADE + CREATE, event
   `schema_drift_table_recreated`, and the dbt step that follows rebuilds the views or fails naming the column.
5. **Natural key = (tax group, cClassTrib, start of validity).** The group comes from the CST's taxes
   (`tributo_situacao_tributaria`): IS or IBSCBS. Joins with items are point in time (`dt_emissao` within validity).
6. **One status per item, the first rule that fails** (`gold.ft_nfe_item_aderencia_rtc`): `sem_cclasstrib` →
   `cclasstrib_inexistente` → `cclasstrib_fora_vigencia` → `cst_incompativel` → `ncm_inelegivel` → `aderente`.
   NCM eligibility is the calculator's own rule (`NcmAplicavelRepository`: the rule's NCM is a PREFIX of the item's
   NCM, minus prefix exceptions, both with validity). `ncm_inelegivel` is a signal, never a pipeline failure: dbt
   `warn` + `store_failures` in `dq_nfe`, like the other business anomalies (ADR 0006).
7. **The generator gets the case the rules exist for.** New defect `beneficio_ncm_inelegivel`: an electronics item
   with the agro inputs treatment (CST 200, cClassTrib 200038, 60% reduction), coherent in CST and values — only
   the NCM is outside Annex IX. The manifest (`--manifesto`) is the answer key.
8. **Daily DAG, dbt even when nothing new was fetched.** The adherence reads two moving inputs (reference and items);
   "skipped" upstream means "reference up to date". In the lab the adherence is rebuilt whole (seconds); production
   would make it incremental by batch and re-evaluate only when `ctrl.rtc_carga` gets a row.

**Result on the lab (3,000 notes, 9,291 items, `--defect-rate 0.04`, seed 214).**

| Injected (manifest) | Notes | Detected as | Notes |
|---|---|---|---|
| `beneficio_ncm_inelegivel` | 30 | `ncm_inelegivel` | 30 |
| `cclasstrib_incoerente` | 23 | `cst_incompativel` | 23 |
| `tot_cbs_divergente`, `vbc_ibscbs_divergente` | 68 | — (totals, other tests) | 0 |
| none | 2,879 | — | 0 false positives |

Pipeline: rtc01 2.2 s (fetch + replay + land), rtc02 0.5 s (3,538 rows), dbt `tag:rtc` 6.8 s (28 nodes, 2 warns =
the injected anomalies). Checks: `rtc_reference_loaded`, `rtc_reference_age_days` (warn > 45 days: measures the
mirror's real cadence), `rtc_serving_parity`, `rtc_nfe_adherence_coverage`, `rtc_nfe_ncm_ineligible_pct`
(0.30% measured, warn > 1%).

**Consequences.**

- The seed `nfe_ref_classtrib` and `dm_nfe_tributacao` stayed as they were in this first change; the dimension moved
  to the official table in amendment 2.
- `fundamentacao_legal` carries the short legal reference (`Art. 138, § 1º`): the same ids the LC 214 RAG uses
  (ADR 0010), so a cClassTrib can be explained by its provision. Not wired yet.
- IS has its own cClassTrib list (29 classifications, 391 NCM rules, from 2027): the same model applies to
  `cclasstrib_is` when the generator emits IS items.
- The `Lake` classes are imported from `pipelines.rag.lc214.lake`; they are generic and should move to
  `pipelines/commons` when a third consumer appears.
- Open: how often the mirror follows the internal releases (the age check measures it); a Grafana row for the
  adherence (`ag_nfe_aderencia_rtc_mensal`) is not built yet.
- The same design is the proposal for a production DW (PoC outside this repository): official table as a governed,
  versioned dimension, point-in-time join with the items, a signal for the business rather than a verdict.

## Amendment 1 (2026-11-18) — contract v2: official reductions, treatments, rule `reducao_divergente`

**Context.** The adherence checked *which* classification an item used, not *how much* discount it took. The
official percentage lives in `PERCENTUAL_REDUCAO`, outside the v1 contract.

**Measured (release 1.6.1).** 492 rows = 164 cClassTrib x (CBS, IBSUF, IBSMun); values 0, 30, 40, 50, 60, 70, 80,
100. CBS and IBS can differ for the same classification (200025: CBS 100%, IBS 60%). Reference rates 2026: CBS 0.9%,
IBSUF 0.1%, IBSMun 0%. `TRATAMENTO_CLASSIFICACAO` (193) links each cClassTrib to one of 43 treatments
(`TRATAMENTO_TRIBUTARIO`: "Alíquota reduzida em 60%" + the JEXL expressions of the calculation).

**Decisions.**

1. **Contract v2** adds `PERCENTUAL_REDUCAO`, `TRATAMENTO_CLASSIFICACAO`, `TRATAMENTO_TRIBUTARIO`.
   `flyway_replay.CONTRACT_VERSION` enters the skip rule of both steps: rtc01 skips only when sha AND contract are
   unchanged (event `contract_changed` otherwise), rtc02 only when `(sha, contract_version)` is in `ctrl.rtc_carga`
   (unique index replaces the unique sha; `08_rtc.sql` migrates a v1 table in place). Without it, a new contract
   would wait for the Receita's next release. Manifests without the field read as v1.
2. **Long format** `silver.rtc_percentual_reducao` (cClassTrib x tributo x validity), not one column: the taxes
   differ and each has its own validity.
3. **Declared reduction without touching `silver.nfe_item`.** The item carries `pRedAliq` only for IBSUF; the CBS
   reduction is derived from the effective rate, `100 x (1 - pAliqEfet / pCBS)`. Parsing the other `gRed` groups
   would add columns to an incremental model with `on_schema_change='fail'` (full refresh of every lab).
   Tolerances: IBSUF 0.01 p.p.; CBS 1 p.p. (pAliqEfet rounded to 2 decimals: 0.005 / 0.9 = 0.56 p.p. worst case).
   IBSMun is not evaluated: a 0% reference rate has no reduction to measure.
4. **Rule 6 `reducao_divergente`**, after `ncm_inelegivel` (classification and NCM right, discount wrong). Generator
   defect `reducao_divergente`: eligible agro input, CST 200 / 200038, `pRedAliq` 30 instead of 60, values
   recalculated with 30% so the totals still reconcile.

**Result (7,000 notes in two batches, 22,038 items).**

| Injected | Notes | Detected as | Notes |
|---|---|---|---|
| `beneficio_ncm_inelegivel` | 64 | `ncm_inelegivel` | 64 |
| `cclasstrib_incoerente` | 63 | `cst_incompativel` | 63 |
| `reducao_divergente` | 27 | `reducao_divergente` | 27 |
| totals (`tot_cbs_*`, `vbc_ibscbs_*`) | 154 | — (other tests) | 0 |
| none | — | — | 0 false positives |

Max |declared − official| CBS among adherent items: 0.00 p.p. Upgrade v1 → v2 on a loaded lab: rtc01
`contract_changed` → landed, rtc02 17 tables / 4,266 rows, second run exit 99.

## Amendment 2 (2026-11-18) — `gold.dm_nfe_tributacao` from the official table

**Context.** The star's classification dimension still came from the 3-row seed (via a dbt snapshot): 3 of the
164 IBS/CBS classifications, "simplified" descriptions, one reduction column.

**Decisions.**

1. **Type 1, same key.** One row per `cst || cclasstrib` (the key `ft_nfe_item` already stores), attributes of the
   row valid today (else the most recent). Validity and history stay where they are answered: `silver.rtc_cclasstrib`
   + `ctrl.rtc_carga` (versions) and `gold.ft_nfe_item_aderencia_rtc` (point in time per item). An SCD2 dimension
   would change the key of the incremental fact (full refresh of `ft_nfe_item`) to answer a question the adherence
   fact already answers.
2. **Seed and snapshot removed** (`nfe_ref_classtrib`, `snap_nfe_ref_classtrib`): one source of truth. Their tables
   remain in existing labs until dropped by hand (`silver.nfe_ref_classtrib`, `silver.snap_nfe_ref_classtrib`).
3. **Columns kept for readers.** `tipo_tributacao` = the official treatment ("Alíquota reduzida em 60%", read by the
   Grafana NF-e board); `p_reducao_aliquota` = IBSUF reduction (the field the item declares as `pRedAliq`), plus
   `p_reducao_cbs` / `p_reducao_ibs_uf` / `p_reducao_ibs_mun`, `descricao_cst`, `tipo_aliquota`, `tem_lista_ncm`,
   `fundamentacao_legal`, `rtc_release`.
4. **Built by both DAGs** (tags `nfe` + `rtc`): `dag_rtc_ref` rebuilds it right after a new official version. A
   fresh clone where `dag_rtc_ref` has not run yet gets an empty dimension with the right columns (guard on the two
   silver relations), so `dag_nfe` does not fail; the fact's relationship test (warn) shows the gap.

**Result.** 164 rows, `sk_tributacao` unique; fact items by treatment: integral 11,689, reduced 60% 6,439, deferral
3,847, 63 without dimension (= the injected `cclasstrib_incoerente`, e.g. CST 000 with 200038). Empty-reference path:
0 rows, build green.

## Amendment 3 (2026-11-24) — the time of a version: freshness, validity, backfill, the RTC board

**Context.** The reference had row counts per version (`ctrl.rtc_carga`) and nothing about time. Three questions had
no answer: *how old is the table we use* (`rtc_reference_age_days` read `MAX(built_at)`, our build time: a rebuild
— `--force`, a contract bump, a fresh clone — reset it; right after a rebuild it read 0.007 days for a version the
mirror published 5 days before), *is anyone still asking the source* (a paused `dag_rtc_ref` would take 45 days to
show), and *what do the dates inside the data say* (validity, the Receita's own change log). The lab had also seen
one release only, so a version history could not be shown or tested.

**Measured (2026-11-24, both releases of the mirror replayed).**

| | 1.6.1 (`150cccbe414d`) | 1.7.2 (`f1eebd7ce315`) |
|---|---|---|
| Mirror commit | 2026-10-22 19:31 -03 | 2026-11-19 20:05 -03 |
| CHANGELOG entry for the release | none (its CHANGELOG stops at 1.6.0) | 2026-11-18 |
| Scripts / rows | 61 / 4,266 | 75 / 4,356 |
| `VERSAO_BASE_DADO` | 59 changes (V0001-V0059) | 73 (V0060-V0073 new; dates not in version order: V0066 2026-10-28, V0067 2026-09-23) |
| Latest `CLTR_DATA_ATUALIZACAO` | 2026-06-22 | 2026-10-08 (the whole table re-stamped 10-01 and 10-08) |
| Validity spans (table × start × end) | 30 | 29 |
| cClassTrib | 193 = 161 open from 2026-01-01 + 29 from 2027-01-01 + 3 with end = start | 202 = 170 + 29 + 3 |

1.6.1 → 1.7.2: cClassTrib, its legal basis and treatment +9; `PERCENTUAL_REDUCAO` +27; `TIPO_DFE_CLASSIFICACAO`
+14; `EXCECAO_NCM_APLICAVEL` −1 (a one-day exception removed); `CLASSIFICACAO_TRIBUTARIA` and `TIPO_DFE` change
columns (schema drift: recreated in either direction). The 3 classifications with end = start (220001-220003,
2026-01-01) were withdrawn before taking effect; the adherence join is inclusive, so an item issued on 2026-01-01
still finds them "vigente". On 1.7.2, 7 CSTs, the IS tax, 391 NCM rules and 29 cClassTrib start on 2027-01-01.

**Decisions.**

1. **Freshness from the source, not from us.** rtc01 records the mirror's commit date (`git log -1` in the checkout;
   only a checkout with its own `.git`, never an enclosing repository) and the CHANGELOG date of the release when it
   has one; both go to the build report, the manifest entry and `ctrl.rtc_carga` (`source_committed_at`,
   `release_date`). `rtc_reference_age_days` = days since `COALESCE(source_committed_at, built_at)` of the version
   in use (built_at only for versions loaded before this amendment). Two ages, two questions: the table's age
   (warn > 45 days) and the watch's age, `rtc_source_watch_freshness` (last `fetch_source` that finished success or
   skipped; warn 30 h, cap 54 h — same pattern as `lc214_source_watch_freshness`).
2. **The dates of the data, recorded at load.** rtc02 writes, in the load's transaction, `latest_row_update`
   (`MAX(*_DATA_ATUALIZACAO)`), `ctrl.rtc_carga_vigencia` (rows per table × start × end of validity, grouped by day,
   columns found by suffix so a new table with validity is profiled with no code change) and
   `ctrl.rtc_carga_migracao` (the `VERSAO_BASE_DADO` each version carried; per version, not "first seen", so a
   backfill or a reload never re-attributes a change). Both child tables cascade from `ctrl.rtc_carga`. Views
   `obs.v_rtc_carga` (in use, previous load, total rows), `obs.v_rtc_carga_tabela` (rows per table vs. the previous
   load) and `obs.v_rtc_vigencia` (validity of the version in use, evaluated TODAY: a 2027 row becomes "in force" on
   that day with no new load). Checks `rtc_reference_profile_recorded` (the version in use has its profile: a
   version loaded before this amendment reads 0 until reloaded) and `rtc_cclasstrib_one_day_validity` (≤ 3, the
   baseline above).
3. **Skip rule: the version IN USE, not "a version ever loaded".** rtc02 loads unless the manifest's current version
   is the latest row of `ctrl.rtc_carga`; a version loaded again replaces its row (event `version_reloaded`). Without
   it, the head would be skipped after a backfill (it was loaded before) and `ref_rtc` would stay on the old table.
4. **Backfill of an older release.** rtc01 `--sha <40 hex>` (DAG param `source_sha`, pattern-validated; `make
   rtc-backfill SHA=...`) builds that commit and makes it current; the next normal run moves forward to the head. A
   backfill run goes through load, bridge, dbt and checks, but does NOT publish `datalabs://gold/rtc`
   (`not_backfill`, a ShortCircuitOperator with `ignore_downstream_trigger_rules=False`: only `publish_rtc` is
   skipped, `end` keeps its rule). Explaining the old table would regenerate the explanations twice (old facts, then
   the head's again).
5. **RTC board** (`datalabs-rtc`, 5 rows by lane: freshness [observability], versions and collections, size [data],
   validity, tests/checks/execution [quality]). It reads only DDL objects (`obs.v_rtc_*`, `ctrl.rtc_*`, `audit.*`,
   `elementary.*`) and the Postgres catalog (`pg_class` + `pg_stat_user_tables` + `pg_total_relation_size` for the
   size of every RTC relation, whoever created it), never `ref_rtc` or the RTC dbt models: it works on a fresh clone
   and in the CI dashboard SQL test, where the RTC pipeline does not run. dbt tests are selected by the domain tag
   (tests inherit their model's tags: 35 on 1.7.2).

**Result (local Postgres 16 + pgvector, dbt + Elementary, NF-e batch of the CI; Airflow 3.3.2 `dag.test`).**
Backfill 1.6.1 then head: 2 rows in `ctrl.rtc_carga`, age 33.1 → 5.1 days, 30/29 spans, 59/73 changes, 14 changes
attributed to 1.7.2; dbt `tag:rtc` 46 pass + 2 warn on both versions; checks green (one-day validity = 3). Backfill
again, then head: `version_reloaded` both ways, still 2 rows. DAG: backfill run `publish_rtc` skipped, head run
success. Second head run: fetch, load and bridge exit 99. Upgrade path (a version loaded before the amendment):
`rtc_reference_profile_recorded` warns until a `force` run. 37 board queries pass as `grafana_ro`.
