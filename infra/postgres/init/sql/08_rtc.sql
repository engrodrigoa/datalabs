-- RTC reference tables (ADR 0019): the official CST / cClassTrib / NCM tables of the Receita Federal tax calculator
-- (github.com/ReceitaFederal/calculadora-rtc-regime-regular), rebuilt by rtc01_fetch and loaded by rtc02_load.
--
-- ref_rtc.<table>   one table per calculator table the pipeline reads, lowercase, columns as in the source (raw:
--                   dates stay text 'YYYY-MM-DD', flags stay 0/1). Owned by rtc02_load, which replaces their content
--                   in one transaction per version; typing and business names live in dbt (stg_rtc__*).
-- ctrl.rtc_carga    one row per version loaded: the lineage of every reference row (which release, which git sha).

CREATE SCHEMA IF NOT EXISTS ref_rtc;

CREATE TABLE IF NOT EXISTS ctrl.rtc_carga (
    carga_id          bigserial PRIMARY KEY,
    sha               text NOT NULL,                -- git commit of the mirror that was built
    contract_version  int  NOT NULL DEFAULT 1,      -- flyway_replay.CONTRACT_VERSION: which tables were exported
    release           text,                         -- pom.xml <version> (e.g. 1.6.1)
    database_version  text,                         -- last migration recorded by the scripts (e.g. V0059)
    source_repo       text NOT NULL,
    built_at          timestamptz,                  -- rtc01 (replay of the Flyway scripts)
    loaded_at         timestamptz NOT NULL DEFAULT now(),
    row_counts        jsonb NOT NULL,               -- {"CLASSIFICACAO_TRIBUTARIA": 193, ...}
    schema_changes    jsonb NOT NULL DEFAULT '[]'::jsonb,  -- tables recreated because their columns changed
    step_run_id       uuid                          -- -> audit.pipeline_step_runs
);

-- contract v2 (2026-11): a version is (sha, contract_version); databases created with v1 are migrated in place
ALTER TABLE ctrl.rtc_carga ADD COLUMN IF NOT EXISTS contract_version int NOT NULL DEFAULT 1;
ALTER TABLE ctrl.rtc_carga DROP CONSTRAINT IF EXISTS rtc_carga_sha_key;
CREATE UNIQUE INDEX IF NOT EXISTS ux_rtc_carga_sha_contract ON ctrl.rtc_carga (sha, contract_version);
CREATE INDEX IF NOT EXISTS ix_rtc_carga_loaded_at ON ctrl.rtc_carga (loaded_at DESC);

COMMENT ON TABLE ctrl.rtc_carga IS
    'One row per RTC reference version loaded into ref_rtc (ADR 0019). The latest row is the version in use.';

-- ============================================================================================================
-- ADR 0019 amendment 3 (2026-11-24): the time of a version, recorded at load (rtc02, same transaction)
-- ============================================================================================================
-- Freshness is measured from when the SOURCE published a version, not from when we built it: built_at resets on
-- every rebuild (--force, contract bump, fresh clone) and would hide a mirror that stopped following the Receita.
ALTER TABLE ctrl.rtc_carga ADD COLUMN IF NOT EXISTS source_committed_at timestamptz;  -- mirror commit (rtc01, git)
ALTER TABLE ctrl.rtc_carga ADD COLUMN IF NOT EXISTS release_date        date;         -- CHANGELOG date, when present
ALTER TABLE ctrl.rtc_carga ADD COLUMN IF NOT EXISTS latest_row_update   date;         -- MAX(*_DATA_ATUALIZACAO)

-- The dates of the data itself: rows per (table, start, end of validity). A few rows per table and version.
CREATE TABLE IF NOT EXISTS ctrl.rtc_carga_vigencia (
    carga_id    bigint  NOT NULL REFERENCES ctrl.rtc_carga (carga_id) ON DELETE CASCADE,
    table_name  text    NOT NULL,                   -- source name, as the keys of rtc_carga.row_counts
    valid_from  date,                               -- *_INICIO_VIGENCIA
    valid_to    date,                               -- *_FIM_VIGENCIA (NULL = open-ended)
    row_count   integer NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_rtc_carga_vigencia ON ctrl.rtc_carga_vigencia (carga_id, table_name);

-- The Receita's own change log of the tables (VERSAO_BASE_DADO), as each version carried it. Kept per version
-- (not "first seen"), so a backfill or a reload never re-attributes a change: what a release brought = its
-- versions minus the previous load's.
CREATE TABLE IF NOT EXISTS ctrl.rtc_carga_migracao (
    carga_id     bigint NOT NULL REFERENCES ctrl.rtc_carga (carga_id) ON DELETE CASCADE,
    version      text   NOT NULL,                   -- VRBD_VERSAO_BASE_DADO ('V0073')
    applied_on   date,                              -- VRBD_DATA: the date the source gives the change
    description  text,                              -- VRBD_DESCRICAO
    PRIMARY KEY (carga_id, version)
);

COMMENT ON TABLE ctrl.rtc_carga_vigencia IS
    'Rows per validity span of each RTC table, per version loaded (ADR 0019 amendment 3, rtc02_load).';
COMMENT ON TABLE ctrl.rtc_carga_migracao IS
    'VERSAO_BASE_DADO of each RTC version loaded: the Receita''s own change log (ADR 0019 amendment 3).';

-- ---------------------------------------------------------------------------------------- views for Grafana
-- The pipeline rows of the RTC board (1-5) read only DDL objects (these views, ctrl.*, audit.*, elementary.*, the
-- catalog), never ref_rtc (created by rtc02) nor the dbt models: they work on a fresh clone and in the CI dashboard
-- SQL test. Row 6 (Aderência, analytics) reads gold.ag_nfe_aderencia_rtc_mensal, a product of the pipeline that only
-- exists after rtc01/rtc02 + dbt tag:rtc: listed as LAB_ONLY in tests/test_dashboards_sql.py (skipped where absent).

-- One row per version loaded. in_use = the version ref_rtc holds now (latest load); previous = the load before.
CREATE OR REPLACE VIEW obs.v_rtc_carga AS
SELECT c.carga_id, c.release, c.database_version, c.sha, c.contract_version, c.release_date,
       c.source_committed_at, c.built_at, c.loaded_at, c.latest_row_update,
       COALESCE(c.source_committed_at, c.built_at)                                   AS published_at,
       (SELECT SUM(t.value::bigint) FROM jsonb_each_text(c.row_counts) t)            AS total_rows,
       (c.row_counts ->> 'CLASSIFICACAO_TRIBUTARIA')::bigint                         AS cclasstrib_rows,
       jsonb_array_length(c.schema_changes)                                          AS tables_recreated,
       ROW_NUMBER() OVER (ORDER BY c.loaded_at DESC, c.carga_id DESC) = 1            AS in_use,
       LAG(c.carga_id) OVER (ORDER BY c.loaded_at, c.carga_id)                       AS previous_carga_id,
       c.step_run_id
FROM ctrl.rtc_carga c;

-- Rows per table and version, next to the previous load's (what a release changed, table by table).
CREATE OR REPLACE VIEW obs.v_rtc_carga_tabela AS
SELECT v.carga_id, v.release, v.database_version, v.in_use, v.published_at, t.key AS table_name,
       t.value::bigint AS row_count, (p.row_counts ->> t.key)::bigint AS previous_row_count
FROM obs.v_rtc_carga v
JOIN ctrl.rtc_carga c ON c.carga_id = v.carga_id
CROSS JOIN LATERAL jsonb_each_text(c.row_counts) t
LEFT JOIN ctrl.rtc_carga p ON p.carga_id = v.previous_carga_id;

-- Validity of the version in use, evaluated TODAY (a row that starts next year is "future" until that day, with no
-- new load). one_day_or_less = valid_to <= valid_from: withdrawn before or on the day it starts.
CREATE OR REPLACE VIEW obs.v_rtc_vigencia AS
SELECT g.table_name,
       SUM(g.row_count)                                                              AS row_count,
       COALESCE(SUM(g.row_count) FILTER (WHERE g.valid_from <= current_date
                                           AND (g.valid_to IS NULL OR g.valid_to >= current_date)), 0) AS in_force,
       COALESCE(SUM(g.row_count) FILTER (WHERE g.valid_from > current_date), 0)       AS future,
       COALESCE(SUM(g.row_count) FILTER (WHERE g.valid_to < current_date), 0)         AS ended,
       COALESCE(SUM(g.row_count) FILTER (WHERE g.valid_to <= g.valid_from), 0)        AS one_day_or_less,
       MIN(g.valid_from)                                                             AS first_start,
       MAX(g.valid_from)                                                             AS last_start,
       MIN(g.valid_from) FILTER (WHERE g.valid_from > current_date)                  AS next_start
FROM ctrl.rtc_carga_vigencia g
WHERE g.carga_id = (SELECT carga_id FROM ctrl.rtc_carga ORDER BY loaded_at DESC, carga_id DESC LIMIT 1)
GROUP BY g.table_name;
