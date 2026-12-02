"""Rebuild the Receita Federal calculator database (SQLite) from its Flyway scripts, without Java.

The calculator (github.com/ReceitaFederal/calculadora-rtc-regime-regular, MIT) ships its reference tables as
Flyway migrations for SQLite: one baseline (B0001, ~2 MB of INSERTs) plus one V<n> script per change of the
official tables ("nova tabela cClassTrib 15/04/2026", "ajustes de vigência"...). The official build is
`mvnw flyway:migrate`; this module replays the same scripts with Python's sqlite3, following the two Flyway
behaviours the scripts depend on (measured on the 1.6.1 release, 2026-11-17: 61 scripts, 0.7 s, 0 FK violations):

    1. each V<n> runs in its own transaction: several scripts use `PRAGMA defer_foreign_keys = ON`, which only
       works inside a transaction (without it V0011 fails with "FOREIGN KEY constraint failed");
    2. a script that contains `PRAGMA foreign_keys` runs OUTSIDE a transaction (flyway.mixed=true): the pragma is a
       no-op inside one (without it V0044 fails with "Cannot add a REFERENCES column with non-NULL default").

beforeMigrate runs first, then B0001 (both outside a transaction, they toggle PRAGMA foreign_keys), the V<n>
scripts in numeric order (V10 after V9, not after V1), and afterMigrate last.

Pure functions only: no network, no lake. rtc01_fetch.py does the side effects.
"""
from __future__ import annotations

import re
import sqlite3
from collections.abc import Iterable
from pathlib import Path

_V_RE = re.compile(r"^V(\d+)__.+\.sql$", re.IGNORECASE)
_FK_PRAGMA_RE = re.compile(r"pragma\s+foreign_keys", re.IGNORECASE)
_CHANGELOG_RE = re.compile(r"^##\s*\[([^\]]+)\]\s*-\s*(\d{4}-\d{2}-\d{2})", re.MULTILINE)

# What the pipeline needs from the calculator database, and the floor below which a release is not trusted.
# Floors are ~70% of what the 1.6.1 release has (measured 2026-11-17), so a legitimate cleanup passes and a
# truncated or emptied table does not.
CONTRACT_MIN_ROWS = {
    "SITUACAO_TRIBUTARIA": 15,           # 25
    "TRIBUTO": 4,                        # 4: IS, CBS, IBSUF, IBSMun
    "TRIBUTO_SITUACAO_TRIBUTARIA": 40,   # 61
    "CLASSIFICACAO_TRIBUTARIA": 130,     # 193
    "FUNDAMENTACAO_LEGAL": 130,          # 193
    "FUNDAMENTACAO_CLASSIFICACAO": 130,  # 193
    "ANEXO": 500,                        # 821
    "NCM_APLICAVEL": 900,                # 1,372
    "EXCECAO_NCM_APLICAVEL": 0,          # 76 (may legitimately be empty)
    "NBS_APLICAVEL": 0,                  # 118
    "EXCECAO_NBS_APLICAVEL": 0,          # 0
    "TIPO_DFE": 10,                      # 18
    "TIPO_DFE_CLASSIFICACAO": 250,       # 405
    "VERSAO_BASE_DADO": 1,               # 59
    # contract v2: official reductions and treatments (dm_nfe_tributacao, rule reducao_divergente)
    "PERCENTUAL_REDUCAO": 340,           # 492 = 164 cClassTrib x (CBS, IBSUF, IBSMun)
    "TRATAMENTO_CLASSIFICACAO": 130,     # 193
    "TRATAMENTO_TRIBUTARIO": 30,         # 43
}
EXPORT_TABLES = tuple(CONTRACT_MIN_ROWS)
# Bump when EXPORT_TABLES or the floors change: rtc01 and rtc02 skip only when BOTH the source sha and this version
# are unchanged, so a new contract reloads the current release without waiting for the Receita to publish another
# one (same idea as LC 214's PARSER_VERSION).
CONTRACT_VERSION = 2


class ReplayError(Exception):
    """A script that failed, with its name (the event says which migration broke)."""

    def __init__(self, script: str, cause: Exception):
        super().__init__(f"{script}: {type(cause).__name__}: {cause}")
        self.script = script


def migration_number(name: str) -> int | None:
    m = _V_RE.match(name)
    return int(m.group(1)) if m else None


def ordered_scripts(names: Iterable[str]) -> list[str]:
    """beforeMigrate, B0001*, V<n> by number, afterMigrate. Anything else is ignored (README, .conf)."""
    names = list(names)
    before = [n for n in names if n.lower() == "beforemigrate.sql"]
    baseline = sorted(n for n in names if re.match(r"^B\d+__.+\.sql$", n, re.IGNORECASE))
    versioned = sorted((n for n in names if migration_number(n) is not None), key=migration_number)
    after = [n for n in names if n.lower() == "aftermigrate.sql"]
    return before + baseline + versioned + after


def runs_in_transaction(name: str, sql: str) -> bool:
    if migration_number(name) is None:          # callbacks and the baseline
        return False
    return not _FK_PRAGMA_RE.search(sql)


def replay(scripts: dict[str, str], db_path: str | Path) -> int:
    """Apply `scripts` ({file name: SQL}) to a NEW SQLite file. Returns how many scripts ran."""
    db_path = Path(db_path)
    db_path.unlink(missing_ok=True)
    con = sqlite3.connect(db_path)
    con.isolation_level = None                  # we decide where transactions start and end
    try:
        order = ordered_scripts(scripts)
        for name in order:
            sql = scripts[name]
            try:
                if runs_in_transaction(name, sql):
                    con.executescript("BEGIN;\n" + sql + "\nCOMMIT;")
                else:
                    con.executescript(sql)
            except sqlite3.Error as exc:
                if con.in_transaction:
                    con.execute("ROLLBACK")
                raise ReplayError(name, exc) from exc
        return len(order)
    finally:
        con.close()


def read_scripts(sql_dir: str | Path) -> dict[str, str]:
    """All *.sql under flyway/sql (criacao/ and manutencao/), keyed by file name (names are unique in the repo)."""
    out: dict[str, str] = {}
    for p in sorted(Path(sql_dir).rglob("*.sql")):
        if p.name in out:
            raise ValueError(f"duplicate script name {p.name!r}: {p}")
        out[p.name] = p.read_text(encoding="utf-8")
    return out


def table_counts(con: sqlite3.Connection, tables: Iterable[str] = EXPORT_TABLES) -> dict[str, int | None]:
    existing = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    return {t: (con.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0] if t in existing else None) for t in tables}


def contract_violations(con: sqlite3.Connection) -> list[str]:
    """Everything wrong with a rebuilt database, not only the first problem."""
    problems = []
    for table, n in table_counts(con, CONTRACT_MIN_ROWS).items():
        floor = CONTRACT_MIN_ROWS[table]
        if n is None:
            problems.append(f"table_missing: {table}")
        elif n < floor:
            problems.append(f"too_few_rows: {table} {n} < {floor}")
    fk = con.execute("PRAGMA foreign_key_check").fetchall()
    if fk:
        problems.append(f"foreign_key_violations: {len(fk)}")
    return problems


def overlapping_vigencias(con: sqlite3.Connection) -> list[tuple]:
    """cClassTrib rows that overlap in time for the same tax group (IBS/CBS vs IS) and code.

    The same code exists once for IBS/CBS and once for IS (e.g. 000001), so the natural key is
    (tax group, cClassTrib, start of validity), never the code alone. Overlaps inside one group would make a
    point-in-time join ambiguous: reported (event), not fatal, because the source is authoritative.
    """
    return con.execute("""
        WITH c AS (
            SELECT ct.CLTR_ID, ct.CLTR_CD, ct.CLTR_INICIO_VIGENCIA AS ini, COALESCE(ct.CLTR_FIM_VIGENCIA, '9999-12-31') AS fim,
                   CASE WHEN EXISTS (SELECT 1 FROM TRIBUTO_SITUACAO_TRIBUTARIA ts JOIN TRIBUTO t ON t.TBTO_ID = ts.TRST_TBTO_ID
                                     WHERE ts.TRST_SITR_ID = ct.CLTR_SITR_ID AND t.TBTO_SIGLA = 'IS')
                        THEN 'IS' ELSE 'IBSCBS' END AS grupo
            FROM CLASSIFICACAO_TRIBUTARIA ct)
        SELECT a.grupo, a.CLTR_CD, a.CLTR_ID, b.CLTR_ID
        FROM c a JOIN c b ON a.grupo = b.grupo AND a.CLTR_CD = b.CLTR_CD AND a.CLTR_ID < b.CLTR_ID
                         AND a.ini <= b.fim AND b.ini <= a.fim
        ORDER BY 1, 2""").fetchall()


def database_version(con: sqlite3.Connection) -> str | None:
    """Last migration recorded by the scripts themselves (e.g. 'V0059'), independent of the git sha."""
    row = con.execute("SELECT VRBD_VERSAO_BASE_DADO FROM VERSAO_BASE_DADO ORDER BY VRBD_ID DESC LIMIT 1").fetchone()
    return row[0] if row else None


def release_version(pom_xml: str) -> str | None:
    """The project's own <version> in pom.xml (the one after </parent>, not Spring Boot's)."""
    body = pom_xml.split("</parent>", 1)[-1]
    m = re.search(r"<version>\s*([^<\s]+)\s*</version>", body)
    return m.group(1) if m else None


def release_date(changelog_md: str, release: str | None) -> str | None:
    """Date the Receita gives `release` in CHANGELOG.md ('## [1.7.2] - 2026-11-18'); None without an entry.

    Not always there: the 1.6.1 commit (2026-10-22) ships a CHANGELOG that stops at 1.6.0 (measured 2026-11-24).
    The mirror's commit date is what freshness is measured from; this is what the Receita says, kept next to it.
    """
    if not release:
        return None
    return next((d for v, d in _CHANGELOG_RE.findall(changelog_md) if v.strip() == release), None)


# --------------------------------------------------------------------------- the dates of the data itself
# A version is not only its row counts: the tables carry their own time. Recorded per version by rtc02_load
# (ctrl.rtc_carga_vigencia / ctrl.rtc_carga_migracao), so the RTC board can answer "valid today?", "what starts
# next?" and "what did this release bring?" without reading ref_rtc (current version only, created by rtc02).
def _columns(con: sqlite3.Connection, table: str) -> list[str]:
    return [r[1] for r in con.execute(f'PRAGMA table_info("{table}")')]


def _day(value) -> str | None:
    """'2026-11-09 00:00:00' / '2026-11-09' -> '2026-11-09' (the source mixes both)."""
    return str(value)[:10] if value not in (None, "") else None


def validity_spans(con: sqlite3.Connection, tables: Iterable[str] = EXPORT_TABLES) -> list[tuple]:
    """(table, valid_from, valid_to, rows) for every table with a *_INICIO_VIGENCIA column.

    Grouped by the (start, end) pair: a few rows per table (1.7.2: cClassTrib 2026-01-01 open 170, 2027-01-01 open
    29, 2026-01-01 -> 2026-01-01 3). valid_to None = open-ended. Columns found by suffix, so a release that adds
    validity to another table is profiled with no code change.
    """
    existing = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    out = []
    for table in tables:
        if table not in existing:
            continue
        cols = _columns(con, table)
        start = next((c for c in cols if c.upper().endswith("_INICIO_VIGENCIA")), None)
        if not start:
            continue
        end = next((c for c in cols if c.upper().endswith("_FIM_VIGENCIA")), None)
        # grouped by the DAY: '2026-01-01' and '2026-01-01 00:00:00' are one span ('' reads as open-ended)
        end_sql = f"NULLIF(substr(\"{end}\", 1, 10), '')" if end else "NULL"
        rows = con.execute(f"SELECT NULLIF(substr(\"{start}\", 1, 10), ''), {end_sql}, COUNT(*) FROM \"{table}\" "
                           "GROUP BY 1, 2 ORDER BY 1, 2")
        out += [(table, a, b, n) for a, b, n in rows]
    return out


def migrations(con: sqlite3.Connection) -> list[tuple]:
    """(version, applied_on, description) of every change the Receita recorded in VERSAO_BASE_DADO.

    applied_on is the date the source gives the change, not its order: V0066 is dated 2026-10-28 and V0067
    2026-09-23 (1.7.2). None when the script stamped the replay's own clock (V0008-V0012), and when the columns
    are missing (older layouts, test fixtures).
    """
    cols = {c.upper(): c for c in _columns(con, "VERSAO_BASE_DADO")}
    if "VRBD_VERSAO_BASE_DADO" not in cols:
        return []
    date_sql = f'"{cols["VRBD_DATA"]}"' if "VRBD_DATA" in cols else "NULL"
    desc_sql = f'"{cols["VRBD_DESCRICAO"]}"' if "VRBD_DESCRICAO" in cols else "NULL"
    rows = con.execute(f'SELECT "{cols["VRBD_VERSAO_BASE_DADO"]}", {date_sql}, {desc_sql} FROM VERSAO_BASE_DADO '
                       f'WHERE "{cols["VRBD_VERSAO_BASE_DADO"]}" IS NOT NULL ORDER BY "{cols["VRBD_VERSAO_BASE_DADO"]}"')
    seen, out = set(), []
    for version, applied, desc in rows:
        if version not in seen:                  # one row per version (the key of ctrl.rtc_carga_migracao)
            seen.add(version)
            out.append((version, None if _replay_stamp(applied) else _day(applied), desc))
    return out


def _replay_stamp(value) -> bool:
    """A date written by the replay, not by the Receita: V0008-V0012 insert VRBD_DATA = datetime('now') (measured
    2026-11-24), so they carry the build's clock. The source's own dates are a day ('2026-11-09') or midnight."""
    text = str(value or "")
    return len(text) > 10 and text[11:19] not in ("", "00:00:00")


def latest_row_update(con: sqlite3.Connection, tables: Iterable[str] = EXPORT_TABLES) -> str | None:
    """Latest of the source's own per-row stamps (*_DATA_ATUALIZACAO; today only CLASSIFICACAO_TRIBUTARIA).

    1.6.1: 2026-06-22; 1.7.2: 2026-10-08 (the whole table re-stamped on 2026-10-01 and 2026-10-08).
    """
    existing = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    stamps = []
    for table in tables:
        if table not in existing:
            continue
        for col in (c for c in _columns(con, table) if c.upper().endswith("_DATA_ATUALIZACAO")):
            stamps.append(_day(con.execute(f'SELECT MAX("{col}") FROM "{table}"').fetchone()[0]))
    return max((s for s in stamps if s), default=None)
