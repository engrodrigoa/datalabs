"""RTC reference pipeline (ADR 0019): Flyway replay rules, source contract, rtc01 version watch, rtc02 helpers."""
import json
import sqlite3
from pathlib import Path

import pytest

from pipelines.rag.lc214.lake import LocalLake
from pipelines.rtc import flyway_replay as fr
from pipelines.rtc import rtc01_fetch as rtc01
from pipelines.rtc import rtc02_load as rtc02

# --------------------------------------------------------------------------- a miniature of the real scripts
BEFORE = "PRAGMA foreign_keys = ON;"
B0001 = """
PRAGMA foreign_keys = OFF;
CREATE TABLE TRIBUTO (TBTO_ID INTEGER PRIMARY KEY, TBTO_SIGLA TEXT NOT NULL);
CREATE TABLE SITUACAO_TRIBUTARIA (SITR_ID INTEGER PRIMARY KEY, SITR_CD TEXT NOT NULL);
CREATE TABLE TRIBUTO_SITUACAO_TRIBUTARIA (TRST_ID INTEGER PRIMARY KEY,
    TRST_SITR_ID INTEGER NOT NULL REFERENCES SITUACAO_TRIBUTARIA(SITR_ID),
    TRST_TBTO_ID INTEGER NOT NULL REFERENCES TRIBUTO(TBTO_ID));
CREATE TABLE CLASSIFICACAO_TRIBUTARIA (CLTR_ID INTEGER PRIMARY KEY, CLTR_CD TEXT NOT NULL,
    CLTR_SITR_ID INTEGER NOT NULL REFERENCES SITUACAO_TRIBUTARIA(SITR_ID),
    CLTR_INICIO_VIGENCIA TEXT NOT NULL, CLTR_FIM_VIGENCIA TEXT);
CREATE TABLE VERSAO_BASE_DADO (VRBD_ID INTEGER PRIMARY KEY, VRBD_VERSAO_BASE_DADO TEXT);
INSERT INTO TRIBUTO VALUES (1, 'IS'), (2, 'CBS');
INSERT INTO SITUACAO_TRIBUTARIA VALUES (1, '000'), (2, '000');
INSERT INTO TRIBUTO_SITUACAO_TRIBUTARIA VALUES (1, 1, 2), (2, 2, 1);
INSERT INTO CLASSIFICACAO_TRIBUTARIA VALUES (1, '000001', 1, '2026-01-01', NULL), (2, '000001', 2, '2027-01-01', NULL);
PRAGMA foreign_keys = ON;
"""
# Needs a transaction: the child row is inserted before its parent, legal only with deferred FK checks (as V0011).
V2_DEFERRED = """
PRAGMA defer_foreign_keys = ON;
INSERT INTO CLASSIFICACAO_TRIBUTARIA VALUES (3, '200038', 3, '2026-01-01', NULL);
INSERT INTO SITUACAO_TRIBUTARIA VALUES (3, '200');
INSERT INTO TRIBUTO_SITUACAO_TRIBUTARIA VALUES (3, 3, 2);
INSERT INTO VERSAO_BASE_DADO VALUES (2, 'V0002');
"""
# Must run OUTSIDE a transaction: a REFERENCES column with a default is only accepted with foreign_keys OFF (as V0044).
V10_FK_PRAGMA = """
PRAGMA foreign_keys = OFF;
ALTER TABLE CLASSIFICACAO_TRIBUTARIA ADD COLUMN CLTR_GRUPO INTEGER NOT NULL DEFAULT 1 REFERENCES TRIBUTO(TBTO_ID);
PRAGMA foreign_keys = ON;
INSERT INTO VERSAO_BASE_DADO VALUES (10, 'V0010');
"""
AFTER = "PRAGMA optimize;"


def scripts():
    return {"beforeMigrate.sql": BEFORE, "B0001__base.sql": B0001, "V0010__fk_pragma.sql": V10_FK_PRAGMA,
            "V0002__deferred.sql": V2_DEFERRED, "afterMigrate.sql": AFTER, "README.sql": "SELECT 1;"}


def test_ordered_scripts_numeric_order_and_callbacks():
    assert fr.ordered_scripts(scripts()) == [
        "beforeMigrate.sql", "B0001__base.sql", "V0002__deferred.sql", "V0010__fk_pragma.sql", "afterMigrate.sql"]


def test_transaction_rule_follows_flyway():
    assert fr.runs_in_transaction("V0002__deferred.sql", V2_DEFERRED)
    assert not fr.runs_in_transaction("V0010__fk_pragma.sql", V10_FK_PRAGMA)
    assert not fr.runs_in_transaction("B0001__base.sql", B0001)
    assert not fr.runs_in_transaction("beforeMigrate.sql", BEFORE)


def test_replay_applies_both_flyway_behaviours(tmp_path):
    db = tmp_path / "rtc.db"
    assert fr.replay(scripts(), db) == 5
    con = sqlite3.connect(db)
    assert con.execute("SELECT COUNT(*) FROM CLASSIFICACAO_TRIBUTARIA").fetchone()[0] == 3
    assert fr.database_version(con) == "V0010"
    assert con.execute("PRAGMA foreign_key_check").fetchall() == []


def test_replay_names_the_failing_script(tmp_path):
    bad = scripts() | {"V0003__broken.sql": "INSERT INTO NOPE VALUES (1);"}
    with pytest.raises(fr.ReplayError) as exc:
        fr.replay(bad, tmp_path / "rtc.db")
    assert exc.value.script == "V0003__broken.sql"


def test_same_code_in_two_tax_groups_is_not_an_overlap(tmp_path):
    db = tmp_path / "rtc.db"
    fr.replay(scripts(), db)
    con = sqlite3.connect(db)
    assert fr.overlapping_vigencias(con) == []          # 000001 for CBS and for IS: different groups
    con.execute("INSERT INTO CLASSIFICACAO_TRIBUTARIA VALUES (4, '000001', 1, '2026-06-01', NULL, 1)")
    assert fr.overlapping_vigencias(con) == [("IBSCBS", "000001", 1, 4)]


def test_contract_lists_every_problem(tmp_path):
    db = tmp_path / "rtc.db"
    fr.replay(scripts(), db)
    problems = fr.contract_violations(sqlite3.connect(db))
    assert "table_missing: NCM_APLICAVEL" in problems
    assert any(p.startswith("too_few_rows: CLASSIFICACAO_TRIBUTARIA 3 <") for p in problems)


def test_release_version_skips_the_parent_version():
    pom = ("<project><parent><artifactId>spring-boot-starter-parent</artifactId><version>3.5.16</version></parent>"
           "<artifactId>calculadora</artifactId><version>1.6.1</version></project>")
    assert fr.release_version(pom) == "1.6.1"


# --------------------------------------------------------------------------- rtc01: the version watch
def fake_fetch(_sha, dest, _repo):
    sql = Path(dest) / "flyway" / "sql"
    (sql / "criacao").mkdir(parents=True)
    (sql / "manutencao").mkdir()
    for name, body in scripts().items():
        folder = "manutencao" if name.startswith("V") else "criacao"
        (sql / folder / name).write_text(body, encoding="utf-8")
    (Path(dest) / "pom.xml").write_text("<project><version>9.9.9</version></project>", encoding="utf-8")
    return Path(dest)


def test_rtc01_rejects_a_release_that_breaks_the_contract(tmp_path):
    lake = LocalLake(str(tmp_path / "lake"))
    with pytest.raises(rtc01.SourceError) as exc:
        rtc01.run(lake, sha_of=lambda *_: "a" * 40, fetch=fake_fetch)
    assert exc.value.event == "source_contract_failed"
    assert not lake.exists(rtc01.k_manifest())          # nothing landed, manifest untouched


def test_rtc01_lands_then_skips_the_same_sha(tmp_path, monkeypatch):
    monkeypatch.setattr(fr, "CONTRACT_MIN_ROWS", {"CLASSIFICACAO_TRIBUTARIA": 1, "VERSAO_BASE_DADO": 1})
    lake = LocalLake(str(tmp_path / "lake"))
    sha = "b" * 40
    assert rtc01.run(lake, sha_of=lambda *_: sha, fetch=fake_fetch) == rtc01.EXIT_OK
    manifest = lake.get_json(rtc01.k_manifest())
    assert manifest["current"]["sha"] == sha and manifest["current"]["release"] == "9.9.9"
    assert manifest["current"]["database_version"] == "V0010"
    assert lake.exists(rtc01.k_db(sha))
    report = lake.get_json(rtc01.k_report(sha))
    assert report["row_counts"]["CLASSIFICACAO_TRIBUTARIA"] == 3
    # same sha again: nothing to do
    assert rtc01.run(lake, sha_of=lambda *_: sha, fetch=fake_fetch) == rtc01.EXIT_SKIPPED
    # a new sha becomes current and keeps the previous one
    assert rtc01.run(lake, sha_of=lambda *_: "c" * 40, fetch=fake_fetch) == rtc01.EXIT_OK
    manifest = lake.get_json(rtc01.k_manifest())
    assert manifest["previous"]["sha"] == sha and len(manifest["versions"]) == 2


def test_rtc01_missing_flyway_dir_is_a_layout_change(tmp_path):
    lake = LocalLake(str(tmp_path / "lake"))

    def empty_fetch(_sha, dest, _repo):
        Path(dest).mkdir(parents=True)
        return Path(dest)

    with pytest.raises(rtc01.SourceError) as exc:
        rtc01.run(lake, sha_of=lambda *_: "d" * 40, fetch=empty_fetch)
    assert exc.value.event == "source_layout_changed"


# --------------------------------------------------------------------------- rtc02: pure helpers
@pytest.mark.parametrize("decl,expected", [("INTEGER", "bigint"), ("TEXT", "text"), ("", "text"),
                                           ("NUMERIC(15,2)", "numeric"), ("REAL", "double precision")])
def test_pg_type(decl, expected):
    assert rtc02.pg_type(decl) == expected


def test_table_csv_keeps_nulls_and_leading_zeros(tmp_path):
    con = sqlite3.connect(tmp_path / "t.db")
    con.execute("CREATE TABLE T (A TEXT, B INTEGER, C TEXT)")
    con.execute("INSERT INTO T VALUES ('000001', 7, NULL), ('', NULL, 'x')")
    cols = [c for c, _ in rtc02.source_columns(con, "T")]
    assert cols == ["a", "b", "c"]
    buf, n = rtc02.table_csv(con, "T", cols)
    assert n == 2
    lines = buf.getvalue().splitlines()
    assert lines[0] == "a,b,c"
    assert lines[1] == "000001,7,"                      # NULL -> unquoted empty (COPY reads NULL)
    assert lines[2] == '"",,x'                          # empty string stays an empty string


def test_create_sql_lowercases_and_quotes():
    assert rtc02.create_sql("NCM_APLICAVEL", [("ncma_id", "bigint"), ("ncma_ncm_cd", "text")]) == \
        'CREATE TABLE ref_rtc."ncm_aplicavel" ("ncma_id" bigint, "ncma_ncm_cd" text)'


def test_export_tables_are_the_contract():
    assert set(fr.EXPORT_TABLES) == set(fr.CONTRACT_MIN_ROWS)
    assert json.dumps(fr.EXPORT_TABLES)                 # serialisable (stored in reports)


def test_rtc01_contract_bump_rebuilds_the_same_sha(tmp_path, monkeypatch):
    """A new CONTRACT_VERSION reloads the current release: same sha, no waiting for a new Receita release."""
    monkeypatch.setattr(fr, "CONTRACT_MIN_ROWS", {"CLASSIFICACAO_TRIBUTARIA": 1, "VERSAO_BASE_DADO": 1})
    lake = LocalLake(str(tmp_path / "lake"))
    sha = "e" * 40
    monkeypatch.setattr(fr, "CONTRACT_VERSION", 1)
    assert rtc01.run(lake, sha_of=lambda *_: sha, fetch=fake_fetch) == rtc01.EXIT_OK
    assert rtc01.run(lake, sha_of=lambda *_: sha, fetch=fake_fetch) == rtc01.EXIT_SKIPPED
    monkeypatch.setattr(fr, "CONTRACT_VERSION", 2)
    assert rtc01.run(lake, sha_of=lambda *_: sha, fetch=fake_fetch) == rtc01.EXIT_OK
    manifest = lake.get_json(rtc01.k_manifest())
    assert manifest["current"]["contract_version"] == 2
    assert manifest["previous"] is None                 # same sha rebuilt: not a new version of the source
    assert len(manifest["versions"]) == 1
    assert lake.get_json(rtc01.k_report(sha))["contract_version"] == 2


def test_manifest_without_contract_version_is_v1_and_rebuilds(tmp_path, monkeypatch):
    """Manifests written before contract versions existed are read as v1 (the lab's state after the first PR)."""
    monkeypatch.setattr(fr, "CONTRACT_MIN_ROWS", {"CLASSIFICACAO_TRIBUTARIA": 1, "VERSAO_BASE_DADO": 1})
    lake = LocalLake(str(tmp_path / "lake"))
    sha = "f" * 40
    lake.put_json(rtc01.k_manifest(), {"current": {"sha": sha, "db": rtc01.k_db(sha)}, "previous": None,
                                       "versions": [{"sha": sha}]})
    assert rtc01.run(lake, sha_of=lambda *_: sha, fetch=fake_fetch) == rtc01.EXIT_OK


# --------------------------------------------------------------------------- the time of a version (amendment 3)
CHANGELOG = """# Changelog

## [1.7.2] - 2026-11-18
### Corrigido
- arredondamento

## [1.7.1] - 2026-11-18

## [1.6.0] - 2026-10-13
"""


def test_release_date_reads_the_release_entry_only():
    assert fr.release_date(CHANGELOG, "1.7.2") == "2026-11-18"
    assert fr.release_date(CHANGELOG, "1.6.0") == "2026-10-13"
    # the 1.6.1 commit ships a CHANGELOG that stops at 1.6.0: no date, never the neighbour's
    assert fr.release_date(CHANGELOG, "1.6.1") is None
    assert fr.release_date(CHANGELOG, None) is None


def _timed_db(tmp_path):
    db = tmp_path / "rtc.db"
    fr.replay(scripts(), db)
    con = sqlite3.connect(db)
    con.execute("ALTER TABLE CLASSIFICACAO_TRIBUTARIA ADD COLUMN CLTR_DATA_ATUALIZACAO TEXT")
    con.execute("UPDATE CLASSIFICACAO_TRIBUTARIA SET CLTR_DATA_ATUALIZACAO = '2026-10-0' || CLTR_ID")
    # a withdrawn classification (start = end), as 220001-220003 in releases 1.6.1 and 1.7.2
    con.execute("INSERT INTO CLASSIFICACAO_TRIBUTARIA VALUES (4, '220001', 1, '2026-01-01', '2026-01-01', 1, NULL)")
    con.execute("CREATE TABLE PERCENTUAL_REDUCAO (PERE_ID INTEGER, PERE_INICIO_VIGENCIA TEXT, PERE_FIM_VIGENCIA TEXT)")
    con.execute("INSERT INTO PERCENTUAL_REDUCAO VALUES (1, '2026-01-01 00:00:00', NULL), (2, '2026-01-01', NULL)")
    return con


def test_validity_spans_group_by_start_and_end(tmp_path):
    con = _timed_db(tmp_path)
    assert fr.validity_spans(con) == [
        ("CLASSIFICACAO_TRIBUTARIA", "2026-01-01", None, 2),
        ("CLASSIFICACAO_TRIBUTARIA", "2026-01-01", "2026-01-01", 1),
        ("CLASSIFICACAO_TRIBUTARIA", "2027-01-01", None, 1),
        ("PERCENTUAL_REDUCAO", "2026-01-01", None, 2),          # '2026-01-01 00:00:00' and '2026-01-01': one day
    ]
    assert fr.validity_spans(con, ["TRIBUTO", "NCM_APLICAVEL"]) == []   # no validity column / not in this db


def test_validity_spans_merge_spellings_of_the_same_day(tmp_path):
    con = _timed_db(tmp_path)
    rows = [s for s in fr.validity_spans(con) if s[0] == "PERCENTUAL_REDUCAO"]
    assert len(rows) == 1, "the same start written two ways must be one span"


def test_migrations_and_latest_row_update(tmp_path):
    con = _timed_db(tmp_path)
    assert fr.migrations(con) == [("V0002", None, None), ("V0010", None, None)]   # fixture: no date/description
    con.execute("ALTER TABLE VERSAO_BASE_DADO ADD COLUMN VRBD_DATA TEXT")
    con.execute("ALTER TABLE VERSAO_BASE_DADO ADD COLUMN VRBD_DESCRICAO TEXT")
    con.execute("UPDATE VERSAO_BASE_DADO SET VRBD_DATA = '2026-11-09 00:00:00', VRBD_DESCRICAO = 'Nova tabela'")
    assert fr.migrations(con)[-1] == ("V0010", "2026-11-09", "Nova tabela")
    assert fr.latest_row_update(con) == "2026-10-03"    # row 4 was inserted unstamped
    con.execute("ALTER TABLE CLASSIFICACAO_TRIBUTARIA DROP COLUMN CLTR_DATA_ATUALIZACAO")
    assert fr.latest_row_update(con) is None


def test_commit_date_only_from_the_checkout_own_git(tmp_path):
    plain = tmp_path / "plain"
    plain.mkdir()
    assert rtc01.commit_date(plain) is None             # no .git: never the date of an enclosing repository
    repo = tmp_path / "repo"
    repo.mkdir()
    env = {"GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@t",
           "GIT_COMMITTER_DATE": "2026-11-19T20:05:12-03:00", "GIT_AUTHOR_DATE": "2026-11-19T20:05:12-03:00",
           "PATH": __import__("os").environ["PATH"]}
    import subprocess
    subprocess.run(["git", "init", "-q", str(repo)], check=True, env=env)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "--allow-empty", "-m", "release"], check=True, env=env)
    assert rtc01.commit_date(repo) == "2026-11-19T20:05:12-03:00"


def test_rtc01_records_the_release_date_from_the_changelog(tmp_path, monkeypatch):
    monkeypatch.setattr(fr, "CONTRACT_MIN_ROWS", {"CLASSIFICACAO_TRIBUTARIA": 1, "VERSAO_BASE_DADO": 1})
    lake = LocalLake(str(tmp_path / "lake"))

    def fetch_with_changelog(sha, dest, repo):
        out = fake_fetch(sha, dest, repo)
        (out / "CHANGELOG.md").write_text("## [9.9.9] - 2026-11-18\n", encoding="utf-8")
        return out

    assert rtc01.run(lake, sha_of=lambda *_: "1" * 40, fetch=fetch_with_changelog) == rtc01.EXIT_OK
    current = lake.get_json(rtc01.k_manifest())["current"]
    assert current["release_date"] == "2026-11-18"
    assert current["source_committed_at"] is None       # fake checkout has no .git
    assert lake.get_json(rtc01.k_report("1" * 40))["release_date"] == "2026-11-18"


def test_rtc01_backfill_builds_the_given_sha_and_the_head_moves_forward_again(tmp_path, monkeypatch):
    monkeypatch.setattr(fr, "CONTRACT_MIN_ROWS", {"CLASSIFICACAO_TRIBUTARIA": 1, "VERSAO_BASE_DADO": 1})
    lake = LocalLake(str(tmp_path / "lake"))
    head, old = "a1" * 20, "b2" * 20

    def no_ls_remote(*_):
        raise AssertionError("a backfill must not ask for the branch head")

    assert rtc01.run(lake, sha_of=lambda *_: head, fetch=fake_fetch) == rtc01.EXIT_OK
    assert rtc01.run(lake, sha_of=no_ls_remote, fetch=fake_fetch, sha=old) == rtc01.EXIT_OK
    manifest = lake.get_json(rtc01.k_manifest())
    assert manifest["current"]["sha"] == old and manifest["previous"]["sha"] == head
    assert rtc01.run(lake, sha_of=no_ls_remote, fetch=fake_fetch, sha=old) == rtc01.EXIT_SKIPPED
    # the next normal run sees head != current and lands the head again
    assert rtc01.run(lake, sha_of=lambda *_: head, fetch=fake_fetch) == rtc01.EXIT_OK
    assert lake.get_json(rtc01.k_manifest())["current"]["sha"] == head


@pytest.mark.parametrize("bad", ["150cccb", "X" * 40, "150cccbe414d4a5edea703e4f7a424af5aa222c7; rm -rf /"])
def test_rtc01_backfill_needs_a_full_sha(tmp_path, bad):
    with pytest.raises(rtc01.SourceError) as exc:
        rtc01.run(LocalLake(str(tmp_path / "lake")), sha=bad, fetch=fake_fetch)
    assert exc.value.event == "invalid_sha"


@pytest.mark.parametrize("in_use,force,expected", [
    (None, False, True),                                 # nothing loaded yet
    (("a" * 40, 2), False, False),                       # the manifest's version is the one in use: skip
    (("a" * 40, 2), True, True),                         # --force reloads it
    (("a" * 40, 1), False, True),                        # same sha, new contract
    (("b" * 40, 2), False, True),                        # after a backfill: the head was loaded before, not in use
])
def test_rtc02_loads_unless_the_version_is_already_in_use(in_use, force, expected):
    assert rtc02.should_load(in_use, "a" * 40, 2, force) is expected


def test_migrations_drop_dates_stamped_by_the_replay(tmp_path):
    """V0008-V0012 insert VRBD_DATA = datetime('now'): the build's clock is not a date of the Receita."""
    con = _timed_db(tmp_path)
    con.execute("ALTER TABLE VERSAO_BASE_DADO ADD COLUMN VRBD_DATA TEXT")
    con.execute("UPDATE VERSAO_BASE_DADO SET VRBD_DATA = '2026-11-25 01:28:50' WHERE VRBD_VERSAO_BASE_DADO = 'V0002'")
    con.execute("UPDATE VERSAO_BASE_DADO SET VRBD_DATA = '2026-11-09 00:00:00' WHERE VRBD_VERSAO_BASE_DADO = 'V0010'")
    assert fr.migrations(con) == [("V0002", None, None), ("V0010", "2026-11-09", None)]
