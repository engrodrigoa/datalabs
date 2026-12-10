"""NF-e ingestion step (pipelines/nfe/nfe01_ingerir_lote.py): the SQL function does the work, the step reports it."""
import logging

import pytest

from pipelines.nfe import nfe01_ingerir_lote as ing
from pipelines.observability.tracker import StepRun, _set_current, current_step

LOTE = {"lote_id": 7, "status": "CARREGADO", "qtd_arquivos": 308, "qtd_carregados": 305, "qtd_rejeitados": 3,
        "qtd_reenvios": 8}


@pytest.fixture(autouse=True)
def step():
    s = StepRun(pipeline="nfe", step="ingerir_bronze", persist=False)
    _set_current(s)
    return s


def test_a_batch_becomes_step_volumes_and_its_id_the_result(monkeypatch):
    events = []
    monkeypatch.setattr(ing, "log_event", lambda _l, event, msg, **kw: events.append((event, kw)))
    assert ing.report(LOTE) == ing.EXIT_OK
    s = current_step()
    # rejected files are rows_rejected, not files_failed: quarantine is expected, the trend is a check
    assert s.counters == {"files_total": 308, "files_ok": 305, "rows_out": 305, "rows_rejected": 3}
    assert s.metrics == {"lote_id": 7, "reenvios": 8}
    assert s.result == 7
    assert events == [("nfe_lote_ingerido", {"lote_id": 7, "arquivos": 308, "carregados": 305,
                                             "rejeitados": 3, "reenvios": 8})]


def test_a_batch_without_any_valid_xml_fails_the_step(monkeypatch):
    events = []
    monkeypatch.setattr(ing, "log_event", lambda _l, event, msg, level=logging.INFO, **kw: events.append((event, level)))
    lote = {**LOTE, "qtd_carregados": 0, "qtd_rejeitados": 308, "status": "PROCESSADO"}
    assert ing.report(lote) == ing.EXIT_FAILED
    assert events == [("nfe_lote_sem_arquivos_validos", logging.ERROR)]
    assert current_step().result is None          # nothing for the dbt task to process


def test_ingest_passes_the_batch_as_bind_parameters():
    calls = []

    class Cur:
        description = [(c,) for c in LOTE]

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, sql, params):
            calls.append((sql, params))

        def fetchone(self):
            return (7,) if len(calls) == 1 else tuple(LOTE.values())

    class Conn:
        committed = False

        def cursor(self):
            return Cur()

        def commit(self):
            Conn.committed = True

    assert ing.ingest(Conn(), "20261210T120000", "/mnt/datasource/nfe/processando/x", "manual__1") == LOTE
    assert calls[0] == (ing.INGEST_SQL, ("20261210T120000", "/mnt/datasource/nfe/processando/x", "manual__1"))
    assert calls[1] == (ing.LOTE_SQL, (7,)) and Conn.committed


# ------------------------------------------------------------------ lotes_pendentes (both ways in, ADR 0023)
from pipelines.nfe import nfe02_lotes_pendentes as pend  # noqa: E402


def test_pending_batches_set_the_dbt_ceiling(monkeypatch):
    monkeypatch.setattr(pend, "log_event", lambda *a, **k: None)
    assert pend.decide((39, 3, 2, 1, 12.34)) == pend.EXIT_OK
    s = current_step()
    assert s.result == 39                                       # -> nfe_lote_max of dbt and of the finalisation
    assert s.metrics == {"lotes": 3, "lotes_kafka": 2, "lotes_arquivo": 1, "espera_max_s": 12.3}


def test_nothing_pending_skips_the_rest_of_the_run(monkeypatch):
    monkeypatch.setattr(pend, "log_event", lambda *a, **k: None)
    assert pend.decide((None, 0, 0, 0, None)) == pend.EXIT_NOTHING
    assert current_step().result is None
