"""NF-e streaming consumer (pipelines/nfe/stream_consumer.py, ADR 0023).

The Kafka side is a fake broker (the order of commits is what is tested, not librdkafka); the database side is real
(CHECKS_TEST_DSN), because the guarantees live there: one SQL rule for the XML, a unique coordinate per message, a
CHECK that every message has exactly one outcome. The real broker runs in CI (job data-integration).
"""
import os
import subprocess
import sys
import uuid
from pathlib import Path

import pytest

from pipelines.nfe import stream_consumer as sc

ROOT = Path(__file__).resolve().parents[1]
DSN = os.getenv("CHECKS_TEST_DSN")
needs_db = pytest.mark.skipif(not DSN, reason="set CHECKS_TEST_DSN to run against a real Postgres")


# --------------------------------------------------------------------------- a fake broker
class Msg:
    def __init__(self, topic, partition, offset, key, value, headers=None, ts=1_700_000_000_000):
        self._t, self._p, self._o, self._k, self._v = topic, partition, offset, key, value
        self._h, self._ts = headers if headers is not None else [("schema_version", b"1")], ts

    def topic(self): return self._t
    def partition(self): return self._p
    def offset(self): return self._o
    def key(self): return self._k
    def value(self): return self._v
    def headers(self): return self._h
    def timestamp(self): return (1, self._ts)
    def error(self): return None


class FakeConsumer:
    """Serves the messages in order, `per_poll` at a time; commit() records into `commits`."""

    def __init__(self, msgs, per_poll=100):
        self.msgs, self.per_poll, self.pos, self.commits = list(msgs), per_poll, 0, []
        self.committed_before = []          # offsets this group committed in an earlier life
        self.topic = msgs[0].topic() if msgs else "t"

    def consume(self, num_messages, timeout):
        batch = self.msgs[self.pos:self.pos + min(num_messages, self.per_poll)]
        self.pos += len(batch)
        return batch

    def commit(self, offsets, asynchronous):
        assert asynchronous is False
        self.commits.append({tp.partition: tp.offset for tp in offsets})

    def _partitions(self):
        return sorted({m.partition() for m in self.msgs})

    def assignment(self):
        from confluent_kafka import TopicPartition
        return [TopicPartition(self.topic, p) for p in self._partitions()]

    def position(self, tps):
        from confluent_kafka import TopicPartition
        served = self.msgs[:self.pos]
        return [TopicPartition(tp.topic, tp.partition,
                               max([m.offset() + 1 for m in served if m.partition() == tp.partition], default=-1001))
                for tp in tps]

    def committed(self, tps, timeout):
        from confluent_kafka import TopicPartition
        done = {p: o for c in self.committed_before + self.commits for p, o in c.items()}
        return [TopicPartition(tp.topic, tp.partition, done.get(tp.partition, -1001)) for tp in tps]

    def get_watermark_offsets(self, tp, timeout, cached):
        offs = [m.offset() for m in self.msgs if m.partition() == tp.partition]
        return (min(offs), max(offs) + 1) if offs else (0, 0)


class FakeProducer:
    def __init__(self, fail=False):
        self.sent, self.fail, self._cbs = [], fail, []

    def produce(self, topic, key=None, value=None, headers=None, on_delivery=None):
        self.sent.append((topic, key, dict(headers or [])))
        self._cbs.append(on_delivery)

    def flush(self, timeout):
        for cb in self._cbs:
            cb("broker unreachable" if self.fail else None, None)
        self._cbs = []
        return 0


# --------------------------------------------------------------------------- pure parts
KEY = b"52" + b"1" * 42


@pytest.mark.parametrize("key,headers,value,expected", [
    (KEY, [("schema_version", b"1")], b"<x/>", None),
    (None, [("schema_version", b"1")], b"<x/>", "sem_chave"),
    (b"123", [("schema_version", b"1")], b"<x/>", "chave_invalida"),
    (KEY, [("schema_version", b"2")], b"<x/>", "schema_version_desconhecida"),
    (KEY, [], b"<x/>", "schema_version_desconhecida"),
    (KEY, [("schema_version", b"1")], b"", "corpo_vazio"),
    (KEY, [("schema_version", b"1")], b"\xff\xfe", "corpo_nao_utf8"),
])
def test_envelope_contract(key, headers, value, expected):
    assert sc.check_contract(sc.from_message(Msg("t", 0, 1, key, value, headers))) == expected


def test_alphanumeric_cnpj_keys_are_valid():
    assert sc.check_contract(sc.from_message(Msg("t", 0, 1, b"52" + b"AB12CD34EF56GH" + b"9" * 28, b"<x/>"))) is None


def test_coordinates_sort_like_offsets():
    """The silver keeps `arquivo desc` as the latest version: offset 105 must sort after offset 99."""
    names = [sc.arquivo_de("nfe.documento", 2, o) for o in (99, 105, 7)]
    assert sorted(names, reverse=True)[0].endswith("o000000000105")


def test_latencies_from_message_timestamps():
    envs = [sc.Envelope("t", 0, i, KEY, b"x", {}, 1_000 + i * 10) for i in range(5)]
    assert sc.latencies_ms(envs, now_ms=2_000) == (980, 1_000)
    assert sc.latencies_ms([sc.Envelope("t", 0, 0, KEY, b"x")], 2_000) == (None, None)


def test_dlq_delivery_failure_raises():
    env = sc.Envelope("t", 0, 3, None, b"x", {"schema_version": "1"})
    with pytest.raises(RuntimeError, match="DLQ not delivered"):
        sc.publish_dlq(FakeProducer(fail=True), "t.dlq", [(env, "contrato:sem_chave", "")])


# --------------------------------------------------------------------------- against the real database
@pytest.fixture(scope="module")
def notas(tmp_path_factory):
    """Five real NF-e XML from the lab's own generator (fixed seed)."""
    inbox = tmp_path_factory.mktemp("nfe")
    subprocess.run([sys.executable, str(ROOT / "scripts/nfe/gen_nfe.py"), "--inbox", str(inbox), "--n", "5",
                    "--seed", "7"], check=True, capture_output=True)
    return [(f.name[:44].encode(), f.read_bytes()) for f in sorted(inbox.glob("*.xml"))]


@pytest.fixture
def db():
    import psycopg2

    conn = psycopg2.connect(DSN)
    topic = f"test.nfe.{uuid.uuid4().hex[:8]}"
    yield conn, topic
    conn.rollback()
    with conn.cursor() as cur:
        cur.execute("SELECT lote_id FROM ctrl.nfe_lote WHERE diretorio = %s", (f"kafka:{topic}",))
        lotes = [r[0] for r in cur.fetchall()]
        cur.execute("DELETE FROM ctrl.nfe_stream_batch WHERE consumer LIKE %s", (f"{topic}@%",))
        cur.execute("DELETE FROM ctrl.nfe_stream_consumer WHERE consumer LIKE %s", (f"{topic}@%",))
        for table in ("landing_nfe.nfe_xml", "ctrl.nfe_arquivo_rejeitado"):
            cur.execute(f"DELETE FROM {table} WHERE lote_id = ANY(%s)", (lotes,))
        cur.execute("DELETE FROM ctrl.nfe_lote WHERE lote_id = ANY(%s)", (lotes,))
    conn.commit()
    conn.close()


def _messages(topic, notas):
    """The 5 notes over 3 partitions, plus one of each failure: truncated XML, no key, unknown schema."""
    msgs = [Msg(topic, i % 3, 10 + i, key, xml) for i, (key, xml) in enumerate(notas)]
    key0, xml0 = notas[0]
    return msgs + [Msg(topic, 0, 20, key0, xml0[:300]),                      # truncated in transport
                   Msg(topic, 1, 21, None, xml0),                             # no key
                   Msg(topic, 2, 22, key0, xml0, [("schema_version", b"9")])]  # unknown envelope version


def _bronze(conn, topic):
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM landing_nfe.nfe_xml WHERE arquivo LIKE %s", (f"kafka:{topic}:%",))
        return cur.fetchone()[0]


@needs_db
def test_a_drained_topic_lands_once_and_every_failure_reaches_the_dlq(db, notas):
    conn, topic = db
    consumer, producer = FakeConsumer(_messages(topic, notas), per_poll=4), FakeProducer()
    code = sc.run(consumer, producer, conn, topic=topic, dlq_topic=f"{topic}.dlq", group=topic,
                  wait_s=0, until_idle_s=0)
    assert code == 0
    assert _bronze(conn, topic) == 5
    reasons = sorted(h["motivo"].decode() for _t, _k, h in producer.sent)
    assert reasons == ["contrato:schema_version_desconhecida", "contrato:sem_chave", "xml_invalido:2200M"]
    # offsets: one past the last message of each partition, committed batch by batch
    assert {p: o for c in consumer.commits for p, o in c.items()} == {0: 21, 1: 22, 2: 23}
    with conn.cursor() as cur:
        cur.execute("""SELECT sum(mensagens), sum(carregadas), sum(rejeitadas), sum(contrato), sum(reentregues),
                              min(lag) FROM ctrl.nfe_stream_batch WHERE consumer LIKE %s""", (f"{topic}@%",))
        assert cur.fetchone() == (8, 5, 1, 2, 0, 0)
        cur.execute("SELECT status, lag FROM ctrl.nfe_stream_consumer WHERE consumer LIKE %s", (f"{topic}@%",))
        assert cur.fetchone() == ("parado", 0)


@needs_db
def test_a_crash_before_the_offset_commit_is_a_redelivery_not_a_duplicate(db, notas):
    """The DLQ fails AFTER the bronze commit: the offsets must not move, and the redelivery lands nothing twice."""
    conn, topic = db
    msgs = _messages(topic, notas)
    crashed = FakeConsumer(msgs)
    with pytest.raises(RuntimeError, match="DLQ not delivered"):
        sc.run(crashed, FakeProducer(fail=True), conn, topic=topic, dlq_topic=f"{topic}.dlq", group=topic,
               wait_s=0, until_idle_s=0)
    assert crashed.commits == []                 # the group would resume from the last committed offset
    assert _bronze(conn, topic) == 5               # the bronze commit happened before the failure

    restarted, producer = FakeConsumer(msgs), FakeProducer()
    assert sc.run(restarted, producer, conn, topic=topic, dlq_topic=f"{topic}.dlq", group=topic,
                  wait_s=0, until_idle_s=0) == 0
    assert _bronze(conn, topic) == 5               # exactly once in the bronze
    assert len(producer.sent) == 3                 # the DLQ is at-least-once: delivered now
    with conn.cursor() as cur:
        cur.execute("SELECT sum(carregadas), sum(reentregues) FROM ctrl.nfe_stream_batch WHERE consumer LIKE %s",
                    (f"{topic}@%",))
        assert cur.fetchone() == (5, 5)           # first run loaded 5; the redelivery found them all


@needs_db
def test_a_new_instance_retires_the_dead_ones_and_spares_a_live_sibling(db, notas):
    """A recreated container gets a new hostname, so a new consumer id. The old instance crashed without writing its
    end and kept `consumindo` with a days-old heartbeat: the health check counted it as dead forever."""
    conn, topic = db
    with conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO ctrl.nfe_stream_consumer (consumer, grupo, topico, iniciado_em, heartbeat_em, lag, status)
               VALUES (%s, %s, %s, now() - %s::interval, now() - %s::interval, %s, %s)""",
            [(f"{topic}@crashed", topic, topic, "3 days", "3 days", 0, "consumindo"),     # died silently
             (f"{topic}@failed", topic, topic, "1 day", "1 day", 4, "falhou"),            # died and said so
             (f"{topic}@sibling", topic, topic, "1 hour", "5 seconds", 0, "consumindo"),  # alive, same group
             (f"{topic}@other", f"{topic}.other", topic, "3 days", "3 days", 0, "consumindo")])  # other group
    conn.commit()

    assert sc.run(FakeConsumer(_messages(topic, notas)), FakeProducer(), conn, topic=topic,
                  dlq_topic=f"{topic}.dlq", group=topic, wait_s=0, until_idle_s=0) == 0
    with conn.cursor() as cur:
        cur.execute("SELECT split_part(consumer, '@', 2), saude FROM obs.v_nfe_stream_consumer WHERE consumer LIKE %s",
                    (f"{topic}@%",))
        saude = dict(cur.fetchall())
    assert saude.pop("crashed") == "substituido"
    assert saude.pop("failed") == "substituido"
    assert saude.pop("sibling") == "consumindo"    # a live sibling is never retired
    assert saude.pop("other") == "sem_heartbeat"   # another group is not this instance's business
    assert list(saude.values()) == ["parado"]      # this run, drained and stopped cleanly


@needs_db
def test_the_database_refuses_a_batch_whose_outcomes_do_not_add_up(db):
    import psycopg2

    conn, topic = db
    with conn.cursor() as cur, pytest.raises(psycopg2.errors.CheckViolation):
        cur.execute("""INSERT INTO ctrl.nfe_stream_batch (consumer, mensagens, carregadas, reentregues, rejeitadas,
                       contrato) VALUES (%s, 3, 1, 0, 0, 0)""", (f"{topic}@x",))


# --------------------------------------------------------------------------- the producer side (gen_nfe --sink kafka)
def _gen_module():
    import importlib.util

    spec = importlib.util.spec_from_file_location("gen_nfe", ROOT / "scripts/nfe/gen_nfe.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules["gen_nfe"] = mod          # dataclasses resolve their module through sys.modules
    spec.loader.exec_module(mod)
    return mod


class RecordingProducer:
    instances = []

    def __init__(self, config, fail=False):
        self.config, self.sent, self._cbs, self.fail = config, [], [], fail
        RecordingProducer.instances.append(self)

    def produce(self, topic, key=None, value=None, on_delivery=None, headers=None):
        self.sent.append((topic, key, value, dict(headers or [])))
        self._cbs.append(on_delivery)

    def poll(self, _t):
        return 0

    def flush(self, _t):
        for cb in self._cbs:
            cb("broker gone" if self.fail else None, None)
        self._cbs = []
        return 0


def test_generator_kafka_sink_keys_every_note_and_marks_the_contract(monkeypatch, capsys):
    import confluent_kafka

    from pipelines.commons import kafka_client

    gen = _gen_module()
    RecordingProducer.instances = []
    monkeypatch.setattr(confluent_kafka, "Producer", RecordingProducer)
    monkeypatch.setattr(kafka_client, "ensure_topics", lambda *a, **k: [])
    monkeypatch.setattr(sys, "argv", ["gen_nfe.py", "--sink", "kafka", "--topico", "t.nfe", "--n", "40", "--seed", "3",
                                      "--dup-rate", "0.1", "--envelope-invalido-rate", "0.1"])
    gen.main()
    sent = RecordingProducer.instances[0].sent
    keyed = [s for s in sent if s[1] is not None]
    assert RecordingProducer.instances[0].config["acks"] == "all"
    assert all(t == "t.nfe" and h["schema_version"] == b"1" for t, _k, _v, h in sent)
    assert all(sc.CHAVE_RE.match(k.decode()) and v.startswith(b"<?xml") for _t, k, v, _h in keyed)
    out = capsys.readouterr().out
    dup, sem_chave = int(out.split("dup=")[1].split()[0]), int(out.split("envelope_invalido=")[1].split(")")[0])
    assert len(keyed) == 40 + dup and len(sent) - len(keyed) == sem_chave > 0   # resends are the same key again
    assert f"kafka: {len(sent)} mensagens confirmadas" in out


def test_generator_fails_when_the_broker_does_not_confirm(monkeypatch):
    import confluent_kafka

    from pipelines.commons import kafka_client

    gen = _gen_module()
    monkeypatch.setattr(confluent_kafka, "Producer", lambda cfg: RecordingProducer(cfg, fail=True))
    monkeypatch.setattr(kafka_client, "ensure_topics", lambda *a, **k: [])
    monkeypatch.setattr(sys, "argv", ["gen_nfe.py", "--sink", "kafka", "--n", "3", "--seed", "3"])
    with pytest.raises(SystemExit, match="sem confirmação"):
        gen.main()


def test_file_sink_rejects_an_envelope_option(monkeypatch, tmp_path):
    gen = _gen_module()
    monkeypatch.setattr(sys, "argv", ["gen_nfe.py", "--inbox", str(tmp_path), "--n", "30", "--seed", "3",
                                      "--envelope-invalido-rate", "1"])
    with pytest.raises(SystemExit, match="só existe com --sink kafka"):
        gen.main()


def test_a_restarted_consumer_with_nothing_new_reports_no_lag():
    """No fetch yet on a partition (position -1001): the group's committed offset says where it stands. Falling back
    to the start of the partition would count already-landed messages as lag, and --until-idle would never stop."""
    msgs = [Msg("t", 0, o, KEY, b"<x/>") for o in range(5)]
    restarted = FakeConsumer(msgs)
    restarted.pos = 0                                  # nothing fetched in this life
    restarted.committed_before = [{0: 5}]              # ...but the group already committed past every message
    assert sc.current_lag(restarted, "t") == 0
    restarted.committed_before = []                    # a brand-new group: everything is still to read
    assert sc.current_lag(restarted, "t") == 5
