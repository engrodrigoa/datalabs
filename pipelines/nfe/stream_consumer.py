"""
NF-e streaming consumer (ADR 0023): Kafka topic nfe.documento -> bronze (landing_nfe.nfe_xml), in micro-batches.

    python -m pipelines.nfe.stream_consumer                       # service nfe-stream-consumer (profile streaming)
    python -m pipelines.nfe.stream_consumer --until-idle 10       # CI / demo: stop when the topic is drained

Per micro-batch (up to NFE_STREAM_BATCH_MAX messages, or what arrived in NFE_STREAM_BATCH_WAIT_S seconds):

    1. envelope contract, at the edge: key = 44-char access key, header schema_version = 1, a UTF-8 body.
       A violation goes to the DLQ with its reason and never reaches the database.
    2. ctrl.fn_nfe_ingerir_mensagens: the SAME XML rule as the file path (one SQL function for both). Each message
       is stored as arquivo = kafka:<topic>:p<partition>:o<offset>, unique: a redelivered message is `reentregue`,
       never a second row. Invalid XML is quarantined (ctrl.nfe_arquivo_rejeitado) and goes to the DLQ too.
    3. ctrl.nfe_stream_batch row (counts, lag, produce->bronze latency) in the same transaction -> DB COMMIT
    4. DLQ produced and flushed (raise if any message is not delivered)
    5. offsets committed (synchronous)

The order is the guarantee: the offset only moves after the data and the DLQ are safe, so a crash anywhere means a
redelivery, never a loss. The bronze is exactly-once (unique coordinate); the DLQ is at-least-once.

On any failure the process exits (non-zero) instead of carrying on: its in-memory position has already moved past
the failed batch, and committing a LATER batch would silently skip it. The container restarts and the group resumes
from the last committed offset (let it crash). Business rules stay in dbt: this only moves and validates the envelope.
"""
from __future__ import annotations

import argparse
import json
import logging
import re
import signal
import socket
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

from pipelines.commons.env_loader import (NFE_DLQ_TOPIC, NFE_STREAM_BATCH_MAX, NFE_STREAM_BATCH_WAIT_S,
                                          NFE_STREAM_GROUP, NFE_TOPIC)
from pipelines.commons.logger import get_logger, log_event

logger = get_logger("nfe_stream_consumer")

SCHEMA_VERSION = "1"
CHAVE_RE = re.compile(r"^[0-9A-Z]{44}$")      # access key; the CNPJ inside it may be alphanumeric (2026 layout)
HEARTBEAT_S = 15                              # idle heartbeat at most this often


# --------------------------------------------------------------------------- the message, as this consumer sees it
@dataclass
class Envelope:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None
    headers: dict = field(default_factory=dict)
    timestamp_ms: int | None = None

    @property
    def arquivo(self) -> str:
        return arquivo_de(self.topic, self.partition, self.offset)


def arquivo_de(topic: str, partition: int, offset: int) -> str:
    """Zero-padded, so the alphabetical order the silver sorts by (`arquivo desc`) is the offset order."""
    return f"kafka:{topic}:p{partition:03d}:o{offset:012d}"


def from_message(msg) -> Envelope:
    ts_type, ts = msg.timestamp()
    headers = {k: (v.decode("utf-8", "replace") if isinstance(v, bytes) else v) for k, v in (msg.headers() or [])}
    return Envelope(msg.topic(), msg.partition(), msg.offset(), msg.key(), msg.value(), headers,
                    ts if ts_type else None)       # ts_type 0 = TIMESTAMP_NOT_AVAILABLE


def check_contract(env: Envelope) -> str | None:
    """The envelope rule. None = valid; otherwise the reason, which travels to the DLQ as a header."""
    key = (env.key or b"").decode("utf-8", "replace")
    if not key:
        return "sem_chave"
    if not CHAVE_RE.match(key):
        return "chave_invalida"
    if env.headers.get("schema_version") != SCHEMA_VERSION:
        return "schema_version_desconhecida"
    if not env.value:
        return "corpo_vazio"
    try:
        env.value.decode("utf-8")
    except UnicodeDecodeError:
        return "corpo_nao_utf8"
    return None


# --------------------------------------------------------------------------- one micro-batch
@dataclass
class BatchResult:
    mensagens: int = 0
    carregadas: int = 0
    reentregues: int = 0
    rejeitadas: int = 0
    contrato: int = 0
    lote_id: int | None = None
    dlq: list = field(default_factory=list)          # (Envelope, motivo, detalhe)
    offsets: dict = field(default_factory=dict)      # partition -> next offset to commit

    def outcome_counts_match(self) -> bool:
        return self.mensagens == self.carregadas + self.reentregues + self.rejeitadas + self.contrato


def lote_name() -> str:
    """Unique per micro-batch: a redelivery is a new batch whose rows are already in the bronze (reentregues)."""
    return f"kafka-{datetime.now(timezone.utc):%Y%m%dT%H%M%S%f}-{uuid.uuid4().hex[:6]}"


def process_batch(envs: list[Envelope], cur, nome_lote: str, topic: str = NFE_TOPIC) -> BatchResult:
    """Contract -> bronze (one SQL call) -> the DLQ list. Does NOT commit: the caller decides when."""
    r = BatchResult(mensagens=len(envs))
    for env in envs:
        r.offsets[env.partition] = max(r.offsets.get(env.partition, 0), env.offset + 1)
    valid = []
    for env in envs:
        reason = check_contract(env)
        if reason:
            r.dlq.append((env, f"contrato:{reason}", ""))
            r.contrato += 1
        else:
            valid.append(env)
    if not valid:
        return r

    cur.execute("SELECT ctrl.fn_nfe_ingerir_mensagens(%s, %s, %s, %s)",
                (nome_lote, [e.arquivo for e in valid], [e.value.decode("utf-8") for e in valid], topic))
    r.lote_id = cur.fetchone()[0]
    cur.execute("SELECT qtd_carregados, qtd_reentregues, qtd_rejeitados FROM ctrl.nfe_lote WHERE lote_id = %s",
                (r.lote_id,))
    r.carregadas, r.reentregues, r.rejeitadas = (n or 0 for n in cur.fetchone())
    cur.execute("SELECT arquivo, sqlstate, motivo FROM ctrl.nfe_arquivo_rejeitado WHERE lote_id = %s", (r.lote_id,))
    by_arquivo = {e.arquivo: e for e in valid}
    for arquivo, sqlstate, motivo in cur.fetchall():
        r.dlq.append((by_arquivo[arquivo], f"xml_invalido:{sqlstate}", (motivo or "")[:500]))
    return r


def latencies_ms(envs: list[Envelope], now_ms: int) -> tuple[int | None, int | None]:
    """p50 and max of produce -> now, from the messages' own timestamps."""
    values = sorted(now_ms - e.timestamp_ms for e in envs if e.timestamp_ms)
    if not values:
        return None, None
    return values[len(values) // 2], values[-1]


def record_batch(cur, consumer_id: str, r: BatchResult, lag: int | None, latency: tuple, duration_ms: int) -> None:
    cur.execute(
        """INSERT INTO ctrl.nfe_stream_batch
             (consumer, lote_id, mensagens, carregadas, reentregues, rejeitadas, contrato, lag,
              latencia_p50_ms, latencia_max_ms, offsets, duracao_ms)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
        (consumer_id, r.lote_id, r.mensagens, r.carregadas, r.reentregues, r.rejeitadas, r.contrato, lag,
         latency[0], latency[1], json.dumps({str(p): o for p, o in sorted(r.offsets.items())}), duration_ms))


def heartbeat(conn, consumer_id: str, group: str, topic: str, status: str, lag: int | None,
              started_at: datetime, mensagem: str | None = None) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO ctrl.nfe_stream_consumer
                 (consumer, grupo, topico, iniciado_em, heartbeat_em, lag, status, mensagem)
               VALUES (%s, %s, %s, %s, now(), %s, %s, %s)
               ON CONFLICT (consumer) DO UPDATE
                 SET heartbeat_em = now(), lag = EXCLUDED.lag, status = EXCLUDED.status,
                     mensagem = EXCLUDED.mensagem, iniciado_em = EXCLUDED.iniciado_em""",
            (consumer_id, group, topic, started_at, lag, status, mensagem))
    conn.commit()


def retire_predecessors(conn, consumer_id: str, group: str, topic: str) -> int:
    """Mark the other, dead instances of this group as 'substituido' and return how many.

    A recreated container has a new hostname, so a new consumer id; the old row stays behind, and a process that
    crashed never wrote its own end. Only dead ones are retired: anything not 'consumindo', or 'consumindo' without
    a heartbeat for the same 2 minutes the health view uses. A live sibling (two consumers sharing the partitions)
    keeps beating and is left alone."""
    with conn.cursor() as cur:
        cur.execute(
            """UPDATE ctrl.nfe_stream_consumer
                  SET status = 'substituido', mensagem = %s
                WHERE grupo = %s AND topico = %s AND consumer <> %s AND status <> 'substituido'
                  AND (status <> 'consumindo' OR heartbeat_em < now() - interval '2 minutes')""",
            (f"substituído por {consumer_id}", group, topic, consumer_id))
        retired = cur.rowcount
    conn.commit()
    return retired


# --------------------------------------------------------------------------- Kafka side
def current_lag(consumer, topic: str) -> int | None:
    """Messages left in the topic for this consumer's partitions (None before it has any assigned)."""
    from confluent_kafka import TopicPartition

    assigned = [tp for tp in consumer.assignment() if tp.topic == topic]
    if not assigned:
        return None
    # where this group stands per partition: the fetch position, or (no fetch yet on that partition, e.g. a restarted
    # consumer with nothing new) the group's committed offset, or (a brand-new group) the start of the partition
    committed = {tp.partition: tp.offset for tp in consumer.committed(assigned, timeout=5)}
    lag = 0
    for tp in consumer.position(assigned):
        low, high = consumer.get_watermark_offsets(TopicPartition(tp.topic, tp.partition), timeout=5, cached=False)
        at = tp.offset if tp.offset >= 0 else committed.get(tp.partition, -1)
        lag += max(0, high - (at if at >= 0 else low))
    return lag


def publish_dlq(producer, dlq_topic: str, dlq: list) -> None:
    """Produce every DLQ message and wait for all of them; a single undelivered one raises (no offset commit)."""
    errors = []

    def delivered(err, _msg):
        if err is not None:
            errors.append(str(err))

    for env, motivo, detalhe in dlq:
        producer.produce(dlq_topic, key=env.key, value=env.value or b"", on_delivery=delivered, headers=[
            ("motivo", motivo.encode()), ("detalhe", detalhe.encode()), ("topico_origem", env.topic.encode()),
            ("particao_origem", str(env.partition).encode()), ("offset_origem", str(env.offset).encode()),
            ("schema_version", str(env.headers.get("schema_version", "")).encode())])
    left = producer.flush(30)
    if left or errors:
        raise RuntimeError(f"DLQ not delivered: {left} still queued, errors {errors[:3]}")


def commit_offsets(consumer, topic: str, offsets: dict) -> None:
    from confluent_kafka import TopicPartition

    consumer.commit(offsets=[TopicPartition(topic, p, o) for p, o in sorted(offsets.items())], asynchronous=False)


# --------------------------------------------------------------------------- the loop
def run(consumer, producer, conn, *, topic: str = NFE_TOPIC, dlq_topic: str = NFE_DLQ_TOPIC,
        group: str = NFE_STREAM_GROUP, batch_max: int = NFE_STREAM_BATCH_MAX, wait_s: float = NFE_STREAM_BATCH_WAIT_S,
        until_idle_s: float | None = None, max_seconds: float | None = None, stop=lambda: False,
        clock=time.monotonic) -> int:
    """Consume until stopped (service), or until the topic is drained for `until_idle_s` (CI / demo). Returns the
    process exit code; raises on any failure (the caller marks the consumer `falhou` and exits)."""
    from confluent_kafka import KafkaException

    consumer_id = f"{group}@{socket.gethostname()}"
    started_at, t0 = datetime.now(timezone.utc), clock()
    idle_since, last_beat, lag = clock(), 0.0, None
    totals = {"mensagens": 0, "carregadas": 0, "dlq": 0}
    heartbeat(conn, consumer_id, group, topic, "consumindo", None, started_at)
    retired = retire_predecessors(conn, consumer_id, group, topic)
    log_event(logger, "nfe_stream_started", f"{consumer_id} consuming {topic} (DLQ {dlq_topic})",
              consumer=consumer_id, topic=topic, batch_max=batch_max, wait_s=wait_s, substituidos=retired)

    while not stop():
        msgs = consumer.consume(num_messages=batch_max, timeout=wait_s)
        for m in msgs:
            if m.error():
                raise KafkaException(m.error())
        envs = [from_message(m) for m in msgs]

        if not envs:
            now = clock()
            if now - last_beat >= HEARTBEAT_S or until_idle_s is not None:
                lag = current_lag(consumer, topic)
                heartbeat(conn, consumer_id, group, topic, "consumindo", lag, started_at)
                last_beat = now
            if until_idle_s is not None and now - idle_since >= until_idle_s and lag == 0:
                break
            if max_seconds is not None and now - t0 >= max_seconds:
                log_event(logger, "nfe_stream_gave_up", f"{max_seconds:g}s and the topic is not drained (lag {lag})",
                          level=logging.ERROR, lag=lag)
                heartbeat(conn, consumer_id, group, topic, "falhou", lag, started_at, "max_seconds com lag")
                return 1
            continue

        idle_since, started = clock(), clock()
        with conn.cursor() as cur:
            result = process_batch(envs, cur, lote_name(), topic)
            if not result.outcome_counts_match():                       # the DB CHECK would refuse it anyway
                raise RuntimeError(f"batch outcomes do not add up: {result}")
            lag = current_lag(consumer, topic)
            record_batch(cur, consumer_id, result, lag, latencies_ms(envs, int(time.time() * 1000)),
                         int((clock() - started) * 1000))
        conn.commit()                                                   # 1. bronze + batch row
        publish_dlq(producer, dlq_topic, result.dlq)                    # 2. DLQ safe
        commit_offsets(consumer, topic, result.offsets)                 # 3. only now the offsets move
        heartbeat(conn, consumer_id, group, topic, "consumindo", lag, started_at)
        last_beat = clock()

        totals["mensagens"] += result.mensagens
        totals["carregadas"] += result.carregadas
        totals["dlq"] += len(result.dlq)
        log_event(logger, "nfe_stream_batch",
                  f"lote {result.lote_id}: {result.mensagens} msgs -> {result.carregadas} new in bronze, "
                  f"{result.reentregues} redelivered, {len(result.dlq)} to DLQ; lag {lag}",
                  lote_id=result.lote_id, mensagens=result.mensagens, carregadas=result.carregadas,
                  reentregues=result.reentregues, rejeitadas=result.rejeitadas, contrato=result.contrato, lag=lag)

    heartbeat(conn, consumer_id, group, topic, "parado", lag, started_at)
    log_event(logger, "nfe_stream_stopped", f"{consumer_id} stopped: {totals['mensagens']} msgs, "
              f"{totals['carregadas']} new in bronze, {totals['dlq']} to DLQ", **totals)
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--until-idle", type=float, metavar="S",
                    help="stop once nothing arrived for S seconds and the lag is 0 (CI, demo)")
    ap.add_argument("--max-seconds", type=float, help="with --until-idle: give up (exit 1) after this long")
    ap.add_argument("--group", default=NFE_STREAM_GROUP)
    args = ap.parse_args(argv)

    from confluent_kafka import Consumer, Producer

    from pipelines.commons.dw_client import get_pg_connection
    from pipelines.commons.kafka_client import consumer_config, ensure_topics, producer_config

    stopping = {"flag": False}

    def _stop(signum, _frame):
        log_event(logger, "nfe_stream_stop_requested", f"signal {signum}: finishing the batch in flight")
        stopping["flag"] = True

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    created = ensure_topics()
    if created:
        log_event(logger, "kafka_topics_created", f"created {created}", topics=created)
    consumer = Consumer(consumer_config(args.group))
    producer = Producer(producer_config())
    conn = get_pg_connection()
    consumer.subscribe([NFE_TOPIC])
    consumer_id = f"{args.group}@{socket.gethostname()}"
    try:
        return run(consumer, producer, conn, group=args.group, until_idle_s=args.until_idle,
                   max_seconds=args.max_seconds, stop=lambda: stopping["flag"])
    except Exception as exc:  # noqa: BLE001 - recorded, then the process exits and the container restarts
        conn.rollback()
        log_event(logger, "nfe_stream_failed", f"{type(exc).__name__}: {exc}", level=logging.ERROR,
                  error_type=type(exc).__name__)
        try:
            heartbeat(conn, consumer_id, args.group, NFE_TOPIC, "falhou", None, datetime.now(timezone.utc),
                      f"{type(exc).__name__}: {exc}"[:500])
        except Exception:  # noqa: BLE001 - the DB may be what failed
            pass
        return 1
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
