# ADR 0023 — NF-e streaming mode: Kafka -> bronze, business rules stay in dbt

**Status:** accepted (2026-12-10). Extends [ADR 0006](0006-nfe-incremental-lotes.md) with a second way in;
consistent with [ADR 0002](0002-polars-single-node.md) (no Spark) and [ADR 0008](0008-stateful-services-in-docker-volumes.md).

**Context.** Every load in the lab is batch: files arrive, a DAG picks them up. The NF-e already looks like a stream
(one document per sale, all day long), but it enters as a folder of XML that `dag_nfe` reserves every 10 minutes.
Event streaming (Kafka: producers, partitions, consumer groups, offsets, dead-letter topics, lag) is a recurring
requirement of the data engineering roles this portfolio is written for, and the lab had none.

Constraints that shaped the decision:

1. **No new product.** The README keeps five rows. Streaming is a second way into an existing product, the same
   pattern as the AI product's online × batch modes, not a sixth thing to explain.
2. **No Spark.** ADR 0002 stands: single-node Polars for batch. Spark Structured Streaming would add a JVM, a
   second processing engine and a story that contradicts the ADR. Spark is covered elsewhere in the portfolio.
3. **One rule per fact.** The bronze already has a validation rule (`ctrl.fn_nfe_ingerir_lote`: parse, access key,
   quarantine) and the business rules live in dbt (silver contracts, `dq_nfe` warns, RTC adherence). A second
   copy of either in Python would drift.
4. **Opt-in and reproducible.** Like the AI layer: off by default, its image pinned and checked weekly, its failure
   modes tested in CI against a real broker.

**Decision.**

* **Broker:** `apache/kafka:4.3.2`, single-node KRaft (no ZooKeeper), configured as the official single-node
  example, under the compose profile `streaming` (`make up-streaming`). Data in the named volume `kafka_data` at
  `/var/lib/kafka/data` (a `VOLUME` owned by the image's user, so the fresh volume inherits the right owner).
  `auto.create.topics.enable=false`: topics are created by the code that owns them
  (`pipelines/commons/kafka_client.ensure_topics`): `nfe.documento` (3 partitions) and `nfe.documento.dlq` (1).
  Redpanda (Kafka API, single binary) is the fallback if the image disappears, as RustFS is for the object store.
* **Producer:** `scripts/nfe/gen_nfe.py --sink kafka`. Key = access key, so every version of one note lands in the
  same partition and keeps its order; value = the XML; header `schema_version=1`. `acks=all` + idempotence: a
  producer retry never writes a message twice. Same seed, same notes as the file sink (the envelope defect has its
  own random stream), so the answer key carries over: resends, truncated XML, plus `--envelope-invalido-rate`
  (keyless messages).
* **Consumer:** `pipelines/nfe/stream_consumer.py`, a long-running Python process (`confluent-kafka`, the version
  the Airflow constraints pin) in its own service, `nfe-stream-consumer`, on the Airflow image. Not a DAG task: a
  stream is supervised by its restart policy and its committed offsets, not by a scheduler. Per micro-batch
  (`NFE_STREAM_BATCH_MAX` messages or `NFE_STREAM_BATCH_WAIT_S` seconds):
    1. envelope contract at the edge (key = 44-char access key, `schema_version`, UTF-8 body); a violation goes to
       the DLQ with its reason and never reaches the database;
    2. `ctrl.fn_nfe_ingerir_mensagens` — the same XML rule as the file path: the per-document part of the old
       function became `ctrl.fn_nfe_ingerir_xml`, which both entry points call (verified identical on the same
       input: 3 batches, 812 bronze rows, 7 rejections). Each message is stored as
       `arquivo = kafka:<topic>:p<partition>:o<offset>`, zero-padded so the silver's `arquivo desc` is offset order,
       and unique (partial index): a redelivered message is `reentregue`, never a second row;
    3. a `ctrl.nfe_stream_batch` row in the same transaction, then **DB commit**;
    4. the DLQ (contract violations + invalid XML) produced and flushed; an undelivered one raises;
    5. **offsets committed**, synchronously.

  The order is the guarantee. The offset moves only after the data and the DLQ are safe, so a crash anywhere is a
  redelivery, never a loss: the bronze is exactly-once (unique coordinate), the DLQ at-least-once. On any failure
  the process exits instead of carrying on — its in-memory position is already past the failed batch, and
  committing a later batch would skip it — and the container restarts from the last committed offset.
  `ctrl.nfe_stream_batch` has a CHECK that every message has exactly one outcome
  (`mensagens = carregadas + reentregues + rejeitadas + contrato`).
* **Transformation:** unchanged. A Kafka micro-batch is a `ctrl.nfe_lote` row with `origem = 'kafka'`, born
  `CARREGADO`; dbt (`tag:nfe`) transforms it with the file batches, by lote id (ADR 0006). In `dag_nfe`,
  `lotes_pendentes` (runner step, NONE_FAILED) sets the dbt ceiling to the highest `CARREGADO` batch of either
  origin, so a run with no file still transforms the stream, and the FileSensor waits 60 s instead of 9 min (a
  late file is the next run's, as before). Streaming ingestion, micro-batch transformation: the bronze is seconds
  behind the topic, the gold at most one `dag_nfe` run (10 min).
* **Observability:** `ctrl.nfe_stream_batch` (counts, lag after the batch, produce → bronze latency p50/max from the
  messages' own timestamps, offsets) and a heartbeat per consumer (`ctrl.nfe_stream_consumer`); views
  `obs.v_nfe_stream_batch` / `obs.v_nfe_stream_consumer` (`saude`: falhou, sem_heartbeat, parado_com_lag). The
  consumer id is `<group>@<hostname>`, so a recreated container is a new row; on start, a consumer marks the dead
  instances of its group `substituido` (a crash cannot record its own end; without this the dead row alarmed
  forever, as the first run in the lab showed). A live sibling, still beating, is left alone;
  checks `nfe_stream_consumer_unhealthy`, `nfe_stream_landed_vs_bronze` (error, tolerance 0),
  `nfe_stream_dlq_pct_last_7d`, `nfe_stream_latency_p95_last_24h`; a *Streaming* row on the NF-e board.

**Consequences.**

* +1 broker (~1 GB with a 512 MB heap) and one consumer process, only with `--profile streaming`; the base stack is
  unchanged. Rebuilding the Airflow image is needed once (`confluent-kafka` is a new requirement).
* CI runs the real broker (service container in `data-integration`): generator → topic → consumer
  `--until-idle` → bronze → dbt, asserting the answer key (messages confirmed by the broker = messages consumed;
  bronze rows = landed; keyless = contract; truncated quarantined), then the bronze × silver reconciliation covers
  both paths. The consumer's logic is unit-tested with a fake broker against a real Postgres, including the crash
  between the DB commit and the offset commit (verified to fail if the order is inverted).
* Not covered (on purpose, for now): NF-e events (cancellation, correction letter) — the natural out-of-order
  stream, and a dbt change (`nfe_evento`, status per note); Schema Registry / Avro (the envelope is a header and a
  regex); CDC (Debezium). Each would be its own decision.
* The development session that wrote this had no Docker daemon and no reachable broker: the broker configuration
  comes from the official example and Dockerfile, the consumer was tested with the fake broker, and the first
  real run is CI's.
