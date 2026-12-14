-- ============================================================================
-- NF-e streaming (ADR 0023): what the Kafka consumer did, micro-batch by micro-batch, and whether it is alive.
-- Written by pipelines/nfe/stream_consumer.py; read by the NF-e board and checks.yml (pipeline nfe).
-- Idempotent: applied on an empty volume and re-applied by dag_setup_infrastructure / make db-bootstrap.
-- ============================================================================

-- One row per micro-batch, written in the SAME transaction as its bronze rows (the batch and its data commit
-- together, then the DLQ is flushed, then the offsets are committed).
CREATE TABLE IF NOT EXISTS ctrl.nfe_stream_batch (
    batch_id        bigserial   PRIMARY KEY,
    consumer        text        NOT NULL,             -- <group.id>@<host>
    lote_id         bigint      REFERENCES ctrl.nfe_lote (lote_id),   -- NULL: only envelope violations, no lote
    mensagens       int         NOT NULL,
    carregadas      int         NOT NULL,             -- new rows in landing_nfe.nfe_xml
    reentregues     int         NOT NULL,             -- already in the bronze (redelivery after a crash)
    rejeitadas      int         NOT NULL,             -- invalid XML (the bronze's own rule): to the DLQ
    contrato        int         NOT NULL,             -- invalid envelope (no key, unknown schema): DLQ, never in the DB
    lag             bigint,                           -- messages still in the topic after this batch
    latencia_p50_ms bigint,                           -- message timestamp (produce) -> bronze commit
    latencia_max_ms bigint,
    offsets         jsonb,                            -- {"<partition>": next offset committed}
    duracao_ms      int,
    registrado_em   timestamptz NOT NULL DEFAULT now(),
    -- the consumer's invariant, enforced by the DB: every message of the batch has exactly one outcome
    CONSTRAINT ck_nfe_stream_batch_desfecho CHECK (mensagens = carregadas + reentregues + rejeitadas + contrato)
);
CREATE INDEX IF NOT EXISTS ix_nfe_stream_batch_tempo ON ctrl.nfe_stream_batch (registrado_em);

-- One row per consumer: the heartbeat (updated on every poll, idle or not, at most every few seconds).
-- The id is <group>@<hostname>, and a recreated container has a new hostname: the old row is left behind. A crash
-- cannot record its own death, so the successor does it on start: 'substituido' (pipelines/nfe/stream_consumer.py,
-- retire_predecessors). Without that, a dead instance stays 'consumindo' forever and alarms forever.
CREATE TABLE IF NOT EXISTS ctrl.nfe_stream_consumer (
    consumer        text        PRIMARY KEY,
    grupo           text        NOT NULL,
    topico          text        NOT NULL,
    iniciado_em     timestamptz NOT NULL,
    heartbeat_em    timestamptz NOT NULL,
    lag             bigint,
    status          text        NOT NULL,
    mensagem        text
);
-- named, and re-created on every apply, so a volume created before 'substituido' existed gets the new list
ALTER TABLE ctrl.nfe_stream_consumer DROP CONSTRAINT IF EXISTS nfe_stream_consumer_status_check;
ALTER TABLE ctrl.nfe_stream_consumer ADD CONSTRAINT nfe_stream_consumer_status_check
    CHECK (status IN ('consumindo', 'parado', 'falhou', 'substituido'));

-- ----------------------------------------------------------------------------
-- Observability (Grafana reads obs.*)
-- ----------------------------------------------------------------------------
CREATE OR REPLACE VIEW obs.v_nfe_stream_batch AS
SELECT b.batch_id, b.consumer, b.lote_id, b.mensagens, b.carregadas, b.reentregues, b.rejeitadas, b.contrato,
       b.rejeitadas + b.contrato AS dlq,
       b.lag, b.latencia_p50_ms, b.latencia_max_ms, b.duracao_ms, b.registrado_em,
       l.status AS status_lote
FROM ctrl.nfe_stream_batch b
LEFT JOIN ctrl.nfe_lote l ON l.lote_id = b.lote_id;

-- saude: 'parado' with lag > 0 is work left behind; no heartbeat for 2 minutes while 'consumindo' is a dead process;
-- 'substituido' is a dead instance whose group a newer one took over (history, not a problem)
CREATE OR REPLACE VIEW obs.v_nfe_stream_consumer AS
SELECT c.*,
       extract(epoch FROM now() - c.heartbeat_em) AS seg_sem_heartbeat,
       CASE WHEN c.status = 'falhou' THEN 'falhou'
            WHEN c.status = 'consumindo' AND c.heartbeat_em < now() - interval '2 minutes' THEN 'sem_heartbeat'
            WHEN c.status = 'parado' AND coalesce(c.lag, 0) > 0 THEN 'parado_com_lag'
            ELSE c.status END AS saude
FROM ctrl.nfe_stream_consumer c;
