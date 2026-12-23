-- Valid events that were accepted into an open window.
-- event_id is the idempotency key for consumer retries.
CREATE TABLE events (
    event_id TEXT PRIMARY KEY,
    entity_id TEXT NOT NULL,
    event_ts TIMESTAMPTZ NOT NULL,
    value DOUBLE PRECISION NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX events_entity_ts_idx ON events (entity_id, event_ts);
CREATE INDEX events_ts_idx ON events (event_ts);

-- One row per (entity, tumbling window).  The aggregate is always recomputed
-- from events and upserted, so replaying the same inputs cannot change it.
CREATE TABLE window_results (
    entity_id TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    event_count BIGINT NOT NULL CHECK (event_count > 0),
    value_sum DOUBLE PRECISION NOT NULL,
    value_avg DOUBLE PRECISION NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (entity_id, window_start)
);

-- Valid events that arrived after their window had already closed.  They are
-- kept separately and are never mixed into window_results.
CREATE TABLE late_events (
    event_id TEXT PRIMARY KEY,
    entity_id TEXT NOT NULL,
    event_ts TIMESTAMPTZ NOT NULL,
    value DOUBLE PRECISION NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    arrival_max_event_ts TIMESTAMPTZ NOT NULL,
    watermark_at_arrival TIMESTAMPTZ NOT NULL,
    reason TEXT NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Every invalid or malformed message, with the raw payload and why it failed.
-- message_id comes from the producer's Kafka header (the simulator's source
-- event id), so replaying the same deterministic stream at new Kafka offsets
-- cannot create duplicate dead letters.  Consumer retries re-send the same
-- Kafka offsets and message_id, which is also idempotent.
CREATE TABLE dead_letters (
    id BIGSERIAL PRIMARY KEY,
    message_id TEXT NOT NULL UNIQUE,
    topic TEXT NOT NULL,
    partition_no INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    raw_payload TEXT NOT NULL,
    reason TEXT NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX dead_letters_position_idx
    ON dead_letters (topic, partition_no, kafka_offset);

-- Highest valid event time observed per entity (the Kafka message key).
-- Persisting it means a consumer restart keeps the same event-time watermark
-- it had before the restart.  Window closure is per entity, so a fast entity
-- can never close a slower entity's window.
CREATE TABLE watermark_state (
    entity_id TEXT PRIMARY KEY,
    max_event_ts TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per consumed batch, used for the throughput measurement section.
CREATE TABLE consumer_metrics (
    id BIGSERIAL PRIMARY KEY,
    measured_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    records_total BIGINT NOT NULL,
    batch_records BIGINT NOT NULL,
    batch_seconds DOUBLE PRECISION NOT NULL CHECK (batch_seconds > 0),
    records_per_second DOUBLE PRECISION NOT NULL
);

COMMENT ON TABLE events IS 'Accepted valid events, deduplicated by event_id';
COMMENT ON TABLE window_results IS 'Idempotent tumbling-window aggregates per entity';
COMMENT ON TABLE late_events IS 'Valid events that arrived after their window closed';
COMMENT ON TABLE dead_letters IS 'Invalid or malformed messages with rejection reasons';
COMMENT ON TABLE watermark_state IS 'Persisted per-entity event-time watermark input';
COMMENT ON TABLE consumer_metrics IS 'Per-batch throughput samples';
