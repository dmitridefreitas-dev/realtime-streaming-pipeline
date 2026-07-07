-- Schema for the real-time streaming pipeline (v2).
-- Loaded automatically by the postgres image on first boot
-- (mounted into /docker-entrypoint-initdb.d/).

-- ---------------------------------------------------------------------------
-- Raw event landing table. UNIQUE(event_id) makes ingestion idempotent:
-- replayed events (at-least-once delivery) are rejected by ON CONFLICT,
-- and the consumer derives its rollups ONLY from newly admitted rows, so
-- the whole pipeline is effectively exactly-once.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS playback_events_raw (
    id            BIGSERIAL PRIMARY KEY,
    event_id      UUID        NOT NULL,
    user_id       TEXT,
    session_id    TEXT,
    content_id    TEXT,
    content_title TEXT,
    event_type    TEXT,
    device        TEXT,
    region        TEXT,
    bitrate_kbps  INTEGER,
    buffer_ms     INTEGER,
    position_s    REAL,
    latency_ms    INTEGER,        -- produce -> consume latency, stamped by the consumer
    event_ts      TIMESTAMPTZ,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_raw_event_id ON playback_events_raw (event_id);
CREATE INDEX IF NOT EXISTS idx_raw_content ON playback_events_raw (content_id);
CREATE INDEX IF NOT EXISTS idx_raw_region  ON playback_events_raw (region);
CREATE INDEX IF NOT EXISTS idx_raw_ts      ON playback_events_raw (event_ts DESC);

-- Per-title rollup. Additive counters maintained by the consumer.
CREATE TABLE IF NOT EXISTS content_metrics (
    content_id    TEXT PRIMARY KEY,
    content_title TEXT,
    total_events  BIGINT      NOT NULL DEFAULT 0,
    plays         BIGINT      NOT NULL DEFAULT 0,
    completes     BIGINT      NOT NULL DEFAULT 0,
    buffers       BIGINT      NOT NULL DEFAULT 0,
    errors        BIGINT      NOT NULL DEFAULT 0,
    sum_bitrate   BIGINT      NOT NULL DEFAULT 0,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Per-region rollup. Powers the "quality by region" panel.
CREATE TABLE IF NOT EXISTS region_metrics (
    region        TEXT PRIMARY KEY,
    total_events  BIGINT      NOT NULL DEFAULT 0,
    buffers       BIGINT      NOT NULL DEFAULT 0,
    errors        BIGINT      NOT NULL DEFAULT 0,
    sum_bitrate   BIGINT      NOT NULL DEFAULT 0,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Event-time tumbling windows (fixed 60s buckets, keyed by event_ts).
-- Because the upsert is additive and keyed on window_start, a late event
-- lands in the correct historical bucket rather than "now" - this is what
-- event-time (as opposed to processing-time) windowing means.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS window_metrics (
    window_start   TIMESTAMPTZ PRIMARY KEY,
    total_events   BIGINT      NOT NULL DEFAULT 0,
    plays          BIGINT      NOT NULL DEFAULT 0,
    completes      BIGINT      NOT NULL DEFAULT 0,
    buffers        BIGINT      NOT NULL DEFAULT 0,
    errors         BIGINT      NOT NULL DEFAULT 0,
    sum_bitrate    BIGINT      NOT NULL DEFAULT 0,
    sum_latency_ms BIGINT      NOT NULL DEFAULT 0,
    latency_count  BIGINT      NOT NULL DEFAULT 0,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_window_start ON window_metrics (window_start DESC);

-- ---------------------------------------------------------------------------
-- Per-consumer pipeline stats. Keyed by consumer_id (container hostname) so
-- that a scaled-out consumer group (N replicas) each report independently and
-- the API can aggregate throughput across the group.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS pipeline_stats (
    consumer_id      TEXT PRIMARY KEY,
    throughput_eps   DOUBLE PRECISION NOT NULL DEFAULT 0,
    p50_latency_ms   DOUBLE PRECISION NOT NULL DEFAULT 0,
    p95_latency_ms   DOUBLE PRECISION NOT NULL DEFAULT 0,
    p99_latency_ms   DOUBLE PRECISION NOT NULL DEFAULT 0,
    events_processed BIGINT           NOT NULL DEFAULT 0,
    updated_at       TIMESTAMPTZ      NOT NULL DEFAULT now()
);
