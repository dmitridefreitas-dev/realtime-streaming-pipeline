-- Schema for the real-time streaming pipeline.
-- Loaded automatically by the postgres image on first boot
-- (mounted into /docker-entrypoint-initdb.d/).

-- Raw event landing table: every event the consumer ingests, appended as-is.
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
    event_ts      TIMESTAMPTZ,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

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
