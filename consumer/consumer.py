"""Streaming aggregation consumer.

Reads playback events from Kafka, buffers them in memory, and every
FLUSH_INTERVAL_SECONDS it:

  1. bulk-inserts the raw events into `playback_events_raw`, and
  2. upserts rolled-up counters into `content_metrics` and `region_metrics`.

The upserts are additive (ON CONFLICT ... DO UPDATE SET col = col + excluded.col)
so the rollup tables hold a running total that the API can read cheaply.
"""
import json
import os
import time
from collections import defaultdict

import psycopg2
from psycopg2.extras import execute_values

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "playback-events")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "metrics-consumer")
FLUSH_INTERVAL = float(os.getenv("FLUSH_INTERVAL_SECONDS", "5"))

PG = dict(
    host=os.getenv("POSTGRES_HOST", "localhost"),
    port=int(os.getenv("POSTGRES_PORT", "5432")),
    user=os.getenv("POSTGRES_USER", "streamscope"),
    password=os.getenv("POSTGRES_PASSWORD", "streamscope"),
    dbname=os.getenv("POSTGRES_DB", "streamscope"),
)


def connect_kafka():
    while True:
        try:
            consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=BOOTSTRAP,
                group_id=GROUP_ID,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
            )
            print(f"[consumer] connected to Kafka at {BOOTSTRAP}", flush=True)
            return consumer
        except NoBrokersAvailable:
            print("[consumer] Kafka not ready, retrying in 3s...", flush=True)
            time.sleep(3)


def connect_pg():
    while True:
        try:
            conn = psycopg2.connect(**PG)
            conn.autocommit = False
            print(f"[consumer] connected to Postgres at {PG['host']}:{PG['port']}", flush=True)
            return conn
        except psycopg2.OperationalError as exc:
            print(f"[consumer] Postgres not ready ({exc}); retrying in 3s...", flush=True)
            time.sleep(3)


def _new_content_row():
    return {
        "content_title": "",
        "total_events": 0,
        "plays": 0,
        "completes": 0,
        "buffers": 0,
        "errors": 0,
        "sum_bitrate": 0,
    }


def _new_region_row():
    return {"total_events": 0, "buffers": 0, "errors": 0, "sum_bitrate": 0}


def flush(conn, raw_events, content_agg, region_agg):
    """Persist one batch to Postgres inside a single transaction."""
    if not raw_events:
        return 0

    with conn.cursor() as cur:
        # 1. raw events
        execute_values(
            cur,
            """
            INSERT INTO playback_events_raw
                (event_id, user_id, session_id, content_id, content_title,
                 event_type, device, region, bitrate_kbps, buffer_ms,
                 position_s, event_ts)
            VALUES %s
            """,
            [
                (
                    e["event_id"], e["user_id"], e["session_id"], e["content_id"],
                    e["content_title"], e["event_type"], e["device"], e["region"],
                    e["bitrate_kbps"], e["buffer_ms"], e["position_s"], e["event_ts"],
                )
                for e in raw_events
            ],
        )

        # 2. content rollup (additive upsert)
        execute_values(
            cur,
            """
            INSERT INTO content_metrics
                (content_id, content_title, total_events, plays, completes,
                 buffers, errors, sum_bitrate)
            VALUES %s
            ON CONFLICT (content_id) DO UPDATE SET
                content_title = EXCLUDED.content_title,
                total_events  = content_metrics.total_events + EXCLUDED.total_events,
                plays         = content_metrics.plays        + EXCLUDED.plays,
                completes     = content_metrics.completes    + EXCLUDED.completes,
                buffers       = content_metrics.buffers      + EXCLUDED.buffers,
                errors        = content_metrics.errors       + EXCLUDED.errors,
                sum_bitrate   = content_metrics.sum_bitrate  + EXCLUDED.sum_bitrate,
                updated_at    = now()
            """,
            [
                (
                    cid, v["content_title"], v["total_events"], v["plays"],
                    v["completes"], v["buffers"], v["errors"], v["sum_bitrate"],
                )
                for cid, v in content_agg.items()
            ],
        )

        # 3. region rollup (additive upsert)
        execute_values(
            cur,
            """
            INSERT INTO region_metrics
                (region, total_events, buffers, errors, sum_bitrate)
            VALUES %s
            ON CONFLICT (region) DO UPDATE SET
                total_events = region_metrics.total_events + EXCLUDED.total_events,
                buffers      = region_metrics.buffers      + EXCLUDED.buffers,
                errors       = region_metrics.errors       + EXCLUDED.errors,
                sum_bitrate  = region_metrics.sum_bitrate  + EXCLUDED.sum_bitrate,
                updated_at   = now()
            """,
            [
                (r, v["total_events"], v["buffers"], v["errors"], v["sum_bitrate"])
                for r, v in region_agg.items()
            ],
        )

    conn.commit()
    return len(raw_events)


def accumulate(event, raw_events, content_agg, region_agg):
    raw_events.append(event)

    etype = event["event_type"]
    bitrate = int(event["bitrate_kbps"])

    c = content_agg[event["content_id"]]
    c["content_title"] = event["content_title"]
    c["total_events"] += 1
    c["sum_bitrate"] += bitrate
    if etype == "play":
        c["plays"] += 1
    elif etype == "complete":
        c["completes"] += 1
    elif etype == "buffer":
        c["buffers"] += 1
    elif etype == "error":
        c["errors"] += 1

    r = region_agg[event["region"]]
    r["total_events"] += 1
    r["sum_bitrate"] += bitrate
    if etype == "buffer":
        r["buffers"] += 1
    elif etype == "error":
        r["errors"] += 1


def main():
    consumer = connect_kafka()
    conn = connect_pg()

    raw_events = []
    content_agg = defaultdict(_new_content_row)
    region_agg = defaultdict(_new_region_row)
    last_flush = time.monotonic()
    total_persisted = 0

    print(f"[consumer] aggregating; flushing every {FLUSH_INTERVAL}s", flush=True)

    while True:
        records = consumer.poll(timeout_ms=1000, max_records=500)
        for _tp, messages in records.items():
            for message in messages:
                accumulate(message.value, raw_events, content_agg, region_agg)

        if time.monotonic() - last_flush >= FLUSH_INTERVAL and raw_events:
            try:
                n = flush(conn, raw_events, content_agg, region_agg)
                total_persisted += n
                print(f"[consumer] flushed {n} events (total {total_persisted})", flush=True)
            except psycopg2.Error as exc:
                print(f"[consumer] flush failed, rolling back: {exc}", flush=True)
                conn.rollback()
            finally:
                raw_events.clear()
                content_agg.clear()
                region_agg.clear()
                last_flush = time.monotonic()


if __name__ == "__main__":
    main()
