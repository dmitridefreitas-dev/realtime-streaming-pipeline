"""Streaming aggregation consumer (v2).

Reads playback events from Kafka and, on a fixed interval, atomically:

  1. idempotently bulk-inserts raw events (ON CONFLICT (event_id) DO NOTHING),
  2. derives rollups ONLY from the newly admitted rows (effectively
     exactly-once, since replays are rejected at the raw layer),
  3. maintains additive per-title, per-region, and event-time WINDOW rollups,
  4. measures produce->consume latency and publishes p50/p95/p99 + throughput.

It also exposes Prometheus metrics (throughput, dedupe count, e2e latency
histogram, consumer lag, flush duration) on PROM_PORT for scraping, and is
safe to run as a scaled consumer group: each replica reports under its own
hostname in `pipeline_stats`.
"""
import json
import os
import socket
import time
from bisect import insort
from collections import defaultdict, deque
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import execute_values

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from prometheus_client import Counter, Gauge, Histogram, start_http_server

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "playback-events")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "metrics-consumer")
FLUSH_INTERVAL = float(os.getenv("FLUSH_INTERVAL_SECONDS", "5"))
WINDOW_SECONDS = int(os.getenv("WINDOW_SECONDS", "60"))
PROM_PORT = int(os.getenv("PROM_PORT", "9100"))
CONSUMER_ID = os.getenv("HOSTNAME", socket.gethostname())
LATENCY_RESERVOIR = int(os.getenv("LATENCY_RESERVOIR", "5000"))

PG = dict(
    host=os.getenv("POSTGRES_HOST", "localhost"),
    port=int(os.getenv("POSTGRES_PORT", "5432")),
    user=os.getenv("POSTGRES_USER", "streamscope"),
    password=os.getenv("POSTGRES_PASSWORD", "streamscope"),
    dbname=os.getenv("POSTGRES_DB", "streamscope"),
)

# ---- Prometheus metrics -----------------------------------------------------
M_CONSUMED = Counter("rsp_events_consumed_total", "Events consumed from Kafka")
M_ADMITTED = Counter("rsp_events_admitted_total", "New events admitted (post-dedupe)")
M_DEDUPED = Counter("rsp_events_deduped_total", "Duplicate events rejected at raw layer")
M_LATENCY = Histogram(
    "rsp_e2e_latency_ms", "Produce-to-consume latency (ms)",
    buckets=(5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000),
)
M_LAG = Gauge("rsp_consumer_lag", "Sum of consumer lag across assigned partitions")
M_FLUSH = Gauge("rsp_flush_duration_seconds", "Duration of the last Postgres flush")
M_THROUGHPUT = Gauge("rsp_throughput_eps", "Events admitted per second (last flush)")


def connect_kafka():
    while True:
        try:
            consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=BOOTSTRAP,
                group_id=GROUP_ID,
                auto_offset_reset="earliest",
                enable_auto_commit=False,  # commit manually, only after the DB flush
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
            )
            print(f"[consumer:{CONSUMER_ID}] connected to Kafka at {BOOTSTRAP}", flush=True)
            return consumer
        except NoBrokersAvailable:
            print("[consumer] Kafka not ready, retrying in 3s...", flush=True)
            time.sleep(3)


def connect_pg():
    while True:
        try:
            conn = psycopg2.connect(**PG)
            conn.autocommit = False
            print(f"[consumer:{CONSUMER_ID}] connected to Postgres", flush=True)
            return conn
        except psycopg2.OperationalError as exc:
            print(f"[consumer] Postgres not ready ({exc}); retrying in 3s...", flush=True)
            time.sleep(3)


def window_start_of(event_ts_iso):
    """Floor an ISO-8601 timestamp to the start of its tumbling window."""
    dt = datetime.fromisoformat(event_ts_iso)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    epoch = int(dt.timestamp())
    floored = epoch - (epoch % WINDOW_SECONDS)
    return datetime.fromtimestamp(floored, tz=timezone.utc)


def percentile(sorted_samples, pct):
    if not sorted_samples:
        return 0.0
    k = (len(sorted_samples) - 1) * (pct / 100.0)
    lo = int(k)
    hi = min(lo + 1, len(sorted_samples) - 1)
    frac = k - lo
    return sorted_samples[lo] * (1 - frac) + sorted_samples[hi] * frac


def _new_content_row():
    return {"content_title": "", "total_events": 0, "plays": 0,
            "completes": 0, "buffers": 0, "errors": 0, "sum_bitrate": 0}


def _new_region_row():
    return {"total_events": 0, "buffers": 0, "errors": 0, "sum_bitrate": 0}


def _new_window_row():
    return {"total_events": 0, "plays": 0, "completes": 0, "buffers": 0,
            "errors": 0, "sum_bitrate": 0, "sum_latency_ms": 0, "latency_count": 0}


def insert_raw_returning_new(cur, batch):
    """Insert raw events idempotently; return the set of event_ids actually
    admitted (i.e. not duplicates). Rollups are derived from these only."""
    rows = execute_values(
        cur,
        """
        INSERT INTO playback_events_raw
            (event_id, user_id, session_id, content_id, content_title,
             event_type, device, region, bitrate_kbps, buffer_ms,
             position_s, latency_ms, event_ts)
        VALUES %s
        ON CONFLICT (event_id) DO NOTHING
        RETURNING event_id
        """,
        [
            (
                e["event_id"], e["user_id"], e["session_id"], e["content_id"],
                e["content_title"], e["event_type"], e["device"], e["region"],
                e["bitrate_kbps"], e["buffer_ms"], e["position_s"],
                e["latency_ms"], e["event_ts"],
            )
            for e in batch
        ],
        fetch=True,
    )
    return {str(r[0]) for r in rows}


def aggregate(events):
    content_agg = defaultdict(_new_content_row)
    region_agg = defaultdict(_new_region_row)
    window_agg = defaultdict(_new_window_row)

    for e in events:
        etype = e["event_type"]
        bitrate = int(e["bitrate_kbps"])
        latency = int(e["latency_ms"])

        c = content_agg[e["content_id"]]
        c["content_title"] = e["content_title"]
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

        r = region_agg[e["region"]]
        r["total_events"] += 1
        r["sum_bitrate"] += bitrate
        if etype == "buffer":
            r["buffers"] += 1
        elif etype == "error":
            r["errors"] += 1

        w = window_agg[window_start_of(e["event_ts"])]
        w["total_events"] += 1
        w["sum_bitrate"] += bitrate
        w["sum_latency_ms"] += latency
        w["latency_count"] += 1
        if etype == "play":
            w["plays"] += 1
        elif etype == "complete":
            w["completes"] += 1
        elif etype == "buffer":
            w["buffers"] += 1
        elif etype == "error":
            w["errors"] += 1

    return content_agg, region_agg, window_agg


def flush(conn, batch, latency_samples, stats):
    """Persist one batch in a single transaction. Returns count admitted."""
    started = time.monotonic()
    with conn.cursor() as cur:
        admitted_ids = insert_raw_returning_new(cur, batch)
        new_events = [e for e in batch if e["event_id"] in admitted_ids]

        deduped = len(batch) - len(new_events)
        if deduped:
            M_DEDUPED.inc(deduped)

        if new_events:
            content_agg, region_agg, window_agg = aggregate(new_events)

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
                    (cid, v["content_title"], v["total_events"], v["plays"],
                     v["completes"], v["buffers"], v["errors"], v["sum_bitrate"])
                    for cid, v in content_agg.items()
                ],
            )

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

            execute_values(
                cur,
                """
                INSERT INTO window_metrics
                    (window_start, total_events, plays, completes, buffers,
                     errors, sum_bitrate, sum_latency_ms, latency_count)
                VALUES %s
                ON CONFLICT (window_start) DO UPDATE SET
                    total_events   = window_metrics.total_events   + EXCLUDED.total_events,
                    plays          = window_metrics.plays          + EXCLUDED.plays,
                    completes      = window_metrics.completes      + EXCLUDED.completes,
                    buffers        = window_metrics.buffers        + EXCLUDED.buffers,
                    errors         = window_metrics.errors         + EXCLUDED.errors,
                    sum_bitrate    = window_metrics.sum_bitrate    + EXCLUDED.sum_bitrate,
                    sum_latency_ms = window_metrics.sum_latency_ms + EXCLUDED.sum_latency_ms,
                    latency_count  = window_metrics.latency_count  + EXCLUDED.latency_count,
                    updated_at     = now()
                """,
                [
                    (ws, v["total_events"], v["plays"], v["completes"], v["buffers"],
                     v["errors"], v["sum_bitrate"], v["sum_latency_ms"], v["latency_count"])
                    for ws, v in window_agg.items()
                ],
            )

        # publish this consumer's latency percentiles + throughput
        elapsed = max(time.monotonic() - stats["last_flush"], 1e-6)
        throughput = len(new_events) / elapsed
        ordered = sorted(latency_samples)
        p50 = percentile(ordered, 50)
        p95 = percentile(ordered, 95)
        p99 = percentile(ordered, 99)
        stats["events_processed"] += len(new_events)

        cur.execute(
            """
            INSERT INTO pipeline_stats
                (consumer_id, throughput_eps, p50_latency_ms, p95_latency_ms,
                 p99_latency_ms, events_processed, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, now())
            ON CONFLICT (consumer_id) DO UPDATE SET
                throughput_eps   = EXCLUDED.throughput_eps,
                p50_latency_ms   = EXCLUDED.p50_latency_ms,
                p95_latency_ms   = EXCLUDED.p95_latency_ms,
                p99_latency_ms   = EXCLUDED.p99_latency_ms,
                events_processed = EXCLUDED.events_processed,
                updated_at       = now()
            """,
            (CONSUMER_ID, throughput, p50, p95, p99, stats["events_processed"]),
        )

    conn.commit()

    M_THROUGHPUT.set(throughput)
    M_FLUSH.set(time.monotonic() - started)
    if new_events:
        M_ADMITTED.inc(len(new_events))
    return len(new_events)


def update_lag(consumer):
    """Best-effort consumer-lag gauge across assigned partitions."""
    try:
        partitions = consumer.assignment()
        if not partitions:
            return
        end_offsets = consumer.end_offsets(list(partitions))
        lag = 0
        for tp in partitions:
            pos = consumer.position(tp)
            lag += max(0, end_offsets.get(tp, pos) - pos)
        M_LAG.set(lag)
    except Exception:
        pass  # lag is diagnostic; never let it break the loop


def main():
    start_http_server(PROM_PORT)
    print(f"[consumer:{CONSUMER_ID}] Prometheus metrics on :{PROM_PORT}", flush=True)

    consumer = connect_kafka()
    conn = connect_pg()

    batch = []
    latency_samples = deque(maxlen=LATENCY_RESERVOIR)
    stats = {"events_processed": 0, "last_flush": time.monotonic()}

    print(
        f"[consumer:{CONSUMER_ID}] group={GROUP_ID}, {WINDOW_SECONDS}s windows, "
        f"flushing every {FLUSH_INTERVAL}s",
        flush=True,
    )

    while True:
        records = consumer.poll(timeout_ms=1000, max_records=500)
        now = datetime.now(timezone.utc)
        for _tp, messages in records.items():
            for message in messages:
                event = message.value
                # stamp produce->consume latency using event_ts
                try:
                    produced = datetime.fromisoformat(event["event_ts"])
                    if produced.tzinfo is None:
                        produced = produced.replace(tzinfo=timezone.utc)
                    latency_ms = max(0, int((now - produced).total_seconds() * 1000))
                except (KeyError, ValueError):
                    latency_ms = 0
                event["latency_ms"] = latency_ms
                latency_samples.append(latency_ms)
                M_LATENCY.observe(latency_ms)
                M_CONSUMED.inc()
                batch.append(event)

        if time.monotonic() - stats["last_flush"] >= FLUSH_INTERVAL and batch:
            try:
                n = flush(conn, batch, latency_samples, stats)
                # Commit Kafka offsets ONLY after Postgres has durably committed.
                # On a crash between the two, events replay and are rejected by
                # the UNIQUE(event_id) constraint -> effectively exactly-once.
                consumer.commit()
                print(f"[consumer:{CONSUMER_ID}] flushed {n} new events "
                      f"(total {stats['events_processed']})", flush=True)
            except psycopg2.Error as exc:
                print(f"[consumer] flush failed, rolling back: {exc}", flush=True)
                conn.rollback()
            finally:
                batch.clear()
                stats["last_flush"] = time.monotonic()
            update_lag(consumer)


if __name__ == "__main__":
    main()
