# StreamScope: A Real-Time Media Streaming Analytics Pipeline

**Author:** Dmitri De Freitas
**Field:** Streaming Data Engineering
**Stack:** Apache Kafka, Python, PostgreSQL, FastAPI, Docker Compose

---

## 1. Problem

Modern streaming platforms emit a continuous firehose of playback telemetry:
every play, pause, seek, rebuffer, and error from every client device. To keep a
service healthy and to inform product and content decisions, that raw event
stream has to be ingested, aggregated, and surfaced as metrics in near real
time.

This project builds an end-to-end pipeline that reproduces that shape at a
laptop scale. It generates a synthetic playback-event stream, moves it through a
Kafka topic, aggregates it in a stream consumer, persists rollups to PostgreSQL,
and serves a live dashboard. The whole system starts with one command and
requires no manual setup beyond Docker.

## 2. Goals

- Model an event-driven architecture with a clean producer/broker/consumer split.
- Perform continuous aggregation, not batch recomputation.
- Persist to a serving store that a downstream API can query cheaply.
- Package every component as a container and orchestrate the whole thing with
  Docker Compose, including correct startup ordering.
- Provide a live, visual dashboard suitable for a demo.

## 3. Architecture

```
 producer  ->  Kafka (KRaft)  ->  consumer  ->  PostgreSQL  ->  FastAPI  ->  browser
 20 evt/s      playback-events    5s flush      raw + rollups    :8000       live UI
```

The system is five containers:

1. **Producer** - a Python service that emits synthetic playback events
   (play, pause, resume, seek, buffer, complete, error) as JSON, keyed by
   `content_id` so all events for a title map to the same Kafka partition.
2. **Kafka** - a single-node broker running in KRaft mode (no ZooKeeper) with a
   three-partition `playback-events` topic.
3. **Consumer** - a Python service that polls the topic, accumulates counters in
   memory, and flushes rollups to Postgres on a fixed interval.
4. **PostgreSQL** - the serving store, holding a raw event table and two rollup
   tables (per title and per region).
5. **FastAPI** - a serving layer exposing JSON metrics endpoints and a live HTML
   dashboard.

Compose health checks and `depends_on` conditions ensure Kafka and Postgres are
healthy before the producer, consumer, and API start, which removes the classic
"application raced the database" startup failure.

## 4. Data model

**playback_events_raw** - append-only landing table for every ingested event,
indexed on `content_id`, `region`, and `event_ts`.

**content_metrics** - one row per title with additive counters: total events,
plays, completes, buffers, errors, and a running bitrate sum (average is derived
at read time). Primary key `content_id`.

**region_metrics** - one row per region with total events, buffers, errors, and
a running bitrate sum. Primary key `region`.

Keeping a running `sum_bitrate` plus an event count, rather than a stored
average, avoids the classic "average of averages" error and lets the API compute
an exact mean with a single division.

## 5. Aggregation strategy

The consumer uses a buffered, interval-flush loop:

1. `poll()` Kafka for up to 500 records per cycle.
2. For each event, update in-memory dictionaries keyed by title and region.
3. Every `FLUSH_INTERVAL_SECONDS`, open one transaction and:
   - bulk-insert the raw events with `execute_values`, and
   - upsert both rollup tables with
     `INSERT ... ON CONFLICT (key) DO UPDATE SET col = table.col + excluded.col`.
4. Commit, clear the buffers, and repeat.

This is deliberately additive. Reads never re-scan the raw table; the rollup
tables always hold the current running total, so dashboard queries are
proportional to the number of titles and regions, not to the number of events
ingested.

## 6. Serving layer

FastAPI exposes:

- `GET /health` - liveness plus a Postgres reachability probe.
- `GET /api/summary` - global counters.
- `GET /api/top-content?limit=N` - top titles by activity, with completion
  percentage and average bitrate computed in SQL.
- `GET /api/regions` - per-region volume and buffer rate.
- `GET /` - a single-page dashboard that polls the JSON endpoints every two
  seconds and renders summary cards, a top-content table, and a per-region
  quality panel.

## 7. Design decisions and trade-offs

- **KRaft over ZooKeeper.** Fewer containers, simpler operational surface, and it
  matches the direction of modern Kafka.
- **Additive upserts over recompute.** O(titles) reads instead of O(events).
- **Per-request DB connections in the API.** Simple and correct for demo load; a
  connection pool is the first thing to add for real throughput.
- **JSON on the wire.** Human-readable and dependency-free for a demo; a schema
  registry with Avro or Protobuf would follow in production.
- **Synthetic producer.** Removes any external dependency so the project is fully
  reproducible from a single `docker compose up`.

## 8. How to run

```
docker compose up --build
# open http://localhost:8000
```

Tune load and cadence via environment variables:

```
EVENTS_PER_SECOND=100 FLUSH_INTERVAL_SECONDS=2 docker compose up --build
```

Tear down, including the Postgres volume:

```
docker compose down -v
```

## 9. Limitations and next steps

The in-process aggregation is intentionally simple. The natural production
evolution is:

- Replace the hand-rolled consumer with **Kafka Streams, Apache Flink, or Spark
  Structured Streaming** for true event-time windowing, watermarks, and
  horizontal scale.
- Add a **schema registry** and a binary serialization format.
- Introduce a **connection pool** and read replicas at the serving tier.
- Add **observability**: Prometheus metrics for consumer lag and throughput,
  visualized in Grafana.
- Move to **exactly-once** delivery with a transactional consumer and idempotent
  writes.

## 10. Summary

StreamScope is a compact but complete streaming data pipeline: an event
producer, a Kafka backbone, a stream aggregator, a relational serving store, and
a live API and dashboard, all containerized and orchestrated so it comes up with
a single command. It demonstrates the core competencies of streaming data
engineering: event-driven design, continuous aggregation, sensible data
modeling, and clean containerized delivery.
