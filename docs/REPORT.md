# StreamScope: A Real-Time Media Streaming Analytics Pipeline

**Author:** Dmitri De Freitas
**Field:** Streaming Data Engineering
**Stack:** Apache Kafka, Python, PostgreSQL, Redis, FastAPI, Prometheus, Grafana, Docker Compose

---

## 1. Problem

Modern streaming platforms emit a continuous firehose of playback telemetry:
every play, pause, seek, rebuffer, and error from every client device. To keep a
service healthy and to inform product and content decisions, that raw event
stream has to be ingested, aggregated with correct time semantics, and surfaced
as metrics in near real time - and the system has to prove its own performance.

This project builds an end-to-end pipeline that reproduces that shape at a
laptop scale. It generates a synthetic playback-event stream, moves it through a
Kafka topic, aggregates it with event-time windowing in a scalable consumer
group, persists rollups to PostgreSQL behind a Redis cache, and serves both a
live dashboard and a Prometheus/Grafana observability stack. The whole system
starts with one command.

## 2. Goals

- Model an event-driven architecture with a clean producer/broker/consumer split.
- Aggregate on event time (not arrival time), with tumbling windows.
- Guarantee effectively exactly-once ingestion under at-least-once delivery.
- Measure and expose the pipeline's own latency and throughput.
- Scale the consumer horizontally as a Kafka consumer group.
- Package every component as a container and orchestrate the whole thing.

## 3. Architecture

```
 producer -> Kafka (KRaft) -> consumer GROUP -> PostgreSQL -> FastAPI -> browser
                                   |               ^  Redis cache (hot reads)
              Prometheus scrapes producer/consumer/api  ->  Grafana dashboards
```

Eight containers: Kafka (KRaft, no ZooKeeper), PostgreSQL, Redis, a synthetic
event producer, a scalable consumer group, a FastAPI serving layer, Prometheus,
and Grafana. Compose health checks and `depends_on` conditions ensure Kafka,
Postgres, and Redis are healthy before the producer, consumer, and API start.

## 4. Data model

- **playback_events_raw** - append-only landing table, `UNIQUE(event_id)`.
- **content_metrics / region_metrics** - additive rollups per title and region.
- **window_metrics** - event-time tumbling windows (60s), keyed on
  `window_start`, carrying counts plus a latency sum and count.
- **pipeline_stats** - per-consumer throughput and p50/p95/p99 latency, keyed on
  the consumer's hostname so a scaled group reports independently.

Rollups keep a running `sum_bitrate` and event count rather than a stored
average, avoiding the "average of averages" error; means are derived at read
time.

## 5. Event-time windowing

The consumer floors each event's `event_ts` to the start of its 60-second window
and aggregates per window. Because the upsert is additive and keyed on
`window_start`, a late or out-of-order event updates its true historical bucket
rather than the current one. This is the defining difference between event-time
and processing-time windowing, and it is what production stream processors
(Flink, Spark Structured Streaming, Kafka Streams) provide through watermarks
and allowed-lateness. The dashboard renders the recent windows as a throughput
bar series with an average-latency overlay.

## 6. Effectively exactly-once

Kafka gives at-least-once delivery, so duplicates are always possible (consumer
restart, rebalance, retry). StreamScope makes ingestion effectively exactly-once
without distributed transactions:

1. Raw inserts use `ON CONFLICT (event_id) DO NOTHING` and `RETURNING`, so only
   genuinely new events come back.
2. All rollups (content, region, window) are derived ONLY from those newly
   admitted rows, so a replayed event never double-counts.
3. Kafka offsets are committed manually, and only AFTER the Postgres transaction
   commits. A crash between the two replays the batch, which the UNIQUE
   constraint then de-duplicates.

This is simpler and more robust than XA-style two-phase commit and survives
consumer crashes and rebalances.

## 7. Latency and throughput

Every event carries the timestamp it was produced. On consume, the consumer
computes produce-to-consume latency, feeds a bounded reservoir of recent
samples, and publishes p50/p95/p99 plus throughput every flush. These land in
`pipeline_stats` (for the dashboard) and in a Prometheus histogram (for Grafana).
The dashboard's "pipeline performance" strip and the Grafana latency panel both
read from this instrumentation, so every performance claim is measured, not
assumed.

## 8. Horizontal scale-out

The consumer is a Kafka consumer group with no fixed container name or host
port, so `docker compose up --scale consumer=3` launches three replicas that
split the topic's three partitions. Each reports its own row in `pipeline_stats`;
the API sums throughput across the group and reports the group-wide latency
percentiles. Prometheus discovers every replica through DNS service discovery, so
the observability stack scales with the group automatically.

## 9. Serving layer and caching

FastAPI serves JSON metrics and the dashboard. Two performance choices matter:

- **Connection pooling.** A `ThreadedConnectionPool` replaces the per-request
  connect/teardown, removing a TCP + auth handshake from every dashboard poll.
- **Read-through Redis cache.** Hot dashboard queries are cached with a short
  TTL. The cache is an optimization, not a dependency: if Redis is unreachable
  the API transparently falls back to Postgres.

Endpoints: `/health`, `/metrics`, `/api/summary`, `/api/top-content`,
`/api/regions`, `/api/windows` (trend), and `/api/latency` (group percentiles).

## 10. Observability

Prometheus scrapes the producer, every consumer replica, and the API. Metrics
include events produced/consumed, admitted vs de-duplicated, an end-to-end
latency histogram, consumer lag, flush duration, and API request latency.
Grafana ships with a provisioned datasource and a prebuilt dashboard covering
event rate, latency quantiles, consumer lag, and dedupe count.

## 11. Benchmarking

`scripts/benchmark.py` is a standalone load-test harness. A consumer thread times
each message end-to-end while the main thread produces at a target (or
unthrottled) rate against a dedicated topic, then it reports produce and consume
throughput and p50/p95/p99/max latency. It runs against the host-facing Kafka
listener so it never disturbs the live pipeline.

## 12. How to run

```
docker compose up --build                      # start everything
docker compose up --build --scale consumer=3   # scale the consumer group
# dashboard http://localhost:8000  |  Grafana http://localhost:3000
```

## 13. Limitations and next steps

- Replace the hand-rolled windowing with **Flink / Spark Structured Streaming**
  for watermarks, allowed-lateness, and true out-of-order handling at scale.
- Add a **schema registry** with Avro/Protobuf instead of JSON on the wire.
- Partition the raw table by time and use **COPY** for higher write throughput.
- Move analytics reads to a **columnar/OLAP store** (ClickHouse) at scale.

## 14. Summary

StreamScope is a compact but complete streaming pipeline that demonstrates the
core competencies of streaming data engineering: event-driven design, event-time
windowing, effectively exactly-once processing, measured latency and throughput,
horizontal scale-out, caching, and full observability - all containerized and
orchestrated so it comes up with a single command.
