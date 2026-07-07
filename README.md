# StreamScope - Real-Time Media Streaming Analytics Pipeline

A fully containerized, real-time data pipeline that ingests media playback
events, aggregates them with **event-time windowing**, measures its own
**end-to-end latency**, and serves live metrics through a web dashboard and a
Grafana observability stack. Everything comes up with one command:
`docker compose up --build`.

The project mirrors a production streaming-telemetry system (the playback
events a video service collects from millions of client devices) with an
event-driven architecture: **Apache Kafka** for the event backbone, a scalable
**Python consumer group** for aggregation, **PostgreSQL** as the serving store
fronted by a **Redis** cache, a **FastAPI** dashboard, and **Prometheus +
Grafana** for observability.

### [-> Live demo](https://dmitridefreitas-dev.github.io/realtime-streaming-pipeline/)

Watch the dashboard run in your browser - no install, no clone. The demo
simulates the event stream client-side; the real pipeline produces the same view
from live Kafka data. (Click the image below.)

[![Dashboard preview](docs/images/dashboard.png)](https://dmitridefreitas-dev.github.io/realtime-streaming-pipeline/)

---

## Architecture

```mermaid
flowchart LR
    P["Producer<br/>(synthetic events)"] -->|JSON, keyed by content_id| K["Apache Kafka<br/>playback-events<br/>(KRaft, 3 partitions)"]
    K -->|poll + aggregate| C["Consumer GROUP<br/>event-time windows<br/>idempotent upserts"]
    C -->|bulk insert + upsert| DB[("PostgreSQL<br/>raw + rollups + windows")]
    DB --> API["FastAPI<br/>/api/* + dashboard"]
    R[("Redis<br/>read cache")] <--> API
    API -->|HTTP :8000| U["Browser dashboard"]
    P -. /metrics .-> PR["Prometheus"]
    C -. /metrics .-> PR
    API -. /metrics .-> PR
    PR --> G["Grafana :3000"]
```

Plain-text view:

```
 producer -> Kafka (KRaft) -> consumer GROUP -> PostgreSQL -> FastAPI -> browser
                                   |               ^  Redis cache (hot reads)
                                   |               |
              Prometheus scrapes producer/consumer/api  ->  Grafana dashboards
```

Eight services, each containerized, wired by `docker-compose.yml` with health
checks so they start in the right order (Kafka, Postgres, and Redis become
healthy before the producer, consumer, and API start).

---

## What this demonstrates

- **Event-time windowing** - the consumer buckets events into fixed 60s
  tumbling windows keyed by `event_ts`, so late/out-of-order events land in the
  correct historical window (event-time, not processing-time semantics).
- **Effectively exactly-once ingestion** - raw inserts are idempotent
  (`ON CONFLICT (event_id) DO NOTHING`), rollups are derived only from newly
  admitted rows, and Kafka offsets are committed **only after** the Postgres
  transaction commits. A crash replays and de-duplicates instead of double
  counting.
- **Latency as a first-class metric** - every event is stamped with its
  produce->consume delay; the consumer publishes p50/p95/p99 and throughput,
  surfaced on the dashboard and in Grafana.
- **Horizontal scale-out** - the consumer is a Kafka consumer group; run
  `--scale consumer=3` and the three partitions are split across replicas, each
  reporting independently.
- **Caching for read latency** - a Redis read-through cache fronts the hot
  dashboard queries, with graceful fallback to Postgres if Redis is down.
- **Observability** - Prometheus scrapes every service (throughput, consumer
  lag, e2e latency histogram, dedupe count, API latency); Grafana ships with a
  prebuilt dashboard.
- **Benchmarking** - a load-test harness (`scripts/benchmark.py`) measures real
  produce/consume throughput and latency percentiles.

## Tech stack

| Layer             | Technology                              |
|-------------------|-----------------------------------------|
| Event broker      | Apache Kafka 3.9 (KRaft, no ZooKeeper)  |
| Producer/Consumer | Python 3.11, kafka-python                |
| Storage           | PostgreSQL 16                            |
| Cache             | Redis 7                                  |
| Serving API/UI    | FastAPI, Uvicorn, vanilla JS dashboard   |
| Observability     | Prometheus, Grafana                      |
| Orchestration     | Docker, Docker Compose                   |

---

## Quickstart

Prerequisite: Docker Desktop (or Docker Engine + Compose v2).

```bash
git clone https://github.com/dmitridefreitas-dev/realtime-streaming-pipeline.git
cd realtime-streaming-pipeline
docker compose up --build
```

Then open:

| Service          | URL                     |
|------------------|-------------------------|
| Live dashboard   | http://localhost:8000   |
| Grafana          | http://localhost:3000   (anonymous viewer enabled) |
| Prometheus       | http://localhost:9090   |

Give it a few seconds after the containers report healthy: the producer starts
emitting events, the consumer flushes the first window within ~5 seconds, and
the dashboards begin filling in.

### Scale the consumer group

```bash
docker compose up --build --scale consumer=3
```

The 3 partitions are distributed across the 3 consumers; the dashboard header
shows "3 consumers live" and Prometheus discovers all replicas via DNS.

### Tear down (and drop the Postgres volume)

```bash
docker compose down -v
```

### Tuning

Override any value from `.env.example` (copy it to `.env`) or inline:

```bash
EVENTS_PER_SECOND=200 WINDOW_SECONDS=30 FLUSH_INTERVAL_SECONDS=2 docker compose up --build
```

---

## Benchmark

Measure the pipeline's real throughput and end-to-end latency:

```bash
pip install kafka-python
python scripts/benchmark.py --events 20000 --rate 0
```

It produces to its own topic (so the live pipeline is untouched), times each
message produce->consume under load, and prints produce/consume throughput plus
p50/p95/p99/max latency.

---

## API endpoints

| Method | Path                      | Description                              |
|--------|---------------------------|------------------------------------------|
| GET    | `/`                       | Live HTML dashboard                      |
| GET    | `/health`                 | Liveness + DB + cache status             |
| GET    | `/metrics`                | Prometheus metrics                       |
| GET    | `/api/summary`            | Global counters                          |
| GET    | `/api/top-content?limit=` | Top titles, completion %, avg bitrate    |
| GET    | `/api/regions`            | Per-region volume and buffer rate        |
| GET    | `/api/windows?limit=`     | Event-time window trend (throughput + latency) |
| GET    | `/api/latency`            | Group p50/p95/p99 + throughput across consumers |

---

## Project layout

```
realtime-streaming-pipeline/
|-- docker-compose.yml        # orchestrates all 8 services
|-- producer/                 # emits events -> Kafka (+ Prometheus metrics)
|-- consumer/                 # Kafka -> windowed, idempotent aggregation -> Postgres
|-- api/                      # FastAPI: metrics endpoints + dashboard (pool + Redis)
|   `-- static/index.html     # live dashboard with trend chart
|-- db/init.sql               # schema: raw + rollups + windows + pipeline_stats
|-- monitoring/               # prometheus.yml + Grafana provisioning + dashboard
|-- scripts/benchmark.py      # end-to-end load-test harness
|-- docs/                     # technical report (Markdown + PDF)
`-- .env.example              # configurable knobs
```

---

## Design decisions

- **KRaft over ZooKeeper.** The broker is a single container; simpler stack.
- **Event-time windows via additive upsert.** Keying rollups on `window_start`
  means a late event updates its true historical bucket, not "now."
- **Exactly-once by idempotency, not distributed transactions.** Dedupe at the
  raw layer + commit offsets after the DB commit is simpler and more robust than
  XA-style two-phase commit, and survives consumer crashes.
- **Read-through cache with graceful degradation.** If Redis is unreachable the
  API still serves from Postgres; the cache is an optimization, not a dependency.
- **Config by environment.** Every tunable is an env var with a default.

## Roadmap / what I would add next

- Swap the hand-rolled windowing for **Flink / Spark Structured Streaming** with
  watermarks and allowed-lateness for true out-of-order handling at scale.
- Add a **schema registry** (Avro/Protobuf) instead of raw JSON.
- Partition the raw table by time and use **COPY** for higher write throughput.
- Move the analytics reads to a **columnar/OLAP store** (ClickHouse) at scale.

---

## Author

**Dmitri De Freitas** - B.S. Data Science and Financial Engineering, Washington
University in St. Louis. Built as a portfolio project focused on streaming data
engineering.

Licensed under the [MIT License](LICENSE).
