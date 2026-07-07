# StreamScope - Real-Time Media Streaming Analytics Pipeline

A fully containerized, real-time data pipeline that ingests media playback
events, aggregates them on the fly, and serves live metrics through a web
dashboard. Everything runs with a single command: `docker compose up --build`.

The project mirrors the shape of a production streaming-telemetry system (think
the playback events a video service collects from millions of client devices)
using an event-driven architecture: **Apache Kafka** for the event backbone, a
**Python stream consumer** for aggregation, **PostgreSQL** as the serving store,
and a **FastAPI** dashboard on top.

![Dashboard preview](docs/images/dashboard.png)

---

## Architecture

```mermaid
flowchart LR
    P["Producer<br/>(synthetic playback events)"] -->|JSON, keyed by content_id| K["Apache Kafka<br/>topic: playback-events<br/>(KRaft, 3 partitions)"]
    K -->|poll + aggregate| C["Consumer<br/>(windowed rollups)"]
    C -->|bulk insert + upsert| DB[("PostgreSQL<br/>raw + rollup tables")]
    DB -->|SQL| API["FastAPI<br/>/api/* + dashboard"]
    API -->|HTTP :8000| U["Browser dashboard"]
```

Plain-text view:

```
 producer  ->  Kafka (KRaft)  ->  consumer  ->  PostgreSQL  ->  FastAPI  ->  browser
 20 evt/s      playback-events    5s flush      raw + rollups    :8000       live UI
```

Five services, each in its own container, wired together by `docker-compose.yml`
with health checks so they start in the correct order (Kafka and Postgres become
healthy before the producer, consumer, and API start).

---

## What this demonstrates

- **Event-driven / streaming design** - a decoupled producer and consumer
  communicating through a Kafka topic, keyed partitioning, and consumer groups.
- **Stream aggregation** - the consumer buffers events and flushes windowed
  rollups on an interval, using additive `ON CONFLICT ... DO UPDATE` upserts so
  the serving tables hold running totals.
- **Data modeling** - a raw landing table plus two rollup tables (per-title and
  per-region), indexed for the read patterns the API needs.
- **Containerization and orchestration** - multi-stage `docker compose` stack
  with health checks, dependency conditions, environment-based config, and a
  named volume for Postgres durability.
- **Serving layer / API design** - a FastAPI service with a health endpoint,
  JSON metrics endpoints, and a live auto-refreshing dashboard.

## Tech stack

| Layer            | Technology                          |
|------------------|-------------------------------------|
| Event broker     | Apache Kafka 3.9 (KRaft, no ZooKeeper) |
| Producer/Consumer| Python 3.12, kafka-python           |
| Storage          | PostgreSQL 16                        |
| Serving API/UI   | FastAPI, Uvicorn, vanilla JS dashboard |
| Orchestration    | Docker, Docker Compose              |

---

## Quickstart

Prerequisite: Docker Desktop (or Docker Engine + Compose v2).

```bash
git clone https://github.com/dmitridefreitas-dev/realtime-streaming-pipeline.git
cd realtime-streaming-pipeline
docker compose up --build
```

Then open the dashboard:

```
http://localhost:8000
```

Give it a few seconds after the containers report healthy: the producer starts
emitting events, the consumer flushes the first rollup within ~5 seconds, and
the dashboard begins filling in.

Shut everything down (and remove the Postgres volume):

```bash
docker compose down -v
```

### Tuning

Override any value from `.env.example` (copy it to `.env`) or inline:

```bash
EVENTS_PER_SECOND=100 FLUSH_INTERVAL_SECONDS=2 docker compose up --build
```

---

## API endpoints

| Method | Path                      | Description                              |
|--------|---------------------------|------------------------------------------|
| GET    | `/`                       | Live HTML dashboard                      |
| GET    | `/health`                 | Liveness + database reachability         |
| GET    | `/api/summary`            | Global counters (events, plays, errors)  |
| GET    | `/api/top-content?limit=` | Top titles by activity, with completion %|
| GET    | `/api/regions`            | Per-region volume and buffer rate        |

Example:

```bash
curl http://localhost:8000/api/top-content?limit=5
```

---

## Project layout

```
realtime-streaming-pipeline/
|-- docker-compose.yml        # orchestrates all 5 services
|-- producer/                 # emits synthetic playback events -> Kafka
|-- consumer/                 # Kafka -> aggregate -> Postgres
|-- api/                      # FastAPI: metrics endpoints + dashboard
|   `-- static/index.html     # the live dashboard
|-- db/init.sql               # schema (raw + rollup tables)
|-- docs/                     # architecture report (Markdown + PDF)
`-- .env.example              # configurable knobs
```

---

## Design decisions

- **KRaft over ZooKeeper.** Kafka runs in KRaft mode, so the whole broker is a
  single container with no separate coordination service. Simpler stack, fewer
  moving parts, and it reflects where Kafka deployments are heading.
- **Additive upserts instead of recompute.** Rather than re-scanning the raw
  table, the consumer keeps rollups current with `INSERT ... ON CONFLICT DO
  UPDATE SET col = col + excluded.col`. Reads stay O(titles), not O(events).
- **Health checks gate startup.** `depends_on: condition: service_healthy`
  guarantees the producer and consumer never race an unready broker or database.
- **Config by environment.** Every tunable (event rate, flush interval,
  credentials, topic) is an environment variable with a default, so the same
  image runs in any environment without code changes.

## Roadmap / what I would add next

- Swap the hand-rolled aggregation for **Kafka Streams / Flink / Spark
  Structured Streaming** with true event-time windowing and watermarks.
- Add a **schema registry** (Avro/Protobuf) instead of raw JSON.
- Introduce a **connection pool** (pgbouncer or async pool) in the API.
- Ship **Prometheus + Grafana** for consumer lag and throughput.
- Add **exactly-once** semantics with a transactional consumer.

---

## Author

**Dmitri De Freitas** - B.S. Data Science and Financial Engineering, Washington
University in St. Louis. Built as a portfolio project focused on streaming data
engineering.

Licensed under the [MIT License](LICENSE).
