"""FastAPI service (v2): live dashboard + JSON metrics + observability.

Improvements over v1:
  * pooled Postgres connections (psycopg2 ThreadedConnectionPool) instead of
    one connect() per request - lower and more stable read latency;
  * optional Redis cache in front of the hot dashboard queries (graceful:
    if Redis is down the API falls back to Postgres);
  * event-time window trend endpoint and a pipeline-latency endpoint that
    aggregates the p50/p95/p99 reported by every consumer in the group;
  * Prometheus /metrics with a per-request latency histogram.
"""
import json
import os
import time

import psycopg2
import psycopg2.extras
from psycopg2.pool import ThreadedConnectionPool

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

PG = dict(
    host=os.getenv("POSTGRES_HOST", "localhost"),
    port=int(os.getenv("POSTGRES_PORT", "5432")),
    user=os.getenv("POSTGRES_USER", "streamscope"),
    password=os.getenv("POSTGRES_PASSWORD", "streamscope"),
    dbname=os.getenv("POSTGRES_DB", "streamscope"),
)
WINDOW_SECONDS = int(os.getenv("WINDOW_SECONDS", "60"))
CACHE_TTL = float(os.getenv("CACHE_TTL_SECONDS", "2"))
REDIS_HOST = os.getenv("REDIS_HOST", "")

app = FastAPI(title="Real-Time Streaming Analytics", version="2.0.0")
app.mount("/static", StaticFiles(directory="static"), name="static")

_pool = None
_redis = None

REQ_LATENCY = Histogram("rsp_api_request_seconds", "API request latency", ["path"])
REQ_COUNT = Counter("rsp_api_requests_total", "API requests", ["path", "status"])
CACHE_HIT = Counter("rsp_api_cache_hits_total", "Dashboard cache hits")
CACHE_MISS = Counter("rsp_api_cache_misses_total", "Dashboard cache misses")


def get_pool():
    """Lazily build the connection pool, retrying until Postgres is up."""
    global _pool
    if _pool is None:
        for attempt in range(30):
            try:
                _pool = ThreadedConnectionPool(minconn=2, maxconn=10, **PG)
                break
            except psycopg2.OperationalError:
                time.sleep(2)
        if _pool is None:
            raise RuntimeError("could not connect to Postgres")
    return _pool


def get_redis():
    """Return a Redis client, or None if Redis is not configured/reachable."""
    global _redis
    if not REDIS_HOST:
        return None
    if _redis is None:
        try:
            import redis
            _redis = redis.Redis(
                host=REDIS_HOST, port=6379, socket_connect_timeout=0.5,
                socket_timeout=0.5, decode_responses=True,
            )
            _redis.ping()
        except Exception:
            _redis = None
    return _redis


def query(sql, params=None):
    pool = get_pool()
    conn = pool.getconn()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params or ())
            return [dict(row) for row in cur.fetchall()]
    finally:
        pool.putconn(conn)


def cached(key, loader):
    """Read-through cache. Falls back to the loader if Redis is unavailable."""
    r = get_redis()
    if r is not None:
        try:
            hit = r.get(key)
            if hit is not None:
                CACHE_HIT.inc()
                return json.loads(hit)
        except Exception:
            r = None
    CACHE_MISS.inc()
    value = loader()
    if r is not None:
        try:
            r.setex(key, int(max(CACHE_TTL, 1)), json.dumps(value, default=str))
        except Exception:
            pass
    return value


@app.middleware("http")
async def observe(request: Request, call_next):
    start = time.monotonic()
    response = await call_next(request)
    path = request.url.path
    REQ_LATENCY.labels(path=path).observe(time.monotonic() - start)
    REQ_COUNT.labels(path=path, status=str(response.status_code)).inc()
    return response


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/health")
def health():
    try:
        query("SELECT 1 AS ok")
        return {"status": "ok", "database": "reachable",
                "cache": "on" if get_redis() else "off"}
    except Exception as exc:
        return JSONResponse(status_code=503,
                            content={"status": "degraded", "detail": str(exc)})


@app.get("/api/summary")
def summary():
    def load():
        rows = query(
            """
            SELECT
                COALESCE(SUM(total_events), 0) AS total_events,
                COALESCE(SUM(plays), 0)        AS total_plays,
                COALESCE(SUM(completes), 0)    AS total_completes,
                COALESCE(SUM(buffers), 0)      AS total_buffers,
                COALESCE(SUM(errors), 0)       AS total_errors
            FROM content_metrics
            """
        )
        row = rows[0] if rows else {}
        titles = query("SELECT COUNT(*) AS n FROM content_metrics")
        row["distinct_titles"] = titles[0]["n"] if titles else 0
        return row
    return cached("summary", load)


@app.get("/api/top-content")
def top_content(limit: int = 10):
    def load():
        return query(
            """
            SELECT
                content_id, content_title, total_events, plays, completes,
                buffers, errors,
                CASE WHEN total_events > 0
                     THEN ROUND(sum_bitrate::numeric / total_events, 0)
                     ELSE 0 END AS avg_bitrate_kbps,
                CASE WHEN plays > 0
                     THEN ROUND(100.0 * completes / plays, 1)
                     ELSE 0 END AS completion_pct
            FROM content_metrics
            ORDER BY total_events DESC
            LIMIT %s
            """,
            (limit,),
        )
    return cached(f"top-content:{limit}", load)


@app.get("/api/regions")
def regions():
    def load():
        return query(
            """
            SELECT
                region, total_events, buffers, errors,
                CASE WHEN total_events > 0
                     THEN ROUND(100.0 * buffers / total_events, 2)
                     ELSE 0 END AS buffer_rate_pct,
                CASE WHEN total_events > 0
                     THEN ROUND(sum_bitrate::numeric / total_events, 0)
                     ELSE 0 END AS avg_bitrate_kbps
            FROM region_metrics
            ORDER BY total_events DESC
            """
        )
    return cached("regions", load)


@app.get("/api/windows")
def windows(limit: int = 30):
    """Recent event-time windows (oldest -> newest) for the trend chart."""
    def load():
        rows = query(
            """
            SELECT window_start, total_events, buffers, errors,
                   sum_latency_ms, latency_count,
                   CASE WHEN total_events > 0
                        THEN ROUND(100.0 * buffers / total_events, 2)
                        ELSE 0 END AS buffer_rate_pct,
                   CASE WHEN latency_count > 0
                        THEN ROUND(sum_latency_ms::numeric / latency_count, 1)
                        ELSE 0 END AS avg_latency_ms
            FROM window_metrics
            ORDER BY window_start DESC
            LIMIT %s
            """,
            (limit,),
        )
        for row in rows:
            row["throughput_eps"] = round(row["total_events"] / WINDOW_SECONDS, 2)
        return list(reversed(rows))
    return cached(f"windows:{limit}", load)


@app.get("/api/latency")
def latency():
    """Group-level pipeline latency + throughput, aggregated across consumers."""
    def load():
        rows = query(
            """
            SELECT consumer_id, throughput_eps, p50_latency_ms, p95_latency_ms,
                   p99_latency_ms, events_processed, updated_at
            FROM pipeline_stats
            WHERE updated_at > now() - interval '30 seconds'
            ORDER BY consumer_id
            """
        )
        return {
            "active_consumers": len(rows),
            "group_throughput_eps": round(sum(r["throughput_eps"] for r in rows), 2),
            "p50_latency_ms": max((r["p50_latency_ms"] for r in rows), default=0),
            "p95_latency_ms": max((r["p95_latency_ms"] for r in rows), default=0),
            "p99_latency_ms": max((r["p99_latency_ms"] for r in rows), default=0),
            "consumers": rows,
        }
    return cached("latency", load)


@app.get("/")
def dashboard():
    return FileResponse("static/index.html")
