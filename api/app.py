"""FastAPI service: live dashboard + JSON metrics endpoints.

Reads the rollup tables the consumer maintains and exposes them as JSON,
plus a single-page auto-refreshing HTML dashboard at `/`.
"""
import os

import psycopg2
import psycopg2.extras
from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

PG = dict(
    host=os.getenv("POSTGRES_HOST", "localhost"),
    port=int(os.getenv("POSTGRES_PORT", "5432")),
    user=os.getenv("POSTGRES_USER", "streamscope"),
    password=os.getenv("POSTGRES_PASSWORD", "streamscope"),
    dbname=os.getenv("POSTGRES_DB", "streamscope"),
)

app = FastAPI(title="Real-Time Streaming Analytics", version="1.0.0")
app.mount("/static", StaticFiles(directory="static"), name="static")


def query(sql, params=None):
    """Run a read query and return a list of dict rows.

    Connections are created per-request for simplicity; a pool would be the
    next step for higher throughput (noted in the report).
    """
    conn = psycopg2.connect(**PG)
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params or ())
            return [dict(row) for row in cur.fetchall()]
    finally:
        conn.close()


@app.get("/health")
def health():
    try:
        query("SELECT 1 AS ok")
        return {"status": "ok", "database": "reachable"}
    except psycopg2.Error as exc:
        return JSONResponse(
            status_code=503,
            content={"status": "degraded", "database": "unreachable", "detail": str(exc)},
        )


@app.get("/api/summary")
def summary():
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


@app.get("/api/top-content")
def top_content(limit: int = 10):
    return query(
        """
        SELECT
            content_id,
            content_title,
            total_events,
            plays,
            completes,
            buffers,
            errors,
            CASE WHEN total_events > 0
                 THEN ROUND(sum_bitrate::numeric / total_events, 0)
                 ELSE 0 END                          AS avg_bitrate_kbps,
            CASE WHEN plays > 0
                 THEN ROUND(100.0 * completes / plays, 1)
                 ELSE 0 END                          AS completion_pct
        FROM content_metrics
        ORDER BY total_events DESC
        LIMIT %s
        """,
        (limit,),
    )


@app.get("/api/regions")
def regions():
    return query(
        """
        SELECT
            region,
            total_events,
            buffers,
            errors,
            CASE WHEN total_events > 0
                 THEN ROUND(100.0 * buffers / total_events, 2)
                 ELSE 0 END                          AS buffer_rate_pct,
            CASE WHEN total_events > 0
                 THEN ROUND(sum_bitrate::numeric / total_events, 0)
                 ELSE 0 END                          AS avg_bitrate_kbps
        FROM region_metrics
        ORDER BY total_events DESC
        """
    )


@app.get("/")
def dashboard():
    return FileResponse("static/index.html")
