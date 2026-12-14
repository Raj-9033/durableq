"""DurableQ HTTP API.

Public demo safety:
- read endpoints are open;
- POST /demo/run is open but rate-limited per client IP (a token bucket in Postgres);
- everything that writes otherwise (enqueue, replay, backfill) needs `Authorization:
  Bearer $ADMIN_TOKEN`; with no ADMIN_TOKEN set, those endpoints are disabled;
- CORS allows only the dashboard origin(s) in CORS_ORIGINS.

EMBEDDED_WORKER_CONCURRENCY=N runs a worker (N handler threads) and the cron scheduler
inside this process. For single-service free hosting (e.g. Render's free tier, 512 MB);
the normal deployment runs workers and the scheduler as separate processes.
"""

import importlib
import ipaddress
import logging
import os
import secrets
import threading
import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, generate_latest
from psycopg import Connection
from pydantic import BaseModel, Field

from durableq import dag as dags
from durableq import queue as q
from durableq import ratelimit, scheduler
from durableq.db import make_pool
from durableq.metrics import QueueDepthCollector

Status = Literal["queued", "running", "succeeded", "failed", "dead"]
DEMO_BUDGET = (3.0, 1 / 60)  # per client: a burst of 3 demo runs, then one per minute
# For everyone together: a burst of 10, then one per minute. Many IPs (IPv6, proxies) can't
# enqueue faster than the workers and the fake-llm budget drain it.
DEMO_GLOBAL_BUDGET = (10.0, 1 / 60)
MAX_BODY_BYTES = 64 * 1024
STATS_TTL_SECONDS = 2.0


@asynccontextmanager
async def lifespan(app: FastAPI):
    app_module = importlib.import_module(os.environ.get("APP_MODULE", "examples.app"))
    # Autocommit: every write is committed before the response goes out (a pooled
    # connection would otherwise commit only when the dependency exits).
    app.state.pool = make_pool(max_size=10, autocommit=True, check=True)
    collector = QueueDepthCollector(app.state.pool)
    REGISTRY.register(collector)
    embedded = _start_embedded(app_module, int(os.environ.get("EMBEDDED_WORKER_CONCURRENCY", 0)))
    yield
    if embedded:
        embedded()
    REGISTRY.unregister(collector)
    app.state.pool.close()


def _start_embedded(app_module, concurrency: int):
    """Start a worker and the scheduler on background threads; return a stop function."""
    if concurrency <= 0:
        return None
    from durableq.worker import Worker  # imported here: only this mode needs it

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    worker = Worker(app_module.HANDLERS, concurrency=concurrency)
    sched_pool, stop = make_pool(max_size=1), threading.Event()
    threads = [threading.Thread(target=worker.run, name="worker", daemon=True),
               threading.Thread(target=scheduler.run_loop, args=(sched_pool, 10.0, stop),
                                name="scheduler", daemon=True)]
    for t in threads:
        t.start()

    def shutdown() -> None:
        stop.set()
        worker.stop()  # in-flight jobs finish; anything cut off is re-run after its lease
        for t in threads:
            t.join(timeout=30)
        worker.pool.close()
        sched_pool.close()
    return shutdown


# max_body_size: FastAPI reads the body before running dependencies (including the admin
# check), so without a limit an anonymous client could make it buffer gigabytes.
app = FastAPI(title="DurableQ", lifespan=lifespan, max_body_size=MAX_BODY_BYTES)
app.add_middleware(
    CORSMiddleware,
    allow_origins=os.environ.get("CORS_ORIGINS", "http://localhost:5173").split(","),
    allow_methods=["GET", "POST"],
    allow_headers=["Authorization", "Content-Type"],
)


def get_conn(request: Request):
    # Sync dependencies and routes run in FastAPI's threadpool, so blocking DB calls are fine.
    with request.app.state.pool.connection() as conn:
        yield conn


Conn = Annotated[Connection, Depends(get_conn)]


def require_admin(authorization: Annotated[str, Header()] = "") -> None:
    token = os.environ.get("ADMIN_TOKEN", "")
    # compare_digest: constant-time, so the token can't be guessed byte by byte from timing.
    if not token or not secrets.compare_digest(authorization.encode(),
                                               f"Bearer {token}".encode()):
        raise HTTPException(401, "admin token required")


Admin = Depends(require_admin)


def _get_job(conn: Connection, job_id: UUID) -> dict:
    job = conn.execute("SELECT * FROM jobs WHERE id = %s", (job_id,)).fetchone()
    if job is None:
        raise HTTPException(404, "job not found")
    return job


def _get_dag(name: str) -> dags.DAG:
    if name not in dags.REGISTRY:
        raise HTTPException(404, "dag not found")
    return dags.REGISTRY[name]


# ---- health & metrics ----------------------------------------------------------------

@app.get("/healthz")
def healthz(conn: Conn) -> dict:
    conn.execute("SELECT 1")
    return {"ok": True}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(REGISTRY), media_type=CONTENT_TYPE_LATEST)


_stats_cache: tuple[float, dict] = (0.0, {})


@app.get("/stats")
def stats(conn: Conn) -> dict:
    # Public and polled every 2 s by every open dashboard: serve one result per 2 s per
    # process instead of re-running the aggregate queries for each viewer.
    global _stats_cache
    cached_at, cached = _stats_cache
    if time.monotonic() - cached_at < STATS_TTL_SECONDS:
        return cached
    _stats_cache = (time.monotonic(), result := _compute_stats(conn))
    return result


def _compute_stats(conn: Connection) -> dict:
    by_status = {r["status"]: r["n"] for r in conn.execute(
        "SELECT status, count(*) AS n FROM jobs GROUP BY status")}
    # ponytail: scans jobs finished in the last 30 min without an index; add an index on
    # finished_at if the table grows past a few million rows.
    throughput = conn.execute("""
        SELECT date_trunc('minute', finished_at) AS minute,
               count(*) FILTER (WHERE status = 'succeeded') AS succeeded,
               count(*) FILTER (WHERE status IN ('failed', 'dead')) AS failed
        FROM jobs WHERE finished_at > now() - interval '30 minutes'
        GROUP BY 1 ORDER BY 1""").fetchall()
    lag = conn.execute("""
        SELECT extract(epoch FROM now() - min(run_at)) AS s FROM jobs
        WHERE status = 'queued' AND run_at <= now()""").fetchone()["s"]
    return {
        "by_status": {s: by_status.get(s, 0) for s in Status.__args__},
        "throughput_per_minute": throughput,
        "oldest_ready_job_age_seconds": float(lag or 0),
        "retries_last_hour": conn.execute(
            "SELECT count(*) AS n FROM job_events WHERE type = 'retry_scheduled'"
            " AND at > now() - interval '1 hour'").fetchone()["n"],
    }


# ---- jobs ----------------------------------------------------------------------------

class EnqueueIn(BaseModel):
    kind: str = Field(min_length=1, max_length=100)
    payload: dict = {}
    queue: str = Field("default", min_length=1, max_length=100)
    priority: int = 100
    max_attempts: int = Field(5, ge=1, le=100)
    idempotency_key: str | None = Field(None, max_length=200)
    delay_seconds: float = Field(0, ge=0)


@app.post("/jobs", dependencies=[Admin])
def enqueue(body: EnqueueIn, conn: Conn, response: Response) -> dict:
    run_at = datetime.now(UTC) + timedelta(seconds=body.delay_seconds)
    job, created = q.enqueue(conn, body.kind, body.payload, queue=body.queue,
                             priority=body.priority, max_attempts=body.max_attempts,
                             run_at=run_at, idempotency_key=body.idempotency_key)
    response.status_code = 201 if created else 200
    return job


@app.get("/jobs")
def list_jobs(
    conn: Conn,
    status: Status | None = None,
    queue: str | None = None,
    kind: str | None = None,
    dag_run_id: UUID | None = None,
    before: Annotated[datetime | None, Query(description="cursor: last row's created_at")] = None,
    before_id: Annotated[UUID | None, Query(description="cursor: last row's id")] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
) -> list[dict]:
    # Keyset pagination on (created_at, id): fast at any depth, unlike OFFSET. The id breaks
    # ties: jobs enqueued in one transaction share created_at (now() is per transaction).
    return conn.execute("""
        SELECT * FROM jobs
        WHERE (%(status)s::text IS NULL OR status = %(status)s)
          AND (%(queue)s::text IS NULL OR queue = %(queue)s)
          AND (%(kind)s::text IS NULL OR kind = %(kind)s)
          AND (%(run)s::uuid IS NULL OR dag_run_id = %(run)s)
          AND (%(before)s::timestamptz IS NULL OR created_at < %(before)s
               OR (created_at = %(before)s AND id < %(before_id)s::uuid))
        ORDER BY created_at DESC, id DESC LIMIT %(limit)s""",
        dict(status=status, queue=queue, kind=kind, run=dag_run_id, before=before,
             before_id=before_id, limit=limit),
    ).fetchall()


@app.get("/jobs/{job_id}")
def get_job(job_id: UUID, conn: Conn) -> dict:
    return _get_job(conn, job_id)


@app.get("/jobs/{job_id}/events")
def job_events(job_id: UUID, conn: Conn) -> list[dict]:
    _get_job(conn, job_id)
    return conn.execute("SELECT * FROM job_events WHERE job_id = %s ORDER BY id",
                        (job_id,)).fetchall()


# ---- dead-letter queue ---------------------------------------------------------------

@app.get("/dlq")
def dead_letters(conn: Conn, queue: str | None = None,
                 limit: Annotated[int, Query(ge=1, le=500)] = 100) -> list[dict]:
    return conn.execute(
        "SELECT * FROM dead_letter_jobs WHERE (%(q)s::text IS NULL OR queue = %(q)s)"
        " ORDER BY finished_at DESC LIMIT %(limit)s", dict(q=queue, limit=limit)).fetchall()


@app.post("/dlq/{job_id}/replay", dependencies=[Admin])
def replay(job_id: UUID, conn: Conn) -> dict:
    job = q.replay(conn, job_id)
    if job is None:
        _get_job(conn, job_id)  # 404 if it doesn't exist at all
        raise HTTPException(409, "only dead or failed jobs can be replayed")
    return job


# ---- DAGs ----------------------------------------------------------------------------

@app.get("/dags")
def list_dags() -> list[dict]:
    return [d.describe() for d in dags.REGISTRY.values()]


@app.get("/dag-runs")
def list_runs(conn: Conn, dag: str | None = None,
              status: Literal["running", "succeeded", "failed"] | None = None,
              limit: Annotated[int, Query(ge=1, le=500)] = 50) -> list[dict]:
    return conn.execute("""
        SELECT * FROM dag_runs
        WHERE (%(dag)s::text IS NULL OR dag = %(dag)s)
          AND (%(status)s::text IS NULL OR status = %(status)s)
        ORDER BY created_at DESC LIMIT %(limit)s""",
        dict(dag=dag, status=status, limit=limit)).fetchall()


@app.get("/dag-runs/{run_id}")
def get_run(run_id: UUID, conn: Conn) -> dict:
    run = conn.execute("SELECT * FROM dag_runs WHERE id = %s", (run_id,)).fetchone()
    if run is None:
        raise HTTPException(404, "run not found")
    jobs = {j["task_name"]: j for j in conn.execute(
        "SELECT id, task_name, status, attempts, last_error, created_at, finished_at"
        " FROM jobs WHERE dag_run_id = %s", (run_id,))}
    d = dags.REGISTRY.get(run["dag"])
    tasks = [{"name": t.name, "deps": list(t.deps),
              "status": jobs[t.name]["status"] if t.name in jobs else "pending",
              "job": jobs.get(t.name)} for t in (d.tasks.values() if d else [])]
    return {**run, "tasks": tasks}


class BackfillIn(BaseModel):
    start: datetime
    end: datetime


@app.post("/dags/{name}/backfill", dependencies=[Admin])
def backfill(name: str, body: BackfillIn, conn: Conn) -> list[dict]:
    d = _get_dag(name)
    start, end = (t if t.tzinfo else t.replace(tzinfo=UTC) for t in (body.start, body.end))
    try:
        runs = dags.backfill(conn, d, start, end)
    except ValueError as e:
        raise HTTPException(422, str(e)) from e
    return [{"id": r["id"], "logical_date": r["logical_date"], "created": c} for r, c in runs]


# ---- public demo ---------------------------------------------------------------------

def _client_key(request: Request) -> str:
    """One bucket per IPv4 address, or per IPv6 /64 (one host usually controls a whole /64)."""
    host = request.client.host if request.client else "unknown"
    try:
        addr = ipaddress.ip_address(host)
    except ValueError:
        return host
    if addr.version == 6:
        return str(ipaddress.ip_network(f"{addr}/64", strict=False))
    return str(addr)


@app.post("/demo/run")
def run_demo(request: Request, conn: Conn) -> dict:
    """Enqueue 20 simulated LLM jobs, an llm_digest DAG run and the NYC taxi ETL run."""
    from examples.fake_llm_jobs import enqueue_demo

    wait = (ratelimit.take(conn, "demo:global", 1, *DEMO_GLOBAL_BUDGET)
            or ratelimit.take(conn, f"ip:{_client_key(request)}", 1, *DEMO_BUDGET))
    if wait:
        raise HTTPException(429, "demo rate limit: try again later",
                            headers={"Retry-After": str(int(wait) + 1)})
    now = datetime.now(UTC).replace(second=0, microsecond=0)
    llm_jobs = enqueue_demo(conn, 20)
    digest, _ = dags.create_run(conn, _get_dag("llm_digest"), now)
    etl, _ = dags.create_run(conn, _get_dag("nyc_taxi_etl"), datetime(2024, 1, 1, tzinfo=UTC))
    return {"llm_jobs": len(llm_jobs), "dag_runs": [digest["id"], etl["id"]]}
