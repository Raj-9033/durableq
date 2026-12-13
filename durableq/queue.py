"""Core queue operations: enqueue, claim, complete, fail.

Every function takes a psycopg connection and runs inside `conn.transaction()`.
If the caller already opened a transaction, ours becomes a savepoint inside it,
so callers can combine operations atomically (e.g. write a side effect + complete).

Job lifecycle:
    queued --claim--> running --complete--> succeeded
                         |--fail(retryable)--> queued  (or dead when attempts are used up)
                         |--fail(permanent)--> failed  (no retry: bad input, bug, ...)
"""

from datetime import datetime

from psycopg import Connection
from psycopg.types.json import Jsonb


class LeaseLost(Exception):
    """This worker no longer owns the job (lease expired and someone else may have it)."""


_ENQUEUE = """
WITH ins AS (
    INSERT INTO jobs (queue, kind, payload, priority, max_attempts, run_at,
                      idempotency_key, dag_run_id, task_name)
    VALUES (%(queue)s, %(kind)s, %(payload)s, %(priority)s, %(max_attempts)s,
            COALESCE(%(run_at)s::timestamptz, now()),
            %(idempotency_key)s, %(dag_run_id)s, %(task_name)s)
    ON CONFLICT (queue, idempotency_key) DO NOTHING
    RETURNING *
), ev AS (
    INSERT INTO job_events (job_id, type) SELECT id, 'enqueued' FROM ins
)
SELECT * FROM ins
"""


def enqueue(
    conn: Connection,
    kind: str,
    payload: dict | None = None,
    *,
    queue: str = "default",
    priority: int = 100,
    max_attempts: int = 5,
    run_at: datetime | None = None,
    idempotency_key: str | None = None,
    dag_run_id=None,
    task_name: str | None = None,
) -> tuple[dict, bool]:
    """Insert a job. Returns (job, created).

    With an idempotency key that already exists on this queue, nothing is inserted and the
    existing job is returned with created=False. The unique constraint does the dedupe,
    so two concurrent enqueues with the same key can't both win.
    """
    params = dict(
        queue=queue, kind=kind, payload=Jsonb(payload or {}), priority=priority,
        max_attempts=max_attempts, run_at=run_at, idempotency_key=idempotency_key,
        dag_run_id=dag_run_id, task_name=task_name,
    )
    with conn.transaction():
        job = conn.execute(_ENQUEUE, params).fetchone()
        if job:
            return job, True
        # Conflict: the row exists (ON CONFLICT waited for any in-flight insert to commit).
        job = conn.execute(
            "SELECT * FROM jobs WHERE queue = %s AND idempotency_key = %s",
            (queue, idempotency_key),
        ).fetchone()
        return job, False


# One statement: pick up to n ready jobs, skipping rows other workers have locked,
# and flip them to running with a lease. No two workers can ever get the same row.
_CLAIM = """
WITH c AS (
    SELECT id FROM jobs
    WHERE queue = %(queue)s AND status = 'queued' AND run_at <= now()
    ORDER BY priority, run_at
    FOR UPDATE SKIP LOCKED
    LIMIT %(n)s
), upd AS (
    UPDATE jobs j
    SET status = 'running',
        lease_owner = %(worker)s,
        lease_expires_at = now() + make_interval(secs => %(lease)s),
        last_heartbeat_at = now(),
        attempts = j.attempts + 1,
        updated_at = now()
    FROM c WHERE j.id = c.id
    RETURNING j.*
), ev AS (
    INSERT INTO job_events (job_id, type, detail)
    SELECT id, 'claimed', jsonb_build_object('worker', lease_owner, 'attempt', attempts)
    FROM upd
)
SELECT * FROM upd ORDER BY priority, run_at
"""


def claim(
    conn: Connection, worker: str, *, queue: str = "default", n: int = 1, lease_seconds: float = 30
) -> list[dict]:
    with conn.transaction():
        return conn.execute(
            _CLAIM, dict(queue=queue, n=n, worker=worker, lease=lease_seconds)
        ).fetchall()


# Fencing: every write by a worker is conditioned on still owning the lease.
_COMPLETE = """
WITH upd AS (
    UPDATE jobs
    SET status = 'succeeded', result = %(result)s, lease_expires_at = NULL,
        finished_at = now(), updated_at = now()
    WHERE id = %(id)s AND lease_owner = %(worker)s AND status = 'running'
    RETURNING *
), ev AS (
    INSERT INTO job_events (job_id, type) SELECT id, 'succeeded' FROM upd
)
SELECT * FROM upd
"""


def complete(conn: Connection, job_id, worker: str, result: dict | None = None) -> dict:
    """Mark succeeded. Raises LeaseLost if this worker no longer owns the job,
    which also rolls back anything the caller did in the same transaction."""
    with conn.transaction():
        job = conn.execute(
            _COMPLETE, dict(id=job_id, worker=worker, result=Jsonb(result))
        ).fetchone()
        if job is None:
            raise LeaseLost(job_id)
        return job


_FAIL = """
WITH upd AS (
    UPDATE jobs
    SET status = CASE
            WHEN NOT %(retryable)s THEN 'failed'
            WHEN attempts >= max_attempts THEN 'dead'
            ELSE 'queued' END,
        run_at = now() + make_interval(secs => %(retry_in)s),
        last_error = %(error)s,
        lease_owner = NULL, lease_expires_at = NULL,
        finished_at = CASE WHEN NOT %(retryable)s OR attempts >= max_attempts
                           THEN now() END,
        updated_at = now()
    WHERE id = %(id)s AND lease_owner = %(worker)s AND status = 'running'
    RETURNING *
), ev AS (
    INSERT INTO job_events (job_id, type, detail)
    SELECT id, CASE status WHEN 'queued' THEN 'retry' ELSE status END,
           jsonb_build_object('error', last_error, 'attempt', attempts)
    FROM upd
)
SELECT * FROM upd
"""


def fail(
    conn: Connection,
    job_id,
    worker: str,
    error: str,
    *,
    retryable: bool = True,
    retry_in: float = 0,
) -> dict:
    """Record a failure. Retryable errors go back to the queue after `retry_in` seconds
    (or to dead when out of attempts); permanent errors go straight to failed.
    Raises LeaseLost if this worker no longer owns the job."""
    with conn.transaction():
        job = conn.execute(
            _FAIL,
            dict(id=job_id, worker=worker, error=error, retryable=retryable, retry_in=retry_in),
        ).fetchone()
        if job is None:
            raise LeaseLost(job_id)
        return job
