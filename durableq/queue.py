"""Core queue operations. Every function takes a psycopg connection and runs inside
`conn.transaction()`: if the caller already opened a transaction, ours becomes a
savepoint inside it, so callers can combine operations atomically.

Job lifecycle:
    queued --claim--> running --complete--> succeeded
                         |--fail(retryable)--> queued, after backoff (or dead when out of attempts)
                         |--fail(permanent)--> failed  (no retry: bad input, bug, ...)
                         |--defer-----------> queued, attempt refunded (rate budget short)
                         |--lease expires---> queued / dead   (reaper.py)
    dead | failed --replay--> queued

Fencing: a claim returns the job with its `attempts` value. That (lease_owner, attempts)
pair is the fencing token. Every later write by the worker (heartbeat, complete, fail,
defer) matches on it, so a worker whose lease expired (a "zombie") can't overwrite a job
that was re-claimed, not even by another thread of the same process.
"""

from datetime import datetime

from psycopg import Connection
from psycopg.types.json import Jsonb

from durableq import metrics

NOTIFY_CHANNEL = "durableq"


class LeaseLost(Exception):
    """This worker no longer owns the job (lease expired and it may have been re-claimed)."""


class Retry(Exception):
    """Raise from a handler to retry after `after` seconds (default: backoff with jitter)."""

    def __init__(self, message: str, after: float | None = None):
        super().__init__(message)
        self.after = after


class Permanent(Exception):
    """Raise from a handler for errors retrying can't fix: the job goes to failed."""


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
            # Delivered to listening workers only when this transaction commits.
            conn.execute("SELECT pg_notify(%s, %s)", (NOTIFY_CHANNEL, queue))
            # ponytail: counted before the caller's commit; a rolled-back enqueue is rare
            # (it happens only if an enclosing transaction fails) and would over-count by one.
            metrics.ENQUEUED.labels(queue, kind).inc()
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


_FENCE = (
    "id = %(id)s AND lease_owner = %(worker)s AND attempts = %(attempt)s AND status = 'running'"
)


def _fenced(conn: Connection, sql: str, job: dict, worker: str, **params) -> dict:
    """Run a fenced UPDATE ... RETURNING; no row back means we lost the lease."""
    with conn.transaction():
        row = conn.execute(
            sql, dict(id=job["id"], worker=worker, attempt=job["attempts"], **params)
        ).fetchone()
        if row is None:
            raise LeaseLost(job["id"])
        return row


_HEARTBEAT = """
UPDATE jobs
SET lease_expires_at = now() + make_interval(secs => %(lease)s), last_heartbeat_at = now()
FROM unnest(%(ids)s::uuid[], %(attempts)s::int[]) AS mine(id, attempt)
WHERE jobs.id = mine.id AND jobs.attempts = mine.attempt
  AND jobs.lease_owner = %(worker)s AND jobs.status = 'running'
RETURNING jobs.id
"""


def heartbeat(conn: Connection, worker: str, jobs: list[dict], lease_seconds: float = 30) -> set:
    """Extend the leases of all of this worker's in-flight jobs in one statement.
    Returns the ids still owned; any job missing from it has been lost."""
    if not jobs:
        return set()
    params = dict(
        lease=lease_seconds, worker=worker,
        ids=[j["id"] for j in jobs], attempts=[j["attempts"] for j in jobs],
    )
    with conn.transaction():
        return {r["id"] for r in conn.execute(_HEARTBEAT, params)}


_COMPLETE = f"""
WITH upd AS (
    UPDATE jobs
    SET status = 'succeeded', result = %(result)s, lease_expires_at = NULL,
        finished_at = now(), updated_at = now()
    WHERE {_FENCE}
    RETURNING *
), ev AS (
    INSERT INTO job_events (job_id, type) SELECT id, 'succeeded' FROM upd
)
SELECT * FROM upd
"""


def complete(conn: Connection, job: dict, worker: str, result: dict | None = None) -> dict:
    """Mark succeeded. Raises LeaseLost if this worker no longer owns the job,
    which also rolls back anything the caller did in the same transaction."""
    return _fenced(conn, _COMPLETE, job, worker, result=Jsonb(result))


_FAIL = f"""
WITH upd AS (
    UPDATE jobs
    SET status = CASE
            WHEN NOT %(retryable)s THEN 'failed'
            WHEN attempts >= max_attempts THEN 'dead'
            ELSE 'queued' END,
        run_at = now() + make_interval(
            secs => COALESCE(%(retry_in)s::float8, dq_backoff(attempts))),
        last_error = %(error)s,
        lease_owner = NULL, lease_expires_at = NULL,
        finished_at = CASE WHEN NOT %(retryable)s OR attempts >= max_attempts
                           THEN now() END,
        updated_at = now()
    WHERE {_FENCE}
    RETURNING *
), ev AS (
    INSERT INTO job_events (job_id, type, detail)
    SELECT id, CASE status WHEN 'queued' THEN 'retry_scheduled' ELSE status END,
           jsonb_build_object('error', last_error, 'attempt', attempts, 'run_at', run_at)
    FROM upd
)
SELECT * FROM upd
"""


def fail(
    conn: Connection,
    job: dict,
    worker: str,
    error: str,
    *,
    retryable: bool = True,
    retry_in: float | None = None,
) -> dict:
    """Record a failure. A retryable error goes back to the queue after `retry_in` seconds
    (default: exponential backoff with full jitter), or to dead when out of attempts.
    A permanent error goes straight to failed. Raises LeaseLost if we no longer own the job."""
    return _fenced(
        conn, _FAIL, job, worker, error=error[:2000], retryable=retryable, retry_in=retry_in
    )


_DEFER = f"""
WITH upd AS (
    UPDATE jobs
    SET status = 'queued', attempts = attempts - 1,
        payload = payload || %(mark)s,
        run_at = now() + make_interval(secs => %(seconds)s),
        lease_owner = NULL, lease_expires_at = NULL, updated_at = now()
    WHERE {_FENCE}
    RETURNING *
), ev AS (
    INSERT INTO job_events (job_id, type, detail)
    SELECT id, 'deferred', jsonb_build_object('reason', %(reason)s::text, 'run_at', run_at)
    FROM upd
)
SELECT * FROM upd
"""


def defer(conn: Connection, job: dict, worker: str, seconds: float, reason: str,
          mark: dict | None = None) -> dict:
    """Put a claimed job back without running it and refund the attempt the claim used.
    For "not now" situations that aren't the job's fault, like an empty rate budget.
    `mark` is merged into the payload (e.g. to remember a reservation)."""
    return _fenced(conn, _DEFER, job, worker, seconds=seconds, reason=reason,
                   mark=Jsonb(mark or {}))


_REPLAY = """
WITH upd AS (
    UPDATE jobs
    -- attempts is part of the fencing token, so it must never go back down: a zombie from
    -- before the replay could otherwise hold the same (owner, attempts) as a fresh claim.
    -- Instead the budget grows: max_attempts more attempts from here.
    SET status = 'queued', max_attempts = attempts + max_attempts, run_at = now(),
        finished_at = NULL, updated_at = now()
    WHERE id = %(id)s AND status IN ('dead', 'failed')
    RETURNING *
), ev AS (
    INSERT INTO job_events (job_id, type) SELECT id, 'replayed' FROM upd
), run AS (
    -- A replayed DAG task reopens its run so the run can still finish.
    UPDATE dag_runs SET status = 'running', finished_at = NULL
    WHERE id = (SELECT dag_run_id FROM upd)
)
SELECT * FROM upd
"""


def replay(conn: Connection, job_id) -> dict | None:
    """Send a dead (or permanently failed) job back to the queue with a fresh attempt budget
    (attempts keeps counting up; max_attempts is raised).
    Returns None if the job isn't dead/failed."""
    with conn.transaction():
        job = conn.execute(_REPLAY, dict(id=job_id)).fetchone()
        if job:
            conn.execute("SELECT pg_notify(%s, %s)", (NOTIFY_CHANNEL, job["queue"]))
        return job


def record_effect(conn: Connection, key: str, job_id, data: dict | None = None) -> bool:
    """Write a side effect at most once per key. Returns False if it already existed.

    At-least-once delivery means a handler can run more than once for the same job; keying
    the effect on the job's idempotency key makes the *effect* happen exactly once."""
    with conn.transaction():
        cur = conn.execute(
            "INSERT INTO side_effects (idempotency_key, job_id, data) VALUES (%s, %s, %s)"
            " ON CONFLICT (idempotency_key) DO NOTHING",
            (key, job_id, Jsonb(data or {})),
        )
        return cur.rowcount == 1
