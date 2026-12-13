"""Reaper: recover jobs whose worker stopped heartbeating (crashed, killed, partitioned).

Every worker runs reap() every few seconds. SKIP LOCKED means many reapers can run at
the same time without stepping on each other, so there is no single reaper to keep alive.
"""

from psycopg import Connection

_REAP = """
WITH expired AS (
    SELECT id FROM jobs
    WHERE status = 'running' AND lease_expires_at < now()
    ORDER BY lease_expires_at
    FOR UPDATE SKIP LOCKED
    LIMIT %(limit)s
), upd AS (
    UPDATE jobs j
    SET status = CASE WHEN j.attempts >= j.max_attempts THEN 'dead' ELSE 'queued' END,
        run_at = now() + make_interval(secs => dq_backoff(j.attempts)),
        last_error = 'lease expired (worker ' || j.lease_owner || ')',
        lease_owner = NULL, lease_expires_at = NULL,
        finished_at = CASE WHEN j.attempts >= j.max_attempts THEN now() END,
        updated_at = now()
    FROM expired e WHERE j.id = e.id
    RETURNING j.*
), ev AS (
    INSERT INTO job_events (job_id, type, detail)
    SELECT id, 'lease_expired',
           jsonb_build_object('attempt', attempts, 'now', status, 'run_at', run_at)
    FROM upd
)
SELECT id, queue, kind, status, dag_run_id FROM upd
"""


def reap(conn: Connection, limit: int = 1000) -> list[dict]:
    """Requeue (with backoff) or dead-letter jobs whose lease has expired.
    Returns the affected jobs."""
    with conn.transaction():
        return conn.execute(_REAP, dict(limit=limit)).fetchall()
