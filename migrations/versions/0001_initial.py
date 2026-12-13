"""Initial schema: jobs, job_events, side_effects, rate_buckets, dag_runs."""

from alembic import op

revision = "0001"
down_revision = None


def upgrade() -> None:
    op.execute("""
    CREATE TABLE dag_runs (
        id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
        dag          text NOT NULL,
        logical_date date NOT NULL,
        status       text NOT NULL DEFAULT 'running'
                     CHECK (status IN ('running', 'succeeded', 'failed')),
        created_at   timestamptz NOT NULL DEFAULT now(),
        finished_at  timestamptz,
        -- One run per (dag, date): re-running a backfill for the same date is a no-op.
        UNIQUE (dag, logical_date)
    );

    CREATE TABLE jobs (
        id                uuid PRIMARY KEY DEFAULT gen_random_uuid(),
        queue             text NOT NULL DEFAULT 'default',
        kind              text NOT NULL,
        payload           jsonb NOT NULL DEFAULT '{}',
        priority          int NOT NULL DEFAULT 100,        -- lower runs first
        status            text NOT NULL DEFAULT 'queued'
                          CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'dead')),
        attempts          int NOT NULL DEFAULT 0,
        max_attempts      int NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
        run_at            timestamptz NOT NULL DEFAULT now(),
        lease_owner       text,
        lease_expires_at  timestamptz,
        last_heartbeat_at timestamptz,
        last_error        text,
        result            jsonb,
        idempotency_key   text,
        dag_run_id        uuid REFERENCES dag_runs(id),
        task_name         text,
        created_at        timestamptz NOT NULL DEFAULT now(),
        updated_at        timestamptz NOT NULL DEFAULT now(),
        finished_at       timestamptz,
        -- Same key on the same queue = same job. NULL keys never collide.
        UNIQUE (queue, idempotency_key)
    );

    -- The claim query only ever looks at queued rows, so index only those.
    CREATE INDEX jobs_claim_idx ON jobs (queue, priority, run_at) WHERE status = 'queued';
    -- The reaper scans running jobs by lease expiry.
    CREATE INDEX jobs_lease_idx ON jobs (lease_expires_at) WHERE status = 'running';
    CREATE INDEX jobs_dag_run_idx ON jobs (dag_run_id) WHERE dag_run_id IS NOT NULL;

    CREATE VIEW dead_letter_jobs AS SELECT * FROM jobs WHERE status = 'dead';

    CREATE TABLE job_events (
        id      bigserial PRIMARY KEY,
        job_id  uuid NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
        at      timestamptz NOT NULL DEFAULT now(),
        type    text NOT NULL,     -- enqueued, claimed, succeeded, retry, dead, ...
        detail  jsonb NOT NULL DEFAULT '{}'
    );
    CREATE INDEX job_events_job_idx ON job_events (job_id, id);

    -- Effects written by handlers. The unique key turns at-least-once delivery
    -- into exactly-once effects: a second write of the same key does nothing.
    CREATE TABLE side_effects (
        idempotency_key text PRIMARY KEY,
        job_id          uuid NOT NULL,
        data            jsonb NOT NULL DEFAULT '{}',
        created_at      timestamptz NOT NULL DEFAULT now()
    );

    -- Token buckets: one row per provider ("provider:fake-llm") or client ("ip:1.2.3.4").
    CREATE TABLE rate_buckets (
        key            text PRIMARY KEY,
        capacity       double precision NOT NULL CHECK (capacity > 0),
        refill_per_sec double precision NOT NULL CHECK (refill_per_sec > 0),
        tokens         double precision NOT NULL,
        updated_at     timestamptz NOT NULL DEFAULT now()
    );
    """)


def downgrade() -> None:
    op.execute("""
    DROP TABLE rate_buckets;
    DROP TABLE side_effects;
    DROP TABLE job_events;
    DROP VIEW dead_letter_jobs;
    DROP TABLE jobs;
    DROP TABLE dag_runs;
    """)
