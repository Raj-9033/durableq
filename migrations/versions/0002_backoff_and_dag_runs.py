"""Backoff function; dag_runs gets a timestamp logical_date and total_tasks."""

from alembic import op

revision = "0002"
down_revision = "0001"


def upgrade() -> None:
    op.execute("""
    -- Exponential backoff with full jitter, capped: random in [0, min(cap, base * 2^(attempt-1))).
    -- base = 1s, cap = 300s. One definition, used by fail() and by the reaper.
    CREATE FUNCTION dq_backoff(attempt int) RETURNS double precision
    LANGUAGE sql VOLATILE AS $$
        SELECT random() * least(300.0, 1.0 * power(2, greatest(attempt, 1) - 1))
    $$;

    -- Cron schedules can be finer than daily, so a run is keyed by a timestamp.
    ALTER TABLE dag_runs ALTER COLUMN logical_date TYPE timestamptz;
    -- Lets a run be settled in SQL alone: succeeded when this many tasks succeeded.
    ALTER TABLE dag_runs ADD COLUMN total_tasks int NOT NULL DEFAULT 0;
    """)


def downgrade() -> None:
    op.execute("""
    ALTER TABLE dag_runs DROP COLUMN total_tasks;
    ALTER TABLE dag_runs ALTER COLUMN logical_date TYPE date;
    DROP FUNCTION dq_backoff(int);
    """)
