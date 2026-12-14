"""Index for the public /stats endpoint's "retries in the last hour" count."""

from alembic import op

revision = "0004"
down_revision = "0003"


def upgrade() -> None:
    op.execute("CREATE INDEX job_events_retry_at_idx ON job_events (at)"
               " WHERE type = 'retry_scheduled'")


def downgrade() -> None:
    op.execute("DROP INDEX job_events_retry_at_idx")
