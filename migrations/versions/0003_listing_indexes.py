"""Indexes for the API: job listing (keyset pagination) and recent-throughput stats."""

from alembic import op

revision = "0003"
down_revision = "0002"


def upgrade() -> None:
    op.execute("""
    CREATE INDEX jobs_created_idx ON jobs (created_at DESC, id DESC);
    CREATE INDEX jobs_finished_idx ON jobs (finished_at) WHERE finished_at IS NOT NULL;
    """)


def downgrade() -> None:
    op.execute("DROP INDEX jobs_finished_idx; DROP INDEX jobs_created_idx;")
