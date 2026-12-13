"""Alembic runs our raw-SQL migrations. SQLAlchemy is only used here, never in the engine."""

from alembic import context
from sqlalchemy import create_engine

from durableq.db import database_url


def run() -> None:
    # Tell SQLAlchemy to use psycopg 3 (the same driver the engine uses).
    url = database_url().replace("postgresql://", "postgresql+psycopg://", 1)
    with create_engine(url).connect() as conn:
        context.configure(connection=conn)
        with context.begin_transaction():
            context.run_migrations()


run()
