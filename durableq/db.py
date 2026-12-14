"""Postgres connection pool. Every queue operation is explicit SQL over these connections."""

import os

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

DEFAULT_URL = "postgresql://durableq:durableq@localhost:5433/durableq"


def database_url() -> str:
    return os.environ.get("DATABASE_URL", DEFAULT_URL)


def make_pool(min_size: int = 1, max_size: int = 10, autocommit: bool = False,
              check: bool = False) -> ConnectionPool:
    """Rows come back as dicts so callers read row["status"], not row[5].
    autocommit=True: each queue function's own transaction commits when it returns.
    check=True: test each connection when it is borrowed (one extra round trip), so a
    request after a database restart doesn't fail on a dead connection. Worth it for the
    API; workers skip it because their loop already retries on database errors and the
    extra round trip per borrow costs throughput (measured: about a third at 8 workers)."""
    return ConnectionPool(
        database_url(),
        min_size=min_size,
        max_size=max_size,
        kwargs={"row_factory": dict_row, "autocommit": autocommit},
        check=ConnectionPool.check_connection if check else None,
        open=True,
    )
