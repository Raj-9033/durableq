"""Tests run against a real Postgres, never mocks: the SQL is what we test.

They use a separate `<db>_test` database (created on demand) so TRUNCATE between
tests never touches the dev database.
"""

import os
import threading
import time
from contextlib import contextmanager
from urllib.parse import urlsplit

import psycopg
import pytest
from alembic import command
from alembic.config import Config
from psycopg.rows import dict_row

from durableq.db import database_url
from durableq.worker import Worker

_base = database_url()
_parts = urlsplit(_base)
_test_db = _parts.path.lstrip("/") + "_test"
TEST_URL = _parts._replace(path="/" + _test_db).geturl()
os.environ["DATABASE_URL"] = TEST_URL  # everything below (alembic, API pool) uses it


def connect() -> psycopg.Connection:
    return psycopg.connect(TEST_URL, row_factory=dict_row, autocommit=True)


@pytest.fixture(scope="session", autouse=True)
def migrated():
    with psycopg.connect(_base, autocommit=True) as c:
        if not c.execute("SELECT 1 FROM pg_database WHERE datname = %s", (_test_db,)).fetchone():
            c.execute(f'CREATE DATABASE "{_test_db}"')
    command.upgrade(Config("alembic.ini"), "head")


@pytest.fixture(autouse=True)
def clean(migrated):
    with connect() as c:
        c.execute("TRUNCATE jobs, job_events, side_effects, rate_buckets, dag_runs CASCADE")


@pytest.fixture
def conn():
    with connect() as c:
        yield c


def wait_until(predicate, timeout: float = 10.0, every: float = 0.05):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(every)
    raise AssertionError("condition not met in time")


@contextmanager
def running_worker(handlers, **kwargs):
    """A real Worker on a background thread, stopped (gracefully) at the end."""
    kwargs.setdefault("poll_seconds", 0.1)
    worker = Worker(handlers, **kwargs)
    thread = threading.Thread(target=worker.run)
    thread.start()
    try:
        yield worker
    finally:
        worker.stop()
        thread.join(timeout=10)
        assert not thread.is_alive(), "worker did not stop"
        worker.pool.close()


def count(sql: str, *params) -> int:
    with connect() as c:
        return c.execute(sql, params).fetchone()["n"]
