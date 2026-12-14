"""durableq.migrate on throwaway databases: fresh install, re-run, Alembic-era adoption."""

from urllib.parse import urlsplit

import psycopg
import pytest

from durableq.migrate import migrate, migrations
from tests.conftest import TEST_URL

ALL = [v for v, _ in migrations()]


@pytest.fixture
def scratch_url():
    parts = urlsplit(TEST_URL)
    name = parts.path.lstrip("/") + "_migrate"
    admin = parts._replace(path="/postgres").geturl()
    with psycopg.connect(admin, autocommit=True) as c:
        c.execute(f'DROP DATABASE IF EXISTS "{name}"')
        c.execute(f'CREATE DATABASE "{name}"')
    yield parts._replace(path="/" + name).geturl()
    with psycopg.connect(admin, autocommit=True) as c:
        c.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')


def test_fresh_database_then_rerun_is_noop(scratch_url):
    with psycopg.connect(scratch_url) as c:
        assert migrate(c) == ALL
        assert migrate(c) == []
        assert c.execute("SELECT to_regclass('jobs') IS NOT NULL").fetchone()[0]


def test_adopts_alembic_schema_without_rerunning(scratch_url):
    with psycopg.connect(scratch_url) as c:
        # Simulate a 1.0 database: schema up to 0002 applied by Alembic, no tracking table.
        with c.transaction():
            for v, sql in migrations()[:2]:
                c.execute(sql)
            c.execute("CREATE TABLE alembic_version (version_num varchar(32) PRIMARY KEY)")
            c.execute("INSERT INTO alembic_version VALUES ('0002')")
        assert migrate(c) == ALL[2:]  # 0001/0002 would fail if re-run (CREATE TABLE jobs)


def test_failed_migration_leaves_database_unchanged(scratch_url, monkeypatch):
    import durableq.migrate as m

    monkeypatch.setattr(m, "migrations", lambda: [("0001", "CREATE TABLE ok (x int);"),
                                                  ("0002", "SELECT broken syntax here;")])
    with psycopg.connect(scratch_url) as c:
        with pytest.raises(psycopg.errors.SyntaxError):
            migrate(c)
        assert c.execute("SELECT to_regclass('ok')").fetchone()[0] is None
