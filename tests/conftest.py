"""Tests run against a real Postgres (DATABASE_URL), never mocks: the SQL is what we test."""

import psycopg
import pytest
from alembic import command
from alembic.config import Config
from psycopg.rows import dict_row

from durableq.db import database_url


@pytest.fixture(scope="session", autouse=True)
def migrated():
    command.upgrade(Config("alembic.ini"), "head")


@pytest.fixture
def conn():
    with psycopg.connect(database_url(), row_factory=dict_row, autocommit=True) as c:
        yield c
