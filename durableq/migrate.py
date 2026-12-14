"""Create or upgrade DurableQ's tables in any Postgres database (13+).

    python -m durableq.migrate          # uses DATABASE_URL
    durableq.migrate.migrate(conn)      # from your app, at startup

The schema lives in durableq/sql/NNNN_*.sql, applied in order, each at most once: applied
versions are recorded in `durableq_migrations`. Everything runs in one transaction under an
advisory lock, so app instances booting at the same time can't apply a file twice, and a
failing file leaves the database as it was. Migrations are forward-only.
"""

from importlib.resources import files

import psycopg
from psycopg.rows import tuple_row

LOCK_KEY = 0x4451_4D49  # "DQMI": any constant works; only migrate() takes this lock


def migrations() -> list[tuple[str, str]]:
    """[(version, sql)] sorted by version, from the files shipped inside the package."""
    found = sorted(f for f in files("durableq").joinpath("sql").iterdir()
                   if f.name.endswith(".sql"))
    return [(f.name[:4], f.read_text()) for f in found]


def migrate(conn: psycopg.Connection) -> list[str]:
    """Apply pending migrations; return the versions applied (empty if up to date)."""
    applied_now = []
    cur = conn.cursor(row_factory=tuple_row)  # callers' connections may use dict_row
    with conn.transaction():
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_KEY,))
        cur.execute("""CREATE TABLE IF NOT EXISTS durableq_migrations (
                           version    text PRIMARY KEY,
                           applied_at timestamptz NOT NULL DEFAULT now())""")
        done = {v for (v,) in cur.execute("SELECT version FROM durableq_migrations")}
        if not done:
            done = _adopt_alembic(cur)
        for version, sql in migrations():
            if version in done:
                continue
            cur.execute(sql)  # no parameters: psycopg allows several statements
            cur.execute("INSERT INTO durableq_migrations (version) VALUES (%s)", (version,))
            applied_now.append(version)
    return applied_now


def _adopt_alembic(cur: psycopg.Cursor) -> set[str]:
    """Databases created by DurableQ <= 1.0 were migrated by Alembic, with revisions named
    like the SQL files. Record those as applied instead of running them again."""
    if cur.execute("SELECT to_regclass('alembic_version')").fetchone()[0] is None:
        return set()
    row = cur.execute("SELECT version_num FROM alembic_version").fetchone()
    if row is None:
        return set()
    adopted = {v for v, _ in migrations() if v <= row[0]}
    for v in sorted(adopted):
        cur.execute("INSERT INTO durableq_migrations (version) VALUES (%s)", (v,))
    return adopted


def main() -> None:
    from durableq.db import database_url

    with psycopg.connect(database_url()) as conn:
        applied = migrate(conn)
    print(f"applied: {', '.join(applied)}" if applied else "up to date")


if __name__ == "__main__":
    main()
