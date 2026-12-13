from fastapi.testclient import TestClient

from api.main import app


def test_schema_exists(conn):
    rows = conn.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'"
    ).fetchall()
    names = {r["table_name"] for r in rows}
    assert {"jobs", "job_events", "side_effects", "rate_buckets", "dag_runs",
            "dead_letter_jobs"} <= names


def test_healthz():
    with TestClient(app) as client:
        assert client.get("/healthz").json() == {"ok": True}
