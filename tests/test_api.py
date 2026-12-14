import pytest
from fastapi.testclient import TestClient

from api.main import app
from durableq import queue as q
from tests.conftest import running_worker, wait_until

ADMIN = {"Authorization": "Bearer test-token"}


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv("ADMIN_TOKEN", "test-token")
    monkeypatch.setattr("api.main._stats_cache", (0.0, {}))  # no stats leaking between tests
    with TestClient(app) as c:
        yield c


def test_metrics_exposes_every_series(client, conn):
    from examples.app import HANDLERS
    q.enqueue(conn, "noop")
    with running_worker(HANDLERS):
        wait_until(lambda: client.get("/jobs?status=succeeded").json())
    body = client.get("/metrics").text
    for name in ["durableq_jobs_enqueued_total", "durableq_jobs_completed_total",
                 "durableq_job_retries_total", "durableq_jobs_dead_lettered_total",
                 "durableq_leases_expired_total", "durableq_rate_limited_total",
                 "durableq_job_duration_seconds_bucket", "durableq_claim_latency_seconds_bucket"]:
        assert f"# TYPE {name.removesuffix('_total').removesuffix('_bucket')}" in body, name
    assert 'durableq_jobs_completed_total{kind="noop",queue="default",status="succeeded"}' in body
    q.enqueue(conn, "noop")
    assert 'durableq_queue_depth{queue="default",status="queued"} 1.0' in client.get(
        "/metrics").text


def test_enqueue_needs_admin_token_and_is_idempotent(client):
    body = {"kind": "noop", "idempotency_key": "abc"}
    assert client.post("/jobs", json=body).status_code == 401
    assert client.post("/jobs", json=body, headers={"Authorization": "Bearer nope"}
                       ).status_code == 401
    first = client.post("/jobs", json=body, headers=ADMIN)
    again = client.post("/jobs", json=body, headers=ADMIN)
    assert (first.status_code, again.status_code) == (201, 200)
    assert first.json()["id"] == again.json()["id"]


def test_admin_endpoints_disabled_without_token(monkeypatch):
    monkeypatch.delenv("ADMIN_TOKEN", raising=False)
    with TestClient(app) as c:
        assert c.post("/jobs", json={"kind": "noop"}, headers={"Authorization": "Bearer "}
                      ).status_code == 401


def test_pagination_handles_created_at_ties(client, conn):
    with conn.transaction():  # one transaction: all 5 share created_at
        ids = {str(q.enqueue(conn, "k")[0]["id"]) for _ in range(5)}
    seen, cursor = [], {}
    while page := client.get("/jobs", params={"limit": 2, **cursor}).json():
        seen += [j["id"] for j in page]
        cursor = {"before": page[-1]["created_at"], "before_id": page[-1]["id"]}
    assert len(seen) == 5 and set(seen) == ids


def test_list_get_and_events(client, conn):
    job, _ = q.enqueue(conn, "a", {"x": 1})
    q.enqueue(conn, "b")
    assert [j["kind"] for j in client.get("/jobs?kind=a").json()] == ["a"]
    assert len(client.get("/jobs?status=queued").json()) == 2
    assert client.get("/jobs?status=bogus").status_code == 422
    page1 = client.get("/jobs?limit=1").json()
    page2 = client.get("/jobs", params={"limit": 1, "before": page1[0]["created_at"]}).json()
    assert page1[0]["id"] != page2[0]["id"]
    assert client.get(f"/jobs/{job['id']}").json()["payload"] == {"x": 1}
    assert [e["type"] for e in client.get(f"/jobs/{job['id']}/events").json()] == ["enqueued"]
    assert client.get("/jobs/00000000-0000-0000-0000-000000000000").status_code == 404


def test_dlq_list_and_replay(client, conn):
    q.enqueue(conn, "k", max_attempts=1)
    [job] = q.claim(conn, "w1")
    q.fail(conn, job, "w1", "boom")
    [dead] = client.get("/dlq").json()
    assert dead["id"] == str(job["id"]) and dead["last_error"] == "boom"
    url = f"/dlq/{job['id']}/replay"
    assert client.post(url).status_code == 401
    assert client.post(url, headers=ADMIN).json()["status"] == "queued"
    assert client.post(url, headers=ADMIN).status_code == 409  # not dead anymore
    assert client.get("/dlq").json() == []


def test_dags_backfill_and_run_detail(client):
    names = [d["name"] for d in client.get("/dags").json()]
    assert {"nyc_taxi_etl", "llm_digest"} <= set(names)
    body = {"start": "2024-01-01", "end": "2024-03-01"}
    assert client.post("/dags/nyc_taxi_etl/backfill", json=body).status_code == 401
    created = client.post("/dags/nyc_taxi_etl/backfill", json=body, headers=ADMIN).json()
    assert [r["created"] for r in created] == [True, True, True]
    again = client.post("/dags/nyc_taxi_etl/backfill", json=body, headers=ADMIN).json()
    assert [r["created"] for r in again] == [False, False, False]
    assert len(client.get("/dag-runs?dag=nyc_taxi_etl").json()) == 3

    run = client.get(f"/dag-runs/{created[0]['id']}").json()
    states = {t["name"]: t["status"] for t in run["tasks"]}
    assert states["download"] == "queued" and states["report"] == "pending"
    assert run["tasks"][-1]["deps"] == ["daily_totals", "zone_totals"]
    too_big = {"start": "2000-01-01", "end": "2100-01-01"}
    assert client.post("/dags/nyc_taxi_etl/backfill", json=too_big, headers=ADMIN
                       ).status_code == 422


def test_demo_is_rate_limited_per_ip(client):
    for _ in range(3):
        r = client.post("/demo/run")
        assert r.status_code == 200
    assert r.json()["llm_jobs"] == 20
    limited = client.post("/demo/run")
    assert limited.status_code == 429 and int(limited.headers["Retry-After"]) > 0


def test_stats(client, conn):
    q.enqueue(conn, "k")
    s = client.get("/stats").json()
    assert s["by_status"]["queued"] == 1 and s["by_status"]["dead"] == 0


def test_cors_only_allows_dashboard_origin(client):
    ok = client.get("/healthz", headers={"Origin": "http://localhost:5173"})
    assert ok.headers["access-control-allow-origin"] == "http://localhost:5173"
    other = client.get("/healthz", headers={"Origin": "https://evil.example"})
    assert "access-control-allow-origin" not in other.headers


def test_demo_has_a_global_cap_across_ips(client):
    import api.main as m
    from durableq import ratelimit
    with m.app.state.pool.connection() as c:  # use up the global budget
        while ratelimit.take(c, "demo:global", 1, *m.DEMO_GLOBAL_BUDGET) == 0:
            pass
    assert client.post("/demo/run").status_code == 429


def test_large_bodies_are_rejected_before_auth(client):
    big = {"kind": "noop", "payload": {"x": "a" * 100_000}}
    assert client.post("/jobs", json=big).status_code == 413


def test_ipv6_clients_share_a_bucket_per_64():
    from types import SimpleNamespace

    from api.main import _client_key
    def req(host):
        return SimpleNamespace(client=SimpleNamespace(host=host))
    assert _client_key(req("2001:db8:1:2::1")) == _client_key(req("2001:db8:1:2:ffff::9"))
    assert _client_key(req("203.0.113.7")) == "203.0.113.7"


def test_embedded_mode_runs_jobs_and_cron_inside_the_api(monkeypatch, conn):
    """Single-process mode for free hosting: the API process also works the queue."""
    from tests.conftest import count, wait_until
    monkeypatch.setenv("ADMIN_TOKEN", "test-token")
    monkeypatch.setenv("EMBEDDED_WORKER_CONCURRENCY", "2")
    with TestClient(app) as c:
        job = c.post("/jobs", json={"kind": "noop"}, headers=ADMIN).json()
        wait_until(lambda: c.get(f"/jobs/{job['id']}").json()["status"] == "succeeded")
        # the scheduler thread created the always-on demo DAG's run
        wait_until(lambda: count("SELECT count(*) n FROM dag_runs WHERE dag = 'llm_digest'") >= 1)
