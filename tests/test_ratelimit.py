import threading
import time

import pytest

from durableq import queue as q
from durableq import ratelimit
from durableq.worker import Worker
from examples.fake_llm_jobs import fake_llm
from tests.conftest import connect, count, running_worker, wait_until


def test_take_and_wait(conn):
    assert ratelimit.take(conn, "k", 60, capacity=100, refill_per_sec=10) == 0
    wait = ratelimit.take(conn, "k", 60, capacity=100, refill_per_sec=10)
    assert 1.9 < wait <= 2.0  # 40 left, need 60, refill 10/s -> about 2 s
    tokens = conn.execute("SELECT tokens FROM rate_buckets").fetchone()["tokens"]
    assert 40 <= tokens < 41  # a short take doesn't spend anything


def test_refill_is_capped_at_capacity(conn):
    ratelimit.take(conn, "k", 100, capacity=100, refill_per_sec=10)
    conn.execute("UPDATE rate_buckets SET updated_at = now() - interval '1 hour'")
    assert ratelimit.take(conn, "k", 100, capacity=100, refill_per_sec=10) == 0
    assert ratelimit.take(conn, "k", 1, capacity=100, refill_per_sec=10) > 0


def test_cost_over_capacity_is_rejected(conn):
    with pytest.raises(ValueError):
        ratelimit.take(conn, "k", 101, capacity=100, refill_per_sec=10)


def test_concurrent_takes_never_overspend():
    n = 20
    waits: list = [None] * n
    start = threading.Barrier(n)

    def run(i):
        with connect() as c:
            start.wait()
            waits[i] = ratelimit.take(c, "k", 10, capacity=100, refill_per_sec=0.001)

    threads = [threading.Thread(target=run, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sum(w == 0 for w in waits) == 10  # exactly capacity / cost succeed


def _llm_job(conn, cost):
    job, _ = q.enqueue(conn, "fake_llm", {"provider": "fake-llm", "cost": cost, "prompt": "hi",
                                          "latency": [0, 0], "p429": 0, "p500": 0})
    return job


def test_short_budget_defers_without_using_an_attempt(conn):
    capacity, refill = ratelimit.PROVIDERS["fake-llm"]
    ratelimit.take(conn, "provider:fake-llm", capacity, capacity, refill)  # drain it
    _llm_job(conn, 3000)
    calls = []
    worker = Worker({"fake_llm": lambda job, pool: calls.append(job)})
    try:
        [job] = q.claim(conn, worker.id)
        assert job["attempts"] == 1
        worker.process(job)
    finally:
        worker.pool.close()
    row = conn.execute(
        "SELECT status, attempts, extract(epoch FROM run_at - now()) AS wait FROM jobs"
    ).fetchone()
    assert calls == []  # the handler never ran
    assert row["status"] == "queued" and row["attempts"] == 0  # attempt refunded
    # 3000 tokens at 1500/s = 2 s at most; a slow machine refills a little between the
    # drain and the take, so it can be somewhat less, never more.
    assert 1.0 < row["wait"] <= 2.01
    events = [r["type"] for r in conn.execute("SELECT type FROM job_events ORDER BY id")]
    assert events == ["enqueued", "claimed", "deferred"]


def test_cost_over_capacity_fails_permanently(conn):
    _llm_job(conn, 10**9)
    worker = Worker({"fake_llm": fake_llm})
    try:
        [job] = q.claim(conn, worker.id)
        worker.process(job)
    finally:
        worker.pool.close()
    assert conn.execute("SELECT status FROM jobs").fetchone()["status"] == "failed"


def test_enqueue_notifies_listeners_on_commit(conn):
    with connect() as listener:
        listener.execute(f"LISTEN {q.NOTIFY_CHANNEL}")
        with conn.transaction():
            q.enqueue(conn, "k", queue="emails")
            assert list(listener.notifies(timeout=0.2, stop_after=1)) == []  # not yet
        [note] = listener.notifies(timeout=2, stop_after=1)
        assert note.payload == "emails"
        q.enqueue(conn, "k", idempotency_key="x")
        list(listener.notifies(timeout=2, stop_after=1))
        q.enqueue(conn, "k", idempotency_key="x")  # duplicate: nothing new, no notify
        assert list(listener.notifies(timeout=0.2, stop_after=1)) == []


def test_worker_wakes_on_notify_not_poll(conn):
    """With a 30 s poll interval, only NOTIFY can make the job run quickly."""
    with running_worker({"noop": lambda job, pool: None}, poll_seconds=30):
        time.sleep(0.3)  # worker is now asleep in LISTEN
        q.enqueue(conn, "noop")
        wait_until(lambda: count("SELECT count(*) n FROM jobs WHERE status='succeeded'") == 1,
                   timeout=3)


def test_fake_llm_jobs_survive_429s_and_500s(conn):
    for i in range(30):
        q.enqueue(conn, "fake_llm", {"provider": "fake-llm", "cost": 100, "prompt": f"p{i}",
                                     "latency": [0.001, 0.01], "p429": 0.3, "p500": 0.2,
                                     "retry_after": 0.01}, max_attempts=20)
    with running_worker({"fake_llm": fake_llm}, concurrency=8):
        def done():
            conn.execute("UPDATE jobs SET run_at = now() WHERE status = 'queued'")  # skip backoff
            return count("SELECT count(*) n FROM jobs WHERE status = 'succeeded'") == 30
        wait_until(done, timeout=20)
    assert count("SELECT count(*) n FROM jobs WHERE attempts > 1") > 0  # errors happened
    result = conn.execute("SELECT result FROM jobs LIMIT 1").fetchone()["result"]
    assert result["model"] == "fake-llm-1"
    assert result["prompt_tokens"] + result["completion_tokens"] == 100


def test_waiting_jobs_line_up_instead_of_stampeding(conn):
    """Each deferred job reserves its tokens, so their wake-up times are spaced by
    cost/rate, and a deferred job runs on its next claim without taking again."""
    capacity, refill = ratelimit.PROVIDERS["fake-llm"]
    ratelimit.take(conn, "provider:fake-llm", capacity, capacity, refill)  # drain it
    for _ in range(5):
        _llm_job(conn, 1500)
    calls = []
    worker = Worker({"fake_llm": lambda job, pool: calls.append(job["id"])})
    try:
        for job in q.claim(conn, worker.id, n=5):
            worker.process(job)
        waits = [r["w"] for r in conn.execute(
            "SELECT extract(epoch FROM run_at - now()) AS w FROM jobs ORDER BY run_at")]
        # Spaced one second apart (1500 tokens at 1500/s each). Check the gaps, not absolute
        # times: on a slow machine the bucket refills a little while the test runs.
        waits = [float(w) for w in waits]
        assert waits[0] <= 1.01, waits
        assert all(abs((b - a) - 1.0) < 0.15 for a, b in zip(waits, waits[1:], strict=False)), waits
        conn.execute("UPDATE jobs SET run_at = now()")
        for job in q.claim(conn, worker.id, n=5):
            worker.process(job)  # reserved: runs without touching the bucket again
    finally:
        worker.pool.close()
    assert len(calls) == 5
    assert count("SELECT count(*) n FROM job_events WHERE type = 'deferred'") == 5


def test_invalid_cost_fails_permanently(conn):
    for cost in ("lots", -100):
        job, _ = q.enqueue(conn, "fake_llm", {"provider": "fake-llm", "cost": cost, "prompt": "x"})
    worker = Worker({"fake_llm": fake_llm})
    try:
        for job in q.claim(conn, worker.id, n=2):
            worker.process(job)
    finally:
        worker.pool.close()
    assert count("SELECT count(*) n FROM jobs WHERE status = 'failed'") == 2
