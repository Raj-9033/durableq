import threading

import pytest

from durableq import queue as q
from tests.conftest import connect


def test_claim_order_and_lease(conn):
    q.enqueue(conn, "k", priority=200)
    urgent, _ = q.enqueue(conn, "k", priority=1)
    [job] = q.claim(conn, "w1")
    assert job["id"] == urgent["id"]  # lower priority number runs first
    assert job["status"] == "running" and job["lease_owner"] == "w1" and job["attempts"] == 1
    assert job["lease_expires_at"] > job["last_heartbeat_at"]


def test_future_jobs_are_not_claimed(conn):
    q.enqueue(conn, "k", run_at=conn.execute("SELECT now() + interval '1 hour' t").fetchone()["t"])
    assert q.claim(conn, "w1") == []


def test_concurrent_workers_never_claim_the_same_job():
    total, workers = 500, 8
    with connect() as c:
        for i in range(total):
            q.enqueue(c, "noop", {"i": i})

    claimed: list[list] = [[] for _ in range(workers)]
    start = threading.Barrier(workers)

    def run(w: int):
        with connect() as c:
            start.wait()  # all workers hit the queue at the same moment
            while batch := q.claim(c, f"w{w}", n=5):
                claimed[w] += [j["id"] for j in batch]

    threads = [threading.Thread(target=run, args=(w,)) for w in range(workers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    ids = [i for per_worker in claimed for i in per_worker]
    assert len(ids) == total
    assert len(set(ids)) == total  # no job claimed twice
    assert sum(1 for per_worker in claimed if per_worker) > 1  # work really was shared
    with connect() as c:
        row = c.execute("SELECT count(*) n, max(attempts) a FROM jobs WHERE status='running'")
        assert row.fetchone() == {"n": total, "a": 1}


def test_idempotency_key_dedupe(conn):
    a, created_a = q.enqueue(conn, "k", {"v": 1}, idempotency_key="order-42")
    b, created_b = q.enqueue(conn, "k", {"v": 2}, idempotency_key="order-42")
    assert created_a and not created_b
    assert b["id"] == a["id"] and b["payload"] == {"v": 1}  # the original wins

    other_queue, created = q.enqueue(conn, "k", queue="other", idempotency_key="order-42")
    assert created and other_queue["id"] != a["id"]  # keys are scoped per queue

    q.enqueue(conn, "k")
    q.enqueue(conn, "k")  # NULL keys never collide
    assert conn.execute("SELECT count(*) n FROM jobs").fetchone()["n"] == 4


def test_concurrent_enqueue_same_key_creates_one_job():
    n = 10
    results: list = [None] * n
    start = threading.Barrier(n)

    def run(i: int):
        with connect() as c:
            start.wait()
            results[i] = q.enqueue(c, "k", idempotency_key="same")

    threads = [threading.Thread(target=run, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len({job["id"] for job, _ in results}) == 1
    assert sum(created for _, created in results) == 1


def test_complete(conn):
    q.enqueue(conn, "k")
    [job] = q.claim(conn, "w1")
    done = q.complete(conn, job["id"], "w1", {"answer": 42})
    assert done["status"] == "succeeded" and done["result"] == {"answer": 42}
    events = conn.execute(
        "SELECT type FROM job_events WHERE job_id = %s ORDER BY id", (job["id"],)
    ).fetchall()
    assert [e["type"] for e in events] == ["enqueued", "claimed", "succeeded"]


def test_complete_by_non_owner_is_rejected(conn):
    q.enqueue(conn, "k")
    [job] = q.claim(conn, "w1")
    with pytest.raises(q.LeaseLost):
        q.complete(conn, job["id"], "w2")
    assert conn.execute("SELECT status FROM jobs").fetchone()["status"] == "running"


def test_fail_retries_then_dead(conn):
    q.enqueue(conn, "k", max_attempts=2)
    [job] = q.claim(conn, "w1")
    assert q.fail(conn, job["id"], "w1", "boom")["status"] == "queued"
    [job] = q.claim(conn, "w1")
    dead = q.fail(conn, job["id"], "w1", "boom again")
    assert dead["status"] == "dead" and dead["attempts"] == 2 and dead["last_error"] == "boom again"
    assert conn.execute("SELECT count(*) n FROM dead_letter_jobs").fetchone()["n"] == 1


def test_permanent_failure_skips_retries(conn):
    q.enqueue(conn, "k", max_attempts=5)
    [job] = q.claim(conn, "w1")
    failed = q.fail(conn, job["id"], "w1", "bad input", retryable=False)
    assert failed["status"] == "failed" and failed["attempts"] == 1
