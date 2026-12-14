import time

import pytest

from durableq import queue as q
from durableq.reaper import reap
from durableq.worker import Permanent, Retry
from tests.conftest import count, running_worker, wait_until


def _expire(conn, job_id):
    conn.execute("UPDATE jobs SET lease_expires_at = now() - interval '1 s' WHERE id = %s",
                 (job_id,))


def _make_ready(conn, job_id):
    conn.execute("UPDATE jobs SET run_at = now() WHERE id = %s", (job_id,))


def test_heartbeat_extends_lease(conn):
    q.enqueue(conn, "k")
    [job] = q.claim(conn, "w1", lease_seconds=5)
    assert q.heartbeat(conn, "w1", [job], lease_seconds=600) == {job["id"]}
    row = conn.execute("SELECT lease_expires_at - now() AS left FROM jobs").fetchone()
    assert row["left"].total_seconds() > 500


def test_expired_lease_is_requeued_with_backoff(conn):
    q.enqueue(conn, "k")
    [job] = q.claim(conn, "w1")
    _expire(conn, job["id"])
    [reaped] = reap(conn)
    assert reaped["status"] == "queued"
    row = conn.execute(
        "SELECT status, lease_owner, attempts, extract(epoch FROM run_at - now()) AS wait,"
        " last_error FROM jobs"
    ).fetchone()
    assert row["lease_owner"] is None and row["attempts"] == 1
    assert 0 <= row["wait"] < 1  # attempt 1: backoff in [0, 1s)
    assert "lease expired" in row["last_error"]
    assert reap(conn) == []  # nothing left to reap


def test_expired_lease_on_last_attempt_goes_dead(conn):
    q.enqueue(conn, "k", max_attempts=1)
    [job] = q.claim(conn, "w1")
    _expire(conn, job["id"])
    assert reap(conn)[0]["status"] == "dead"
    assert count("SELECT count(*) n FROM dead_letter_jobs") == 1


def test_fencing_rejects_zombie_worker(conn):
    q.enqueue(conn, "k")
    [zombie_job] = q.claim(conn, "w1")
    _expire(conn, zombie_job["id"])  # w1 "freezes" long enough to lose its lease
    reap(conn)
    _make_ready(conn, zombie_job["id"])
    [job] = q.claim(conn, "w2")

    # w1 wakes up and tries to act on a job it no longer owns.
    assert q.heartbeat(conn, "w1", [zombie_job]) == set()
    with pytest.raises(q.LeaseLost):
        q.complete(conn, zombie_job, "w1", {"by": "zombie"})
    with pytest.raises(q.LeaseLost):
        q.fail(conn, zombie_job, "w1", "zombie error")

    done = q.complete(conn, job, "w2", {"by": "w2"})
    assert done["result"] == {"by": "w2"}


def test_fencing_token_includes_attempt(conn):
    """Same worker id re-claims the job (e.g. another thread in the same process):
    the stale holder of attempt 1 still can't complete attempt 2."""
    q.enqueue(conn, "k")
    [stale] = q.claim(conn, "w1")
    _expire(conn, stale["id"])
    reap(conn)
    _make_ready(conn, stale["id"])
    [fresh] = q.claim(conn, "w1")
    assert fresh["attempts"] == 2
    with pytest.raises(q.LeaseLost):
        q.complete(conn, stale, "w1")
    q.complete(conn, fresh, "w1")


@pytest.mark.parametrize("attempt", [1, 2, 3, 5, 8, 9, 12, 30])
def test_backoff_schedule_bounds(conn, attempt):
    bound = min(300.0, 2.0 ** (attempt - 1))
    samples = [r["d"] for r in conn.execute(
        "SELECT dq_backoff(%s) AS d FROM generate_series(1, 4000)", (attempt,))]
    assert all(0 <= d < bound for d in samples)
    # Full jitter: uniform over the whole range, so the mean is about bound/2
    # and values come close to both ends.
    assert abs(sum(samples) / len(samples) - bound / 2) < bound * 0.05
    assert min(samples) < bound * 0.01 and max(samples) > bound * 0.99


def test_fail_without_retry_in_uses_backoff(conn):
    q.enqueue(conn, "k")
    [job] = q.claim(conn, "w1")
    q.fail(conn, job, "w1", "boom")
    wait = conn.execute("SELECT extract(epoch FROM run_at - now()) AS w FROM jobs").fetchone()["w"]
    assert 0 <= wait < 1


def test_replay_dead_job(conn):
    q.enqueue(conn, "k", max_attempts=1)
    [job] = q.claim(conn, "w1")
    q.fail(conn, job, "w1", "boom")
    replayed = q.replay(conn, job["id"])
    assert replayed["status"] == "queued"
    assert (replayed["attempts"], replayed["max_attempts"]) == (1, 2)  # fresh budget of 1
    assert q.replay(conn, job["id"]) is None  # only dead/failed jobs can be replayed
    [again] = q.claim(conn, "w1")
    assert again["attempts"] == 2  # attempts never go back down: it's the fencing token
    q.complete(conn, again, "w1")


def test_replay_does_not_reissue_a_zombies_fencing_token(conn):
    """Zombie holds attempt 1, gets reaped to dead, job is replayed and re-claimed by the
    same worker id: the zombie must still be rejected."""
    q.enqueue(conn, "k", max_attempts=1)
    [zombie] = q.claim(conn, "w1")
    _expire(conn, zombie["id"])
    assert reap(conn)[0]["status"] == "dead"
    q.replay(conn, zombie["id"])
    [fresh] = q.claim(conn, "w1")
    with pytest.raises(q.LeaseLost):
        q.complete(conn, zombie, "w1", {"by": "zombie"})
    assert q.complete(conn, fresh, "w1", {"by": "fresh"})["result"] == {"by": "fresh"}


def test_error_while_recording_success_fails_the_job_instead_of_stranding_it(conn):
    from datetime import datetime
    q.enqueue(conn, "bad_result", max_attempts=1)
    with running_worker({"bad_result": lambda job, pool: {"at": datetime.now()}}):
        wait_until(lambda: count("SELECT count(*) n FROM jobs WHERE status = 'dead'") == 1)
    row = conn.execute("SELECT lease_owner, last_error FROM jobs").fetchone()
    assert row["lease_owner"] is None and "not JSON serializable" in row["last_error"]


def test_worker_runs_retries_and_dead_letters(conn):
    def ok(job, pool):
        return {"double": job["payload"]["n"] * 2}

    def flaky(job, pool):
        if job["attempts"] < 3:
            raise Retry("try again", after=0)
        return {"took": job["attempts"]}

    def broken(job, pool):
        raise RuntimeError("always fails")

    def bad_input(job, pool):
        raise Permanent("invalid payload")

    handlers = {"ok": ok, "flaky": flaky, "broken": broken, "bad_input": bad_input}
    ok_job, _ = q.enqueue(conn, "ok", {"n": 21})
    flaky_job, _ = q.enqueue(conn, "flaky")
    broken_job, _ = q.enqueue(conn, "broken", max_attempts=2)
    bad_job, _ = q.enqueue(conn, "bad_input")
    unknown, _ = q.enqueue(conn, "no_such_kind")

    with running_worker(handlers, concurrency=4):
        def settled():  # skip backoff waits so the test is fast
            conn.execute("UPDATE jobs SET run_at = now() WHERE status = 'queued'")
            return count("SELECT count(*) n FROM jobs WHERE status IN ('queued', 'running')") == 0
        wait_until(settled)

    def get(job):
        return conn.execute("SELECT * FROM jobs WHERE id = %s", (job["id"],)).fetchone()

    assert get(ok_job)["result"] == {"double": 42}
    assert get(flaky_job)["status"] == "succeeded" and get(flaky_job)["attempts"] == 3
    assert get(broken_job)["status"] == "dead" and get(broken_job)["attempts"] == 2
    assert get(bad_job)["status"] == "failed" and get(bad_job)["attempts"] == 1
    assert get(unknown)["status"] == "failed"


def test_worker_recovers_job_from_crashed_worker(conn):
    """A worker that claimed a job and died: another worker's reaper picks it up."""
    q.enqueue(conn, "noop")
    q.claim(conn, "crashed-worker", lease_seconds=0.2)
    time.sleep(0.3)
    with running_worker({"noop": lambda job, pool: None}, reap_every=0.1):
        def done():
            conn.execute("UPDATE jobs SET run_at = now() WHERE status = 'queued'")
            return count("SELECT count(*) n FROM jobs WHERE status = 'succeeded'") == 1
        wait_until(done)
    events = [r["type"] for r in conn.execute("SELECT type FROM job_events ORDER BY id")]
    assert events == ["enqueued", "claimed", "lease_expired", "claimed", "succeeded"]
