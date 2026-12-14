import threading
import time
from datetime import UTC, datetime

import pytest

from durableq import dag as dags
from durableq import queue as q
from durableq.scheduler import tick
from tests.conftest import count, running_worker, wait_until

DAY1 = datetime(2024, 1, 1, tzinfo=UTC)
HANDLERS = {"dag_task": dags.run_task}

# --- ordering: a -> (b, c) -> d ---
order_log: list[tuple[str, float, float]] = []
order_lock = threading.Lock()
ordering = dags.DAG("t_ordering", schedule="@daily")


def _record(ctx):
    start = time.monotonic()
    time.sleep(0.2)
    with order_lock:
        order_log.append((ctx.task, start, time.monotonic()))


@ordering.task()
def a(ctx):
    _record(ctx)


@ordering.task(deps=["a"])
def b(ctx):
    _record(ctx)


@ordering.task(deps=["a"])
def c(ctx):
    _record(ctx)


@ordering.task(deps=["b", "c"])
def d(ctx):
    _record(ctx)
    return {"done": True}


# --- fan-in stress: root -> p0..p7 -> join ---
fanin = dags.DAG("t_fanin", schedule="@daily")


@fanin.task()
def root(ctx):
    return None


for i in range(8):
    def _p(ctx):
        time.sleep(0.01)
    _p.__name__ = f"p{i}"
    fanin.task(deps=["root"])(_p)


@fanin.task(deps=[f"p{i}" for i in range(8)])
def join(ctx):
    return None


# --- failure + replay: first -> flaky_step -> last ---
failing = dags.DAG("t_failing", schedule="@daily")
should_fail = {"value": True}


@failing.task()
def first(ctx):
    return None


@failing.task(deps=["first"])
def flaky_step(ctx):
    if should_fail["value"]:
        raise q.Permanent("upstream file missing")


@failing.task(deps=["flaky_step"])
def last(ctx):
    return None


def _run_status(conn, run_id):
    return conn.execute("SELECT status FROM dag_runs WHERE id = %s", (run_id,)).fetchone()["status"]


def _settled(conn, run_id):
    return lambda: _run_status(conn, run_id) != "running"


def test_dependency_ordering(conn):
    order_log.clear()
    run, created = dags.create_run(conn, ordering, DAY1)
    assert created
    assert count("SELECT count(*) n FROM jobs") == 1  # only the root is enqueued up front
    with running_worker(HANDLERS, concurrency=4):
        wait_until(_settled(conn, run["id"]))
    assert _run_status(conn, run["id"]) == "succeeded"
    when = {name: (start, end) for name, start, end in order_log}
    assert set(when) == {"a", "b", "c", "d"}
    assert when["b"][0] >= when["a"][1] and when["c"][0] >= when["a"][1]
    assert when["d"][0] >= max(when["b"][1], when["c"][1])
    # b and c ran in parallel: their run times overlap (independent of machine speed)
    assert when["b"][0] < when["c"][1] and when["c"][0] < when["b"][1]


def test_fan_in_is_enqueued_exactly_once_under_concurrency(conn):
    runs = dags.backfill(conn, fanin, DAY1, datetime(2024, 1, 10, tzinfo=UTC))
    assert len(runs) == 10
    with running_worker(HANDLERS, concurrency=8):
        wait_until(lambda: count("SELECT count(*) n FROM dag_runs WHERE status = 'running'") == 0,
                   timeout=30)
    assert count("SELECT count(*) n FROM dag_runs WHERE status = 'succeeded'") == 10
    assert count("SELECT count(*) n FROM jobs WHERE task_name = 'join'") == 10
    assert count("SELECT count(*) n FROM jobs WHERE status = 'succeeded'") == 10 * 10


def test_backfill_is_idempotent(conn):
    first_pass = dags.backfill(conn, ordering, DAY1, datetime(2024, 1, 3, tzinfo=UTC))
    assert [created for _, created in first_pass] == [True] * 3
    second = dags.backfill(conn, ordering, DAY1, datetime(2024, 1, 5, tzinfo=UTC))
    assert [created for _, created in second] == [False, False, False, True, True]
    assert [r["id"] for r, _ in second[:3]] == [r["id"] for r, _ in first_pass]
    assert count("SELECT count(*) n FROM dag_runs") == 5
    assert count("SELECT count(*) n FROM jobs") == 5  # one root task per run, no duplicates


def test_backfill_has_a_size_limit(conn):
    with pytest.raises(ValueError):
        dags.backfill(conn, ordering, DAY1, datetime(2030, 1, 1, tzinfo=UTC))


def test_failed_task_fails_the_run_and_replay_resumes_it(conn):
    should_fail["value"] = True
    run, _ = dags.create_run(conn, failing, DAY1)
    with running_worker(HANDLERS):
        wait_until(_settled(conn, run["id"]))
        assert _run_status(conn, run["id"]) == "failed"
        assert count("SELECT count(*) n FROM jobs WHERE task_name = 'last'") == 0  # never ran

        should_fail["value"] = False
        job_id = conn.execute("SELECT id FROM jobs WHERE task_name = 'flaky_step'").fetchone()["id"]
        q.replay(conn, job_id)
        assert _run_status(conn, run["id"]) == "running"  # replay reopens the run
        wait_until(_settled(conn, run["id"]))
    assert _run_status(conn, run["id"]) == "succeeded"


def test_dependencies_must_be_defined_first():
    d = dags.DAG("t_invalid")
    with pytest.raises(ValueError, match="unknown dependency"):
        @d.task(deps=["later"])
        def early(ctx):
            pass


def test_scheduler_tick_creates_each_run_once(conn):
    cron = dags.DAG("t_cron", schedule="*/5 * * * *")
    cron.task()(lambda ctx: None)
    try:
        at = datetime(2024, 1, 1, 12, 7, tzinfo=UTC)
        assert [r["logical_date"] for r in tick(conn, at) if r["dag"] == "t_cron"] == [
            datetime(2024, 1, 1, 12, 5, tzinfo=UTC)]
        assert [r for r in tick(conn, at) if r["dag"] == "t_cron"] == []  # same tick again
        later = [r["logical_date"] for r in tick(conn, datetime(2024, 1, 1, 12, 11, tzinfo=UTC))
                 if r["dag"] == "t_cron"]
        assert later == [datetime(2024, 1, 1, 12, 10, tzinfo=UTC)]
    finally:
        del dags.REGISTRY["t_cron"]


# --- branch failure + replay: A -> B, A -> C -> D ---
branchy = dags.DAG("t_branchy", schedule="@daily")
branch_fail = {"value": True}


@branchy.task()
def start(ctx):
    return None


@branchy.task(deps=["start"])
def fragile(ctx):
    if branch_fail["value"]:
        raise q.Permanent("broken")


@branchy.task(deps=["start"])
def slow_branch(ctx):
    time.sleep(0.3)  # still running when `fragile` fails the run


@branchy.task(deps=["slow_branch"])
def after_slow(ctx):
    return None


def test_replay_after_branch_failure_finishes_the_whole_run(conn):
    """A sibling that succeeds while the run is failed must not strand its children:
    after replaying the failed task, the run has to reach succeeded."""
    branch_fail["value"] = True
    run, _ = dags.create_run(conn, branchy, DAY1)
    with running_worker(HANDLERS, concurrency=4):
        wait_until(lambda: count("SELECT count(*) n FROM jobs WHERE task_name = 'slow_branch'"
                                 " AND status = 'succeeded'") == 1)
        assert _run_status(conn, run["id"]) == "failed"
        branch_fail["value"] = False
        job_id = conn.execute("SELECT id FROM jobs WHERE task_name = 'fragile'").fetchone()["id"]
        q.replay(conn, job_id)
        wait_until(_settled(conn, run["id"]))
    assert _run_status(conn, run["id"]) == "succeeded"
    assert count("SELECT count(*) n FROM jobs WHERE task_name = 'after_slow'") == 1
