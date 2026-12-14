"""DAG workflows on top of the queue: every task run is an ordinary job.

    etl = DAG("nyc_taxi_etl", schedule="@monthly")

    @etl.task()
    def download(ctx): ...

    @etl.task(deps=["download"])
    def clean(ctx): ...

- One `dag_runs` row per (dag, logical_date), unique, so creating a run twice (scheduler
  restarts, overlapping backfills) is a no-op.
- Root tasks are enqueued with the run, in the same transaction.
- When a task succeeds, the dependents whose deps have all succeeded are enqueued in the
  same transaction as the completion: no window where a task is done but its
  dependents are lost.
- Task jobs use the idempotency key "dag:<run>:<task>", so a dependent can't be
  enqueued twice even if two parents race to enqueue it.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from croniter import croniter
from psycopg import Connection
from psycopg_pool import ConnectionPool

from durableq import queue as q

REGISTRY: dict[str, "DAG"] = {}
MAX_BACKFILL_RUNS = 1000


@dataclass(frozen=True)
class TaskContext:
    dag: str
    task: str
    logical_date: datetime
    dag_run_id: object
    job: dict
    pool: ConnectionPool


@dataclass(frozen=True)
class Task:
    name: str
    fn: Callable[[TaskContext], dict | None]
    deps: tuple[str, ...]
    max_attempts: int
    provider: str | None  # optional rate budget (see ratelimit.py)
    cost: float


class DAG:
    def __init__(self, name: str, schedule: str | None = None, paused: bool = False):
        """schedule: cron expression; also the cadence for backfills.
        paused: the scheduler won't create runs (backfills and manual runs still work)."""
        if schedule and not croniter.is_valid(schedule):
            raise ValueError(f"invalid cron expression {schedule!r}")
        self.name, self.schedule, self.paused = name, schedule, paused
        self.tasks: dict[str, Task] = {}
        REGISTRY[name] = self

    def task(self, deps=(), *, max_attempts: int = 3, provider: str | None = None,
             cost: float = 0):
        def register(fn):
            for d in deps:
                # Deps must be defined first, which makes cycles impossible by construction.
                if d not in self.tasks:
                    raise ValueError(f"{self.name}.{fn.__name__}: unknown dependency {d!r} "
                                     "(define dependencies before the tasks that use them)")
            self.tasks[fn.__name__] = Task(fn.__name__, fn, tuple(deps), max_attempts,
                                           provider, cost)
            return fn
        return register

    def describe(self) -> dict:
        return {"name": self.name, "schedule": self.schedule, "paused": self.paused,
                "tasks": [{"name": t.name, "deps": list(t.deps)} for t in self.tasks.values()]}


def _enqueue_task(conn: Connection, dag: DAG, run: dict, task: Task) -> None:
    # UTC, not the DB session's time zone: in America/New_York "2024-01-01 00:00Z" would
    # come back as 2023-12-31 19:00 and a monthly task would process December.
    payload = {"dag": dag.name, "task": task.name,
               "logical_date": run["logical_date"].astimezone(UTC).isoformat()}
    if task.provider:
        payload |= {"provider": task.provider, "cost": task.cost}
    q.enqueue(conn, "dag_task", payload, max_attempts=task.max_attempts,
              idempotency_key=f"dag:{run['id']}:{task.name}",
              dag_run_id=run["id"], task_name=task.name)


def create_run(conn: Connection, dag: DAG, logical_date: datetime) -> tuple[dict, bool]:
    """Create the run for (dag, logical_date) and enqueue its root tasks.
    Returns (run, created); an existing run is returned untouched."""
    with conn.transaction():
        run = conn.execute(
            "INSERT INTO dag_runs (dag, logical_date, total_tasks) VALUES (%s, %s, %s)"
            " ON CONFLICT (dag, logical_date) DO NOTHING RETURNING *",
            (dag.name, logical_date, len(dag.tasks)),
        ).fetchone()
        if run is None:
            return conn.execute(
                "SELECT * FROM dag_runs WHERE dag = %s AND logical_date = %s",
                (dag.name, logical_date),
            ).fetchone(), False
        for task in dag.tasks.values():
            if not task.deps:
                _enqueue_task(conn, dag, run, task)
        return run, True


def schedule_times(dag: DAG, start: datetime, end: datetime) -> list[datetime]:
    """Cron ticks in [start, end]."""
    it = croniter(dag.schedule or "@daily", start - timedelta(microseconds=1))
    times = []
    while (t := it.get_next(datetime)) <= end:
        times.append(t)
        if len(times) > MAX_BACKFILL_RUNS:
            raise ValueError(f"backfill would create more than {MAX_BACKFILL_RUNS} runs")
    return times


def backfill(conn: Connection, dag: DAG, start: datetime, end: datetime) -> list[tuple]:
    """Create runs for every schedule tick in [start, end]. Idempotent: dates that already
    have a run are skipped, so overlapping or repeated backfills never duplicate work."""
    return [create_run(conn, dag, t) for t in schedule_times(dag, start, end)]


def on_task_succeeded(conn: Connection, job: dict) -> None:
    """Call inside the transaction that completed `job`: enqueue every task whose
    dependencies have all succeeded. Not just `job`'s children: a sibling that finished while
    the run was failed (before a replay) left its own children waiting. Tasks that already
    exist are no-ops thanks to their idempotency key."""
    # Lock the run row. Two parents of the same fan-in task finishing at once would each
    # otherwise miss the other's uncommitted success and neither would enqueue the child.
    # With the lock, the second waits; under READ COMMITTED its next statement then sees
    # the first one's commit.
    run = conn.execute("SELECT * FROM dag_runs WHERE id = %s FOR UPDATE",
                       (job["dag_run_id"],)).fetchone()
    dag = REGISTRY.get(run["dag"])
    if dag and run["status"] == "running":
        status = {r["task_name"]: r["status"] for r in conn.execute(
            "SELECT task_name, status FROM jobs WHERE dag_run_id = %s", (run["id"],))}
        done = {name for name, st in status.items() if st == "succeeded"}
        for task in dag.tasks.values():
            # Skip tasks that already exist: inserting one anyway would make ON CONFLICT
            # wait on a sibling's in-flight update while we hold the run lock (deadlock).
            if task.name not in status and task.deps and set(task.deps) <= done:
                _enqueue_task(conn, dag, run, task)
    settle_run(conn, job["dag_run_id"])


_SETTLE = """
UPDATE dag_runs r
SET status = CASE WHEN t.bad > 0 THEN 'failed' ELSE 'succeeded' END, finished_at = now()
FROM (SELECT count(*) FILTER (WHERE status IN ('failed', 'dead')) AS bad,
             count(*) FILTER (WHERE status = 'succeeded') AS ok
      FROM jobs WHERE dag_run_id = %(id)s) t
WHERE r.id = %(id)s AND r.status = 'running' AND (t.bad > 0 OR t.ok = r.total_tasks)
"""


def settle_run(conn: Connection, dag_run_id) -> None:
    """Mark the run failed if any task failed for good, succeeded if all tasks succeeded."""
    conn.execute(_SETTLE, dict(id=dag_run_id))


def run_task(job: dict, pool: ConnectionPool):
    """The worker handler for kind "dag_task"."""
    p = job["payload"]
    dag = REGISTRY.get(p["dag"])
    if dag is None or p["task"] not in dag.tasks:
        raise q.Permanent(f"unknown task {p['dag']}.{p['task']} (is its module imported?)")
    ctx = TaskContext(dag.name, p["task"], datetime.fromisoformat(p["logical_date"]),
                      job["dag_run_id"], job, pool)
    return dag.tasks[p["task"]].fn(ctx)
