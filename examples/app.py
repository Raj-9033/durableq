"""Everything the worker and scheduler need:
    python -m durableq.worker --handlers examples.app
    python -m durableq.scheduler --app examples.app run
Importing the DAG modules registers their DAGs."""

from durableq import queue as q
from durableq.dag import run_task
from examples import demo_dag, nyc_taxi_etl  # noqa: F401 (registers DAGs)
from examples.fake_llm_jobs import fake_llm


def noop(job, pool):
    return None


def effect(job, pool):
    """Writes one side effect keyed by the job's idempotency key (exactly-once effect)."""
    with pool.connection() as conn:
        q.record_effect(conn, job["idempotency_key"] or str(job["id"]), job["id"], job["payload"])
    return {"ok": True}


HANDLERS = {"noop": noop, "effect": effect, "fake_llm": fake_llm, "dag_task": run_task}
