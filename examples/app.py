"""Handlers the worker runs: `python -m durableq.worker --handlers examples.app`."""

from durableq import queue as q
from examples.fake_llm_jobs import fake_llm


def noop(job, pool):
    return None


def effect(job, pool):
    """Writes one side effect keyed by the job's idempotency key (exactly-once effect)."""
    with pool.connection() as conn:
        q.record_effect(conn, job["idempotency_key"] or str(job["id"]), job["id"], job["payload"])
    return {"ok": True}


HANDLERS = {"noop": noop, "effect": effect, "fake_llm": fake_llm}
