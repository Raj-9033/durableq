"""Chaos-test handler: takes a while (so workers die mid-job), then writes one side effect
keyed by the job's idempotency key."""

import random
import time

from durableq import queue as q


def chaos_effect(job, pool):
    time.sleep(random.uniform(0.02, 0.2))  # "work" - a SIGKILL usually lands in here
    with pool.connection() as conn:
        q.record_effect(conn, job["idempotency_key"], job["id"], {"n": job["payload"]["n"]})
    time.sleep(random.uniform(0, 0.05))  # a kill here = effect written but job not completed
    return {"ok": True}


HANDLERS = {"chaos_effect": chaos_effect}
