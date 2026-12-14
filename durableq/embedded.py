"""Run a worker and the cron scheduler on background threads inside another process
(e.g. a web app on a single free instance). The normal deployment runs them as separate
processes: `python -m durableq.worker` and `python -m durableq.scheduler`."""

import threading
from collections.abc import Callable

from durableq import scheduler
from durableq.db import make_pool
from durableq.worker import Handler, Worker


def start(handlers: dict[str, Handler], concurrency: int, queue: str = "default",
          tick_seconds: float = 10.0) -> Callable[[], None]:
    """Start the threads; return a function that stops them (call it on shutdown)."""
    worker = Worker(handlers, queue=queue, concurrency=concurrency)
    sched_pool, stop = make_pool(max_size=1), threading.Event()
    threads = [threading.Thread(target=worker.run, name="durableq-worker", daemon=True),
               threading.Thread(target=scheduler.run_loop, args=(sched_pool, tick_seconds, stop),
                                name="durableq-scheduler", daemon=True)]
    for t in threads:
        t.start()

    def shutdown() -> None:
        stop.set()
        worker.stop()  # in-flight jobs finish; anything cut off is re-run after its lease
        for t in threads:
            t.join(timeout=30)
        worker.pool.close()
        sched_pool.close()
    return shutdown
