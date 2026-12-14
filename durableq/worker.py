"""Worker process: claims jobs, runs handlers in a thread pool, heartbeats leases, reaps.

    python -m durableq.worker --handlers examples.app --concurrency 4

A job whose payload has "provider" and "cost" first takes `cost` tokens from that provider's
budget (ratelimit.py). If the budget is short, the job is deferred until the tokens will be
there, and the attempt is refunded: waiting for budget isn't a failure.

A handler is `fn(job: dict, pool) -> dict | None`. What it raises decides what happens:
    Retry("msg", after=s)  -> retry after s seconds (default: backoff with jitter)
    Permanent("msg")       -> failed, no retries
    any other exception    -> retry with backoff, dead once max_attempts is used up
"""

import argparse
import importlib
import logging
import math
import os
import signal
import socket
import threading
import time
import uuid
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor

import psycopg
from prometheus_client import start_http_server
from psycopg_pool import ConnectionPool

from durableq import dag, metrics, ratelimit
from durableq import queue as q
from durableq.db import database_url, make_pool
from durableq.queue import Permanent, Retry  # noqa: F401 (handlers import them from here)
from durableq.reaper import reap

log = logging.getLogger("durableq.worker")

Handler = Callable[[dict, ConnectionPool], dict | None]
RESERVED_KEY = "_budget_reserved_for_attempt"


class Worker:
    def __init__(
        self,
        handlers: dict[str, Handler],
        *,
        pool: ConnectionPool | None = None,
        queue: str = "default",
        concurrency: int = 4,
        lease_seconds: float = 30.0,
        poll_seconds: float = 1.0,
        reap_every: float = 5.0,
        worker_id: str | None = None,
    ):
        self.handlers = handlers
        self.queue = queue
        self.concurrency = concurrency
        self.lease_seconds = lease_seconds
        self.poll_seconds = poll_seconds
        self.reap_every = reap_every
        self.id = worker_id or f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"
        # +2: one connection for the claim loop, one for the heartbeat thread.
        self.pool = pool or make_pool(max_size=concurrency + 2)
        self.stopping = threading.Event()
        self._inflight: dict = {}
        self._lock = threading.Lock()
        self._slot_freed = threading.Event()

    # ---- main loop -------------------------------------------------------------------

    def run(self) -> None:
        log.info("worker %s started (queue=%s, concurrency=%d)", self.id, self.queue,
                 self.concurrency)
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()
        # LISTEN needs its own autocommit connection that stays open.
        with (
            ThreadPoolExecutor(self.concurrency) as executor,
            psycopg.connect(database_url(), autocommit=True) as listener,
        ):
            listener.execute(f"LISTEN {q.NOTIFY_CHANNEL}")
            next_reap = 0.0
            while not self.stopping.is_set():
                try:
                    if time.monotonic() >= next_reap:
                        self._reap()
                        next_reap = time.monotonic() + self.reap_every
                    free = self.concurrency - len(self._inflight)
                    jobs = self._claim(free) if free else []
                    for job in jobs:
                        executor.submit(self._run, job)
                    if free and len(jobs) == free:
                        continue  # got a full batch, there may be more waiting
                    if len(jobs) < free:
                        # Queue looks empty: sleep until an enqueue NOTIFY, or poll as a
                        # fallback (a NOTIFY can be missed, e.g. while reconnecting, and
                        # future run_at jobs become ready without any NOTIFY).
                        for _ in listener.notifies(timeout=self.poll_seconds, stop_after=1):
                            pass
                    else:
                        self._slot_freed.wait(self.poll_seconds)  # all slots busy
                        self._slot_freed.clear()
                except psycopg.Error:
                    # Database restart or network blip: keep in-flight jobs running, back
                    # off, and reconnect the listener. Polling covers missed NOTIFYs.
                    log.exception("worker loop: database error, retrying")
                    self.stopping.wait(self.poll_seconds)
                    listener = self._reconnect_listener(listener)
        # Leaving the executor block waits for in-flight jobs: a graceful shutdown.
        log.info("worker %s stopped", self.id)

    def _reconnect_listener(self, old: psycopg.Connection) -> psycopg.Connection:
        try:
            old.close()
            new = psycopg.connect(database_url(), autocommit=True)
            new.execute(f"LISTEN {q.NOTIFY_CHANNEL}")
            return new
        except psycopg.Error:
            log.warning("listener reconnect failed; will retry")
            return old

    def stop(self) -> None:
        """Stop claiming, let in-flight jobs finish, and exit run(). The NOTIFY wakes the
        loop if it is asleep in LISTEN (it also wakes other workers, which is harmless)."""
        self.stopping.set()
        with self.pool.connection() as conn:
            conn.execute("SELECT pg_notify(%s, '')", (q.NOTIFY_CHANNEL,))

    def _claim(self, n: int) -> list[dict]:
        with self.pool.connection() as conn:
            started = time.perf_counter()
            jobs = q.claim(conn, self.id, queue=self.queue, n=n, lease_seconds=self.lease_seconds)
            metrics.CLAIM_LATENCY.labels(self.queue).observe(time.perf_counter() - started)
        with self._lock:
            for job in jobs:
                self._inflight[job["id"]] = job
        return jobs

    def _run(self, job: dict) -> None:
        try:
            self.process(job)
        except Exception:
            # E.g. the database went away. The lease will expire and the reaper retries it.
            log.exception("job %s: could not record outcome", job["id"])
        finally:
            with self._lock:
                # Only remove our own entry: this process may already have re-claimed the
                # same job id (a fast retry), and that claim must keep heartbeating.
                if self._inflight.get(job["id"]) is job:
                    del self._inflight[job["id"]]
            self._slot_freed.set()

    # ---- one job ---------------------------------------------------------------------

    def process(self, job: dict) -> None:
        """Run one claimed job and record the outcome (fenced)."""
        try:
            handler = self.handlers.get(job["kind"])
            if handler is None:
                raise Permanent(f"no handler for kind {job['kind']!r}")
            if not self._within_budget(job):
                return
            started = time.perf_counter()
            try:
                result = handler(job, self.pool)
            finally:
                metrics.JOB_DURATION.labels(job["queue"], job["kind"]).observe(
                    time.perf_counter() - started)
        except Exception as e:
            self._record_failure(job, e)
            return
        try:
            with self.pool.connection() as conn, conn.transaction():
                q.complete(conn, job, self.id, result)
                if job["dag_run_id"]:
                    dag.on_task_succeeded(conn, job)  # same transaction as the completion
            metrics.record_outcome(job, "succeeded")
        except q.LeaseLost:
            log.warning("job %s: lease lost before completion, result discarded", job["id"])
        except Exception as e:
            # E.g. a result that isn't JSON-serializable, or a DAG hook error. Record it as
            # a failure now instead of leaving the job "running" until its lease expires
            # (which would re-run the handler and lose the real error).
            log.exception("job %s: could not record success", job["id"])
            self._record_failure(job, e)

    def _within_budget(self, job: dict) -> bool:
        """Take the job's cost from its provider's budget. If it's short, reserve the tokens,
        defer the job until they exist (attempt refunded) and return False. When the deferred
        job comes back for the same attempt, its reservation is already paid."""
        p = job["payload"]
        provider = p.get("provider")
        if provider is None:
            return True
        if provider not in ratelimit.PROVIDERS:
            raise Permanent(f"unknown provider {provider!r}")
        try:
            cost = float(p.get("cost", 1))
        except (TypeError, ValueError):
            raise Permanent(f"invalid cost {p.get('cost')!r}") from None
        if not (0 <= cost < math.inf):  # a negative cost would refill the bucket
            raise Permanent(f"invalid cost {cost}")
        if p.get(RESERVED_KEY) == job["attempts"]:
            return True  # tokens were reserved when this attempt was deferred
        try:
            with self.pool.connection() as conn:
                wait = ratelimit.take(conn, f"provider:{provider}", cost,
                                      *ratelimit.PROVIDERS[provider], reserve=True)
                if wait == 0:
                    return True
                # Defer refunds the attempt, so the next claim gets this same attempt number.
                q.defer(conn, job, self.id, wait, f"rate budget: {provider}",
                        mark={RESERVED_KEY: job["attempts"]})
            metrics.RATE_LIMITED.labels(provider).inc()
        except ValueError as e:  # cost larger than the whole bucket: can never run
            raise Permanent(str(e)) from e
        except q.LeaseLost:
            log.warning("job %s: lease lost before deferring", job["id"])
        return False

    def _record_failure(self, job: dict, e: Exception) -> None:
        try:
            with self.pool.connection() as conn, conn.transaction():
                row = q.fail(conn, job, self.id, f"{type(e).__name__}: {e}",
                             retryable=not isinstance(e, Permanent),
                             retry_in=getattr(e, "after", None))
                if row["dag_run_id"] and row["status"] in ("failed", "dead"):
                    dag.settle_run(conn, row["dag_run_id"])
            metrics.record_outcome(job, row["status"])
        except q.LeaseLost:
            log.warning("job %s: lease lost before recording failure", job["id"])

    # ---- background duties -----------------------------------------------------------

    def _heartbeat_loop(self) -> None:
        while True:
            time.sleep(self.lease_seconds / 3)  # renew well before expiry
            with self._lock:
                jobs = list(self._inflight.values())
            if not jobs:
                continue
            try:
                with self.pool.connection() as conn:
                    owned = q.heartbeat(conn, self.id, jobs, self.lease_seconds)
                for job in jobs:
                    if job["id"] not in owned and job["id"] in self._inflight:
                        log.warning("job %s: lease lost (handler result will be rejected)",
                                    job["id"])
            except Exception:
                log.exception("heartbeat failed")

    def _reap(self) -> None:
        try:
            with self.pool.connection() as conn:
                reaped = reap(conn)
            for job in reaped:
                metrics.LEASES_EXPIRED.labels(job["queue"]).inc()
                if job["status"] == "dead":
                    metrics.record_outcome(job, "dead")
            if reaped:
                log.info("reaped %d expired leases", len(reaped))
        except Exception:
            log.exception("reap failed")


def main() -> None:
    p = argparse.ArgumentParser(description="Run a DurableQ worker.")
    p.add_argument("--handlers", default="examples.app", help="module with a HANDLERS dict")
    p.add_argument("--queue", default="default")
    p.add_argument("--concurrency", type=int, default=4)
    p.add_argument("--lease", type=float, default=30.0, help="lease seconds")
    p.add_argument("--reap-every", type=float, default=5.0)
    p.add_argument("--metrics-port", type=int, default=int(os.environ.get("METRICS_PORT", 0)),
                   help="serve Prometheus metrics on this port (0 = off)")
    args = p.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    handlers = importlib.import_module(args.handlers).HANDLERS
    if args.metrics_port:
        start_http_server(args.metrics_port)
    worker = Worker(handlers, queue=args.queue, concurrency=args.concurrency,
                    lease_seconds=args.lease, reap_every=args.reap_every)
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: worker.stopping.set())
    worker.run()


if __name__ == "__main__":
    main()
