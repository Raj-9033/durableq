"""Cron scheduler and backfill CLI.

    python -m durableq.scheduler run                                 # cron loop
    python -m durableq.scheduler backfill nyc_taxi_etl 2024-01-01 2024-03-01

Each tick creates the run for every unpaused DAG's most recent cron time. create_run is
idempotent, so ticking twice, restarting, or running two schedulers never duplicates a
run. Missed ticks while the scheduler was down are not caught up automatically (like
Airflow's catchup=False); use backfill for that.
"""

import argparse
import importlib
import logging
import threading
from datetime import UTC, datetime

from croniter import croniter
from psycopg import Connection

from durableq import dag as dags
from durableq.db import make_pool

log = logging.getLogger("durableq.scheduler")


def tick(conn: Connection, now: datetime | None = None) -> list[dict]:
    """Create due runs. Returns the runs created by this tick."""
    now = now or datetime.now(UTC)
    created = []
    for d in dags.REGISTRY.values():
        if not d.schedule or d.paused:
            continue
        try:  # one broken DAG must not stop the others from being scheduled
            due = croniter(d.schedule, now).get_prev(datetime)
            run, new = dags.create_run(conn, d, due)
        except Exception:
            log.exception("scheduling %s failed", d.name)
            continue
        if new:
            log.info("created run %s for %s @ %s", run["id"], d.name, due.isoformat())
            created.append(run)
    return created


def run_loop(pool, every: float = 10.0, stop: threading.Event | None = None) -> None:
    """Tick every `every` seconds until `stop` is set (forever if None)."""
    stop = stop or threading.Event()
    while not stop.is_set():
        try:
            with pool.connection() as conn:
                tick(conn)
        except Exception:
            log.exception("tick failed")
        stop.wait(every)


def _date(s: str) -> datetime:
    d = datetime.fromisoformat(s)
    return d.astimezone(UTC) if d.tzinfo else d.replace(tzinfo=UTC)


def main() -> None:
    p = argparse.ArgumentParser(description="DurableQ scheduler")
    p.add_argument("--app", default="examples.app", help="module that defines the DAGs")
    sub = p.add_subparsers(dest="cmd", required=True)
    run = sub.add_parser("run", help="run the cron loop")
    run.add_argument("--every", type=float, default=10.0, help="seconds between ticks")
    bf = sub.add_parser("backfill", help="create runs for every tick in [start, end]")
    bf.add_argument("dag")
    bf.add_argument("start", type=_date)
    bf.add_argument("end", type=_date)
    args = p.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    importlib.import_module(args.app)  # registers the DAGs
    pool = make_pool(max_size=2)

    if args.cmd == "backfill":
        with pool.connection() as conn:
            results = dags.backfill(conn, dags.REGISTRY[args.dag], args.start, args.end)
        for r, created in results:
            print(f"{r['logical_date'].isoformat()}  {'created' if created else 'exists '}"
                  f"  {r['id']}")
        return

    run_loop(pool, args.every)


if __name__ == "__main__":
    main()
