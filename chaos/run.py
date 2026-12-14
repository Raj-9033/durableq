"""Chaos test: SIGKILL workers mid-job and prove nothing is lost or done twice.

    docker compose up -d db
    uv run python -m chaos.run           # writes chaos/RESULTS.md

M jobs each write one side effect keyed by their idempotency key. N workers run them while
this script SIGKILLs a random worker every 1-3 s (--kill-every) and starts a replacement, until every
job is finished. Killed workers' leases expire (2 s) and the survivors' reapers requeue
their jobs. Then it checks:
  - every job is accounted for (succeeded or dead), none lost in queued/running;
  - exactly M side effects, at most one per job: 0 duplicates;
  - and it counts how often at-least-once delivery *tried* to repeat an effect (the effect
    was written, the worker died before completing, the job ran again).
Exits non-zero if any check fails. Uses its own database (durableq_chaos).
"""

import argparse
import random
import signal
import sys
import time
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

from bench.run import ROOT, machine, reset, setup_db, spawn_worker
from durableq import queue as q

LEASE = "2"


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--jobs", type=int, default=5000)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--concurrency", type=int, default=8)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--kill-every", default="1.0,3.0", help="min,max seconds between kills")
    p.add_argument("--deadline", type=float, default=600,
                   help="seconds before giving up; jobs still unfinished then count as lost")
    args = p.parse_args()
    rng = random.Random(args.seed)
    kill_lo, kill_hi = (float(x) for x in args.kill_every.split(","))

    url = setup_db("durableq_chaos")
    reset(url)
    with psycopg.connect(url, row_factory=dict_row) as conn, conn.transaction():
        for n in range(args.jobs):
            q.enqueue(conn, "chaos_effect", {"n": n}, idempotency_key=f"chaos-{n}",
                      max_attempts=25)

    log = open(ROOT / "chaos" / ".worker.log", "w")  # noqa: SIM115

    def start(i: int):
        return spawn_worker(url, "chaos.handlers", 9400 + i, "--concurrency",
                            str(args.concurrency), "--lease", LEASE, "--reap-every", "0.5",
                            log=log)

    workers = [start(i) for i in range(args.workers)]
    kills, started = 0, time.monotonic()
    deadline = started + args.deadline
    try:
        while _remaining(url) and time.monotonic() < deadline:
            time.sleep(rng.uniform(kill_lo, kill_hi))
            i = rng.randrange(args.workers)
            workers[i].send_signal(signal.SIGKILL)  # no cleanup, no goodbye: a real crash
            workers[i].wait()
            kills += 1
            workers[i] = start(i)
            if kills % 20 == 0:
                print(f"{kills} kills, {_remaining(url)} jobs left", flush=True)
    finally:
        for w in workers:
            w.terminate()
        for w in workers:
            w.wait(timeout=30)
        log.close()
    elapsed = time.monotonic() - started

    with psycopg.connect(url, row_factory=dict_row) as c:
        r = c.execute("""
            SELECT
              (SELECT count(*) FROM jobs) AS jobs,
              (SELECT count(*) FROM jobs WHERE status = 'succeeded') AS succeeded,
              (SELECT count(*) FROM jobs WHERE status = 'dead') AS dead,
              (SELECT count(*) FROM jobs WHERE status NOT IN ('succeeded', 'dead')) AS lost,
              (SELECT count(*) FROM side_effects) AS effects,
              (SELECT count(*) FROM (SELECT job_id FROM side_effects GROUP BY job_id
                                     HAVING count(*) > 1) d) AS jobs_with_duplicate_effects,
              (SELECT count(*) FROM jobs j WHERE NOT EXISTS
                  (SELECT 1 FROM side_effects s WHERE s.idempotency_key = j.idempotency_key))
                  AS jobs_without_effect,
              (SELECT count(*) FROM job_events WHERE type = 'lease_expired') AS leases_expired,
              (SELECT count(*) FROM jobs WHERE attempts > 1) AS redelivered_jobs,
              (SELECT sum(attempts) FROM jobs) AS total_attempts,
              -- Effect already written in an earlier attempt, and the job ran again anyway:
              -- each is a duplicate effect the idempotency key prevented.
              (SELECT count(*) FROM jobs j JOIN side_effects s USING (idempotency_key)
               WHERE s.created_at < (SELECT max(at) FROM job_events e
                                     WHERE e.job_id = j.id AND e.type = 'claimed'))
                  AS duplicate_effects_prevented
        """).fetchone()

    checks = {
        f"every job finished within {args.deadline:.0f} s (none lost or stuck)": r["lost"] == 0
            and r["succeeded"] + r["dead"] == args.jobs,
        "every job has exactly one side effect": r["jobs_without_effect"] == 0
            and r["effects"] == args.jobs and r["jobs_with_duplicate_effects"] == 0,
        "crashes really happened mid-job (leases expired)": r["leases_expired"] > 0,
        "at-least-once delivery really re-ran a finished effect (idempotency was exercised)":
            r["duplicate_effects_prevented"] > 0,
    }
    write_results(args, r, kills, elapsed, checks)
    sys.exit(0 if all(checks.values()) else 1)


def _remaining(url: str) -> int:
    with psycopg.connect(url) as c:
        return c.execute("SELECT count(*) FROM jobs WHERE status IN ('queued', 'running')"
                         ).fetchone()[0]


def write_results(args, r, kills, elapsed, checks) -> None:
    rows = [
        ("Jobs enqueued", args.jobs),
        ("Workers (threads each)", f"{args.workers} ({args.concurrency})"),
        ("Workers SIGKILLed mid-run", kills),
        ("Run time", f"{elapsed:.1f} s"),
        ("Leases expired (jobs recovered by the reaper)", r["leases_expired"]),
        ("Jobs delivered more than once", r["redelivered_jobs"]),
        ("Total attempts", r["total_attempts"]),
        ("**Duplicate effects prevented by idempotency keys**", r["duplicate_effects_prevented"]),
        ("Succeeded", r["succeeded"]),
        ("Dead-lettered", r["dead"]),
        ("**Lost** (stuck in queued/running)", r["lost"]),
        ("**Side effects written**", r["effects"]),
        ("**Duplicate side effects**", r["jobs_with_duplicate_effects"]),
    ]
    table = "\n".join(f"| {k} | {v:,} |" if isinstance(v, int) else f"| {k} | {v} |"
                      for k, v in rows)
    check_lines = "\n".join(f"- [{'x' if ok else ' '}] {name}" for name, ok in checks.items())
    verdict = "PASSED" if all(checks.values()) else "FAILED"
    cmd = (f"uv run python -m chaos.run --jobs {args.jobs} --workers {args.workers} "
           f"--concurrency {args.concurrency} --seed {args.seed} --kill-every {args.kill_every}")
    path = Path(ROOT / "chaos" / "RESULTS.md")
    path.write_text(f"""# Chaos test results: {verdict}

Generated by `chaos/run.py`; do not edit by hand. Re-run with:

```bash
docker compose up -d db
{cmd}
```

Each job sleeps 20-200 ms, writes one side effect keyed by its idempotency key, sleeps up to
50 ms more, then completes. Every {args.kill_every.replace(',', '-')} s a random worker gets `SIGKILL` (no cleanup) and
a fresh one starts. Lease: {LEASE} s, heartbeat every lease/3, reaper every 0.5 s,
`max_attempts` = 25.

| | |
|---|---|
{table}

{check_lines}

How to read this:

- **The liveness check can fail**: jobs still queued or running at the deadline are
  reported as lost and the script exits 1.
- **"Exactly one side effect" is enforced by the schema** (the idempotency key is unique),
  so on its own it proves nothing about the queue. What the test shows is that the
  situation it guards against really happened: "duplicate effects prevented" counts jobs
  whose effect was already written by an attempt that was then killed before completing.
  The job ran again (at-least-once delivery) and the second write was a no-op.
- `SIGKILL` doesn't create zombie workers (a killed process can't write again). Fencing
  against zombies is covered by the unit tests in `tests/test_leases.py`.

## Environment

{machine()}
""")
    print(path.read_text())


if __name__ == "__main__":
    main()
