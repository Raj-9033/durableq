"""Throughput benchmark: k6 fills the queue over HTTP, then 1, 4 and 8 workers drain it.

    docker compose up -d db              # Postgres only; stop other workers first
    uv run python -m bench.run           # writes bench/RESULTS.md

Per configuration (repeated --repeats times, median reported):
  1. k6 enqueues N no-op jobs via POST /jobs (API: uvicorn, 4 processes).
  2. W worker processes drain the queue.
  - completed jobs/sec = N / (last finished_at - first claim), from database timestamps,
    so process start-up time is excluded.
  - p95 claim latency: every worker's durableq_claim_latency_seconds histogram, merged and
    interpolated the way Prometheus histogram_quantile() does.
Uses its own database (durableq_bench), never the dev one.
"""

import argparse
import json
import os
import platform
import subprocess
import sys
import time
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

import psycopg

ROOT = Path(__file__).resolve().parent.parent
SERVER = os.environ.get("BENCH_PG", "postgresql://durableq:durableq@localhost:5433")
API_PORT, TOKEN = 8001, "bench-token"


# ---- helpers (also used by chaos/run.py) ------------------------------------------------

def setup_db(name: str) -> str:
    """Create the database if needed, migrate it, and return its URL."""
    url = f"{SERVER}/{name}"
    with psycopg.connect(f"{SERVER}/durableq", autocommit=True) as c:
        if not c.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,)).fetchone():
            c.execute(f'CREATE DATABASE "{name}"')
    subprocess.run([sys.executable, "-m", "alembic", "upgrade", "head"], cwd=ROOT, check=True,
                   env={**os.environ, "DATABASE_URL": url})
    return url


def reset(url: str) -> None:
    with psycopg.connect(url, autocommit=True) as c:
        c.execute("TRUNCATE jobs, job_events, side_effects, rate_buckets, dag_runs CASCADE")
        c.execute("VACUUM ANALYZE jobs")


def spawn_worker(url: str, handlers: str, metrics_port: int, *args: str, log=None):
    return subprocess.Popen(
        [sys.executable, "-m", "durableq.worker", "--handlers", handlers,
         "--metrics-port", str(metrics_port), *args],
        cwd=ROOT, env={**os.environ, "DATABASE_URL": url},
        stdout=log or subprocess.DEVNULL, stderr=subprocess.STDOUT)


def scrape_buckets(port: int, metric: str) -> dict[float, float]:
    """Cumulative bucket counts of one histogram, summed over its label sets."""
    text = urllib.request.urlopen(f"http://localhost:{port}/metrics", timeout=5).read().decode()
    buckets: dict[float, float] = {}
    for line in text.splitlines():
        if line.startswith(f"{metric}_bucket{{"):
            labels, value = line.rsplit(" ", 1)
            le = float(labels.split('le="')[1].split('"')[0])
            buckets[le] = buckets.get(le, 0.0) + float(value)
    return buckets


def quantile(q: float, buckets: dict[float, float]) -> float:
    """Prometheus histogram_quantile(): linear interpolation inside the target bucket."""
    bounds = sorted(buckets)
    total = buckets[float("inf")]
    rank, prev_le, prev_count = q * total, 0.0, 0.0
    for le in bounds:
        if buckets[le] >= rank:
            if le == float("inf"):
                return prev_le
            return prev_le + (le - prev_le) * (rank - prev_count) / (buckets[le] - prev_count)
        prev_le, prev_count = le, buckets[le]
    return prev_le


def merge(histograms: list[dict[float, float]]) -> dict[float, float]:
    merged: dict[float, float] = {}
    for h in histograms:
        for le, n in h.items():
            merged[le] = merged.get(le, 0.0) + n
    return merged


def count(url: str, sql: str) -> int:
    with psycopg.connect(url) as c:
        return c.execute(sql).fetchone()[0]


def wait_until(predicate, timeout: float, every: float = 0.25) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise TimeoutError("timed out")
        time.sleep(every)


def machine() -> str:
    cpu = subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True,
                         text=True).stdout.strip() or platform.processor()
    mem = int(subprocess.run(["sysctl", "-n", "hw.memsize"], capture_output=True,
                             text=True).stdout.strip() or 0) / 2**30
    docker = subprocess.run(["docker", "info", "--format", "{{.NCPU}} CPUs, {{.MemTotal}}"],
                            capture_output=True, text=True).stdout.strip()
    if docker:
        cpus, mem_bytes = docker.split(", ")
        docker = f"{cpus}, {int(mem_bytes) / 2**30:.1f} GiB"
    commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT,
                            capture_output=True, text=True).stdout.strip()
    with psycopg.connect(f"{SERVER}/durableq") as c:
        pg = c.execute("SHOW server_version").fetchone()[0].split()[0]
        max_conn = c.execute("SHOW max_connections").fetchone()[0]
    return (f"- Machine: {cpu}, {mem:.0f} GiB RAM, macOS {platform.mac_ver()[0]}\n"
            f"- Postgres {pg} in Docker Desktop ({docker}), default config except"
            f" max_connections={max_conn}\n"
            f"- Python {platform.python_version()}; workers and API run on the host\n"
            f"- Git commit: `{commit}`; run at {datetime.now(UTC):%Y-%m-%d %H:%M} UTC")


# ---- benchmark --------------------------------------------------------------------------

def run_k6(n: int, vus: int) -> dict:
    out = ROOT / "bench" / ".out"
    out.mkdir(exist_ok=True)
    subprocess.run(
        ["docker", "run", "--rm", "-v", f"{ROOT / 'bench'}:/scripts:ro", "-v", f"{out}:/out",
         "grafana/k6", "run", "--quiet",
         "-e", f"API=http://host.docker.internal:{API_PORT}", "-e", f"TOKEN={TOKEN}",
         "-e", f"N={n}", "-e", f"VUS={vus}", "/scripts/enqueue.js"],
        check=True)
    m = json.loads((out / "k6-summary.json").read_text())["metrics"]
    failed = m["checks"]["values"]["fails"]
    if failed:
        raise RuntimeError(f"{failed} enqueue requests failed")
    return {"req_per_s": m["http_reqs"]["values"]["rate"],
            "p95_ms": m["http_req_duration"]["values"]["p(95)"]}


def drain(url: str, n: int, workers: int, concurrency: int) -> dict:
    procs = [spawn_worker(url, "examples.app", 9300 + i, "--concurrency", str(concurrency))
             for i in range(workers)]
    try:
        wait_until(lambda: count(url, "SELECT count(*) FROM jobs WHERE status = 'succeeded'") == n,
                   timeout=600)
        hist = merge([scrape_buckets(9300 + i, "durableq_claim_latency_seconds")
                      for i in range(workers)])
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            p.wait(timeout=30)
    with psycopg.connect(url) as c:
        window = c.execute("""
            SELECT extract(epoch FROM (SELECT max(finished_at) FROM jobs)
                   - (SELECT min(at) FROM job_events WHERE type = 'claimed'))""").fetchone()[0]
    return {"jobs_per_s": n / float(window), "claim_p95_ms": quantile(0.95, hist) * 1000,
            "claim_p50_ms": quantile(0.50, hist) * 1000, "seconds": float(window)}


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--jobs", type=int, default=20000)
    p.add_argument("--workers", default="1,4,8")
    p.add_argument("--concurrency", type=int, default=8, help="handler threads per worker")
    p.add_argument("--vus", type=int, default=50, help="concurrent k6 clients")
    p.add_argument("--repeats", type=int, default=3)
    args = p.parse_args()

    url = setup_db("durableq_bench")
    api = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "api.main:app", "--port", str(API_PORT),
         "--workers", "4", "--log-level", "warning"],
        cwd=ROOT, env={**os.environ, "DATABASE_URL": url, "ADMIN_TOKEN": TOKEN})
    rows = []
    try:
        wait_until(lambda: _healthy(), timeout=30)
        for w in [int(x) for x in args.workers.split(",")]:
            runs = []
            for r in range(args.repeats):
                reset(url)
                fill = run_k6(args.jobs, args.vus)
                result = drain(url, args.jobs, w, args.concurrency)
                runs.append({**fill, **result})
                print(f"workers={w} run={r + 1}: {result['jobs_per_s']:.0f} jobs/s, "
                      f"claim p95 {result['claim_p95_ms']:.2f} ms, "
                      f"enqueue {fill['req_per_s']:.0f} req/s p95 {fill['p95_ms']:.1f} ms",
                      flush=True)
            # Report one whole run (the median by throughput), so every number in a row
            # comes from the same run.
            med = sorted(runs, key=lambda r: r["jobs_per_s"])[len(runs) // 2]
            rows.append((w, med, runs))
    finally:
        api.terminate()
        api.wait(timeout=30)
    write_results(args, rows)


def _healthy() -> bool:
    try:
        return urllib.request.urlopen(f"http://localhost:{API_PORT}/healthz", timeout=2).status == 200
    except OSError:
        return False


def write_results(args, rows) -> None:
    table = "\n".join(
        f"| {w} | {w * args.concurrency} | {m['jobs_per_s']:,.0f} | {m['claim_p50_ms']:.2f} "
        f"| {m['claim_p95_ms']:.2f} | {m['req_per_s']:,.0f} | {m['p95_ms']:.1f} |"
        for w, m, _ in rows)
    raw = "\n".join(
        f"| {w} | {i + 1} | {r['jobs_per_s']:,.0f} | {r['claim_p95_ms']:.2f} | {r['seconds']:.2f} |"
        for w, _, runs in rows for i, r in enumerate(runs))
    cmd = (f"uv run python -m bench.run --jobs {args.jobs} --workers {args.workers} "
           f"--concurrency {args.concurrency} --vus {args.vus} --repeats {args.repeats}")
    (ROOT / "bench" / "RESULTS.md").write_text(f"""# Benchmark results

Generated by `bench/run.py`; do not edit by hand. Re-run with:

```bash
docker compose up -d db
{cmd}
```

## Drain throughput (median run of {args.repeats}, {args.jobs:,} no-op jobs per run)

| Worker processes | Handler threads total | Drain jobs/sec | Claim-statement p50 (ms) | Claim-statement p95 (ms) | k6 enqueue req/s | k6 enqueue p95 (ms) |
|---|---|---|---|---|---|---|
{table}

- **Drain jobs/sec** = jobs / (last `finished_at` - first claim), from database timestamps:
  how fast workers empty a pre-filled queue. Not end-to-end latency, and not measured while
  enqueueing at the same time.
- **Claim-statement latency** = time of one claim statement (`FOR UPDATE SKIP LOCKED`, batch of up to
  {args.concurrency}), from the workers' Prometheus histograms, merged and interpolated like
  `histogram_quantile()`.
- **Enqueue** = k6 with {args.vus} concurrent clients calling `POST /jobs` (uvicorn, 4 processes),
  measured while no workers run.
- No-op jobs measure the engine's own overhead (claim + complete + events); real handlers add
  their own run time on top.

## Every run

| Worker processes | Run | Jobs/sec | Claim p95 (ms) | Drain seconds |
|---|---|---|---|---|
{raw}

## Environment

{machine()}
""")
    print((ROOT / "bench" / "RESULTS.md").read_text())


if __name__ == "__main__":
    main()
