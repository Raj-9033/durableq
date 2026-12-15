# DurableQ

**Durable, idempotent background execution on plain PostgreSQL:** leases, heartbeats, retries with backoff, dead-letter queue, per-provider rate budgets and DAG workflows with idempotent backfills, proven with load and chaos tests.

**Live demo:** [durableq.vercel.app](https://durableq.vercel.app) (dashboard) · [API docs](https://durableq-api.onrender.com/docs) · [Design notes](docs/DESIGN.md)

> The demo runs on free tiers (Render + Neon + Vercel). If nobody has used it for a while, the first load takes about a minute while the server wakes up.

![DurableQ dashboard: Run demo enqueues 20 simulated LLM jobs and two DAG runs; the workers drain them, and a DAG run shows its fan-out/fan-in graph](docs/demo.gif)

**Used by [GSTPilot](https://github.com/Raj-9033/gstpilot)** ([live](https://gstpilot-phi.vercel.app)), an AI agent for GST invoice reconciliation: each invoice is a DurableQ job enqueued in the same transaction as the invoice row, Claude API calls are paced by a DurableQ rate budget, the eval runs as DurableQ DAGs, and the worker runs embedded on a free 512 MB instance. DurableQ v1.1.0 (`durableq.migrate`, a library-only wheel, `durableq.embedded`) was made for it.

## Results

Every number here is produced by a script in this repo; see the linked files for the exact command, machine and commit.

| Test | Result |
|---|---|
| Drain throughput, 4 workers ([k6 + drain](bench/RESULTS.md)) | **2,199 jobs/sec**, claim-statement p95 **9.8 ms** |
| Drain throughput, 1 / 8 workers | 1,336 / 2,095 jobs/sec, claim-statement p95 3.6 / 23.0 ms |
| Enqueue over HTTP (k6, 50 clients) | ~1,200 req/s, p95 ~60 ms |
| [Chaos](chaos/RESULTS.md): 5,000 jobs, workers `SIGKILL`ed 28 times | **0 lost**; 80 jobs recovered from dead workers; **14 duplicate side effects prevented** by idempotency keys |

No-op jobs on an Apple M4 Pro laptop with Postgres 16 in Docker, so this measures the engine's own overhead. Each row is the median of 3 runs. Throughput stops growing after 4 workers: the single Postgres is the bottleneck (DESIGN §9). Repeats in one session vary by up to ~15%, and the laptop varied by about 20% between sessions.

## Architecture

```mermaid
flowchart LR
    UI["Dashboard<br/>React + TS (Vercel)"] -->|HTTPS, polling 2 s| API
    Client["Your app / curl"] -->|POST /jobs| API
    subgraph VM["One VM (docker compose)"]
        Caddy["Caddy<br/>auto HTTPS"] --> API["FastAPI"]
        API -->|enqueue + NOTIFY| PG[("PostgreSQL 16<br/>jobs · job_events · side_effects<br/>rate_buckets · dag_runs")]
        W1["Worker 1<br/>claim · heartbeat · reap"] <-->|SKIP LOCKED claims<br/>fenced writes · LISTEN| PG
        W2["Worker 2"] <--> PG
        S["Scheduler<br/>cron ticks"] -->|create dag_run| PG
    end
    W1 & W2 & API -.->|/metrics| Prom["Prometheus / Grafana"]
```

Postgres is the only infrastructure. The queue, leases, rate limits, DAG state, events and wake-ups (`LISTEN/NOTIFY`) all live in it.

## Quick start

```bash
git clone https://github.com/Raj-9033/durableq.git && cd durableq
docker compose up --build          # Postgres, migrations, API :8000, 2 workers, scheduler
curl -X POST localhost:8000/demo/run
curl localhost:8000/stats
```

Dashboard (needs Node 20+):

```bash
cd dashboard && npm install && npm run dev     # http://localhost:5173
```

Prometheus + Grafana with a provisioned dashboard: `docker compose --profile monitoring up --build`, then open http://localhost:3000.

Development (needs [uv](https://docs.astral.sh/uv/)):

```bash
docker compose up -d db
uv sync
uv run pytest                      # 57 tests against a real Postgres (separate _test database)
uv run ruff check .
```

## Features

- **Queue:** priorities, delayed jobs (`run_at`), idempotent enqueue (`queue` + `idempotency_key`), batch claims with `FOR UPDATE SKIP LOCKED`.
- **Reliability:** leases with batched heartbeats, a reaper in every worker, a fencing token `(lease_owner, attempts)` on every write, exponential backoff with full jitter, `failed` (permanent) vs `dead` (out of attempts), DLQ with replay.
- **Exactly-once effects:** `record_effect()` keyed by the job's idempotency key.
- **Rate budgets:** a token bucket per provider in Postgres. Jobs that would exceed the budget are deferred without using up an attempt. A simulated LLM provider (latency, 429s, 500s, token costs) exercises it at $0.
- **DAGs:** Python decorators, fan-out/fan-in, dependents enqueued in the completing transaction, cron scheduler, idempotent backfill (CLI and API).
- **ETL demo:** NYC taxi trips → DuckDB → date-partitioned Parquet → daily and zone aggregates, with data-quality gates that fail the run.
- **Observability:** Prometheus counters and histograms, a queue-depth gauge computed from the DB, a Grafana dashboard, and a per-job event timeline.
- **API:** jobs, events, DLQ + replay, DAG runs with task states, backfill, stats, `/metrics`, `/healthz`. Public demo safety: per-IP rate limit, admin token, CORS.
- **Dashboard:** overview with throughput chart, jobs table and timeline, DAG task graph, DLQ replay.

## Usage

Install it as a library into another app (the wheel contains only the `durableq` package):

```bash
uv add "durableq @ git+https://github.com/Raj-9033/durableq@v1.1.0"
python -m durableq.migrate   # creates/upgrades DurableQ's tables in $DATABASE_URL (idempotent)
```

Or from code at startup: `durableq.migrate.migrate(conn)`. To run a worker and the scheduler inside your web process (single small instance), call `stop = durableq.embedded.start(HANDLERS, concurrency=2)` and `stop()` on shutdown.

```python
from durableq import queue as q
from durableq.dag import DAG
from durableq.queue import Permanent, Retry

# Enqueue (idempotent per key)
job, created = q.enqueue(conn, "send_invoice", {"order": 42}, idempotency_key="invoice-42")

# A handler: return a result, or raise Retry / Permanent / anything else (retried with backoff)
def send_invoice(job, pool):
    with pool.connection() as conn:
        q.record_effect(conn, job["idempotency_key"], job["id"], {"sent": True})

# A DAG
etl = DAG("nightly", schedule="0 2 * * *")

@etl.task()
def extract(ctx): ...

@etl.task(deps=["extract"])
def load(ctx): ...
```

Run workers with `python -m durableq.worker --handlers your_module` (a module with a `HANDLERS` dict), and the scheduler with `python -m durableq.scheduler --app your_module run`. Backfill with `python -m durableq.scheduler backfill nightly 2024-01-01 2024-01-31`.

## Design decisions

Full reasoning in [docs/DESIGN.md](docs/DESIGN.md):

- **SKIP LOCKED claims:** parallel workers with no coordinator, in one statement.
- **Leases, not locks:** survive long jobs; expiry detects crashes.
- **Fencing token** `(lease_owner, attempts)`: rejects zombie writes, even from another thread of the same process.
- **At-least-once + idempotency keys:** exactly-once *effects*, honestly scoped.
- **Full-jitter backoff:** no synchronized retry storms.
- **Rate budgets as rows** with `SELECT … FOR UPDATE`: no Redis.
- **Same-transaction DAG transitions**, plus a row lock that closes the fan-in race.

## Known limitations

- A single Postgres primary caps throughput (see Results). Scaling out means batching completions, splitting queues across databases, or Temporal/Kafka for different workloads.
- No retention: finished jobs and events stay until you delete them.
- Strict priority with no fairness inside a queue.
- The admin token is a single shared secret. Fine for a demo; real deployments need proper auth.
- Exactly-once effects only for stores that enforce the idempotency key (see DESIGN §4).

## Benchmarks and chaos test

```bash
docker compose up -d db                 # stop other workers so they don't compete for CPU
uv run python -m bench.run              # k6 (via Docker) + 1/4/8 workers -> bench/RESULTS.md
uv run python -m chaos.run              # random SIGKILLs -> chaos/RESULTS.md (exits 1 on failure)
```

## Repository layout

```
durableq/    engine: db, queue, worker, reaper, ratelimit, dag, scheduler, metrics
api/         FastAPI app
examples/    fake LLM provider, NYC taxi ETL DAG, demo DAG, handler registry
dashboard/   React + TypeScript + Vite
durableq/sql/  schema migrations (raw SQL, applied by durableq.migrate)
bench/ chaos/ tests/ deploy/ docs/
```

## Data credit

The ETL demo uses the [NYC Taxi & Limousine Commission trip record data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) (yellow taxi, January 2024), published by the City of New York. No other external data is used; the LLM provider is simulated.

## How I built this

I designed DurableQ and made the decisions in [docs/DESIGN.md](docs/DESIGN.md); I used **Claude Code as an AI pair programmer** for implementation. Every claim is backed by something you can re-run: the test suite on real Postgres, the k6 benchmark and the `SIGKILL` chaos test with their scripts in `bench/` and `chaos/`, and a review pass before release.

## License

[MIT](LICENSE)
