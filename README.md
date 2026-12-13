# DurableQ

Durable, idempotent background execution on plain PostgreSQL: leases, heartbeats, retries with
backoff, dead-letter queue, per-provider rate budgets and DAG workflows with idempotent backfills.

> Work in progress. Full README (results, architecture, demo) lands in milestone 8.

## Quick start

```bash
docker compose up --build        # Postgres + migrations + API on :8000
curl localhost:8000/healthz
```

Tests (need Postgres running, e.g. `docker compose up -d db`):

```bash
uv sync
uv run pytest
```

MIT licensed.
