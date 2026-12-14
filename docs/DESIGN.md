# DurableQ design

DurableQ runs background jobs and DAG workflows using **one PostgreSQL database and nothing else**. This page explains the main design choices and where the design stops being the right tool.

## 1. Claiming work: `FOR UPDATE SKIP LOCKED`

A worker claims jobs with one statement:

```sql
WITH c AS (
  SELECT id FROM jobs
  WHERE queue = $1 AND status = 'queued' AND run_at <= now()
  ORDER BY priority, run_at
  FOR UPDATE SKIP LOCKED
  LIMIT $n
)
UPDATE jobs SET status = 'running', lease_owner = $worker,
       lease_expires_at = now() + $lease, attempts = attempts + 1
FROM c WHERE jobs.id = c.id
RETURNING jobs.*;
```

- `FOR UPDATE` locks the selected rows; `SKIP LOCKED` makes other workers skip them instead of waiting. N workers claim N *different* batches in parallel, with no coordinator.
- Select and update run in one statement. If they were separate, two workers could select the same row before either updated it. Removing the lock in a test turned 500 jobs into 1,830 claims.
- A partial index `(queue, priority, run_at) WHERE status = 'queued'` keeps the claim fast no matter how many finished jobs pile up.

## 2. Leases, not locks

A row lock lasts only as long as its transaction, so holding one for a 10-minute job would pin a connection and an open transaction for 10 minutes. Instead, a claim writes a **lease**: `lease_owner` plus `lease_expires_at`.

- The worker **heartbeats** every lease/3 seconds, renewing all of its jobs in one statement.
- If a worker dies, its heartbeats stop and the lease expires. The **reaper** then puts the job back in the queue (with backoff), or into the dead-letter queue if it has used all its attempts. Every worker runs the reaper with `SKIP LOCKED`, so there is no single reaper process to keep alive.
- Lease length is a trade-off. A short lease recovers crashed jobs quickly but can expire a healthy worker that is just slow. The default is 30 s; the chaos test uses 2 s.

## 3. Fencing

A worker can stall (GC pause, overloaded host, network partition) for longer than its lease. Its job is then reclaimed by someone else, and later the stalled worker wakes up and tries to report a result. Every write a worker makes (heartbeat, complete, fail, defer) is therefore conditioned on a **fencing token**:

```sql
WHERE id = $id AND lease_owner = $me AND attempts = $my_attempt AND status = 'running'
```

If that matches zero rows, the worker gets `LeaseLost` and its result is dropped. Its whole transaction rolls back, including any dependents it was about to enqueue. Including `attempts` matters: a worker *process* runs several threads, so the same `lease_owner` can reclaim the same job. `attempts` goes up on every claim, which makes it a monotonic token, like a Raft term or a ZooKeeper zxid. For the same reason, replaying a dead job never resets `attempts`; it raises `max_attempts` instead. Otherwise a zombie from before the replay could hold the same token as a fresh claim.

## 4. At-least-once delivery + idempotency = exactly-once effects

A job can run more than once: a worker can die after doing the work but before recording it. True exactly-once *execution* is impossible across a crash. What we can get is exactly-once *effects*:

- Handlers write their side effect under the job's **idempotency key**, which is unique in the database (`INSERT … ON CONFLICT DO NOTHING`). A re-run writes nothing new.
- Enqueue itself is idempotent per `(queue, idempotency_key)`, so a client retrying a timed-out request doesn't create a second job.

The chaos test kills workers at random mid-job. Of 5,000 jobs, 18 had already written their effect when their worker died; they ran again and the second write was absorbed. The final count: 5,000 effects, 0 duplicates.

**The trade-off:** this only works when the effect lands in a store that can enforce the key. For an external API (sending an email, charging a card) you need the *provider* to accept an idempotency key (Stripe does, for example), or a transactional outbox. Otherwise the window between "API call succeeded" and "job marked complete" can still produce a duplicate.

## 5. Retries: exponential backoff with full jitter

`delay = random(0, min(300 s, 1 s × 2^(attempt-1)))`, implemented as one SQL function (`dq_backoff`) shared by `fail()` and the reaper.

- **Exponential:** a struggling dependency gets more room on each retry.
- **Full jitter:** jobs that failed together (say, a provider outage) don't all retry at the same instant and knock it over again. AWS's analysis found full jitter does the least total work.
- **Capped**, so a job's tenth retry isn't scheduled hours out.
- `Permanent` errors (bad input, failed data-quality checks) skip retries entirely: they go to `failed`. Exhausted retries go to `dead`, which is the dead-letter queue. Both can be replayed.

## 6. Rate budgets in Postgres

LLM providers limit tokens per minute. Each provider gets a token-bucket row (`capacity`, `refill_per_sec`, `tokens`, `updated_at`), and a job declares its cost. Before running the handler, the worker:

1. locks the bucket row with `SELECT … FOR UPDATE`, which serializes takers so the budget can't be overspent by a race;
2. refills it lazily by `elapsed × rate` (no background process), using `clock_timestamp()` because `now()` is frozen at transaction start;
3. takes the tokens. If the budget is short, it **reserves** them anyway: the balance goes negative, and the job is **deferred** until its tokens will exist. Deferral refunds the attempt the claim used, because waiting for budget is back-pressure, not failure. When the job comes back for the same attempt, its tokens are already paid for, so it runs straight away.

Reserving is what makes this scale. Without it, every waiting job computes the same "tokens will be back in 2 s", they all wake together, one wins, and the rest defer again: a review measured 2,037 deferrals for 19 successes. With reservations, waiters line up one `cost / rate` apart, and each job is deferred at most once per attempt.

The same table also enforces the public demo's limits (per IP or IPv6 /64, plus a global cap), so there is one mechanism instead of two, and no Redis. Those API limits don't reserve: a refused request spends nothing.

## 7. DAGs

Each task run is an ordinary job, so tasks get leases, retries, fencing and the DLQ for free.

- A `dag_run` is unique per `(dag, logical_date)`. Creating a run twice is a no-op, which makes **backfills idempotent** and makes running two schedulers harmless.
- When a task succeeds, every task whose dependencies have all succeeded and that doesn't exist yet is enqueued **in the same transaction** as the completion. A crash can't leave a finished task whose dependents never start. It checks every task, not just the finished task's children: if one branch failed the run while another branch kept running, the children of that other branch must still start once the failed task is replayed.
- **The fan-in race:** two parents of the same child can finish at the same moment, each unable to see the other's uncommitted success, so neither enqueues the child. Fix: lock the `dag_runs` row after marking the task succeeded. Under READ COMMITTED, the waiting transaction's next statement sees the other's commit. The child's idempotency key (`dag:<run>:<task>`) is a second guard.
- Dependencies must be declared before the tasks that use them, so cycles can't be expressed.

## 8. Wake-ups

`pg_notify` fires on enqueue and is delivered only at commit, so a worker never wakes for a job it can't see yet. Workers wait in `LISTEN` instead of hammering the database. NOTIFY can be missed (for example during a reconnect), and jobs whose `run_at` arrives later trigger no NOTIFY at all, so workers also poll every second. Correctness never depends on NOTIFY; it only cuts latency.

## 9. Limits: when not to use this

- **One Postgres primary is the ceiling.** Every job costs about two write transactions (claim, complete) plus event rows. On a laptop that gave 1,336 jobs/s with 1 worker and 2,199 with 4, then no gain at 8 (2,095) while claim p95 rose from 3.6 ms to 23 ms as workers contended for the same rows (see [bench/RESULTS.md](../bench/RESULTS.md)). Scaling beyond that means batching completions, splitting queues across databases, or a different tool.
- **Connections:** each worker holds a pool. Past a few dozen workers you need PgBouncer (transaction pooling breaks `LISTEN`, so the listener would need its own direct connection).
- **Table growth:** finished jobs and events are kept forever. A real deployment needs a retention job (delete or partition by month).
- **No per-tenant fairness** inside a queue: priority is strict, and a flood of urgent jobs can starve others.
- **DAG changes and in-flight runs:** a run records its task count when it is created. Deploy a changed DAG only after its running runs have finished (or replay them afterwards).
- **Use Temporal** when workflows are long-lived, code-defined and stateful (durable timers, signals, sagas over weeks), and you want history replay and versioning built in.
- **Use Kafka** (or similar) for high-volume event streams: hundreds of thousands of messages per second, ordered partitions, many consumers replaying the same log.

DurableQ fits the large middle ground: a product that already runs Postgres and needs reliable background jobs, LLM calls under a rate limit, and scheduled pipelines, without operating another system.
