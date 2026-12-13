"""Prometheus metrics. Each process (API, every worker) exposes its own /metrics; Prometheus
sums across processes. Counters are incremented after the transaction commits, so a
rolled-back attempt is never counted.
"""

from prometheus_client import Counter, Histogram
from prometheus_client.core import GaugeMetricFamily
from prometheus_client.registry import Collector

# Fast queue operations take ~1 ms; LLM-style jobs take seconds; the ETL up to minutes.
_LATENCY_BUCKETS = (0.00025, 0.0005, 0.00075, 0.001, 0.0015, 0.002, 0.003, 0.004, 0.005,
                    0.0075, 0.01, 0.015, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5)
_DURATION_BUCKETS = (0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300)

ENQUEUED = Counter("durableq_jobs_enqueued", "Jobs enqueued (duplicates not counted)",
                   ["queue", "kind"])
COMPLETED = Counter("durableq_jobs_completed", "Jobs reaching a final state",
                    ["queue", "kind", "status"])  # succeeded | failed | dead
RETRIES = Counter("durableq_job_retries", "Failed attempts scheduled for retry",
                  ["queue", "kind"])
DEAD_LETTERED = Counter("durableq_jobs_dead_lettered", "Jobs moved to the dead-letter queue",
                        ["queue", "kind"])
LEASES_EXPIRED = Counter("durableq_leases_expired", "Running jobs whose lease expired",
                         ["queue"])
RATE_LIMITED = Counter("durableq_rate_limited", "Jobs deferred by a provider rate budget",
                       ["provider"])
JOB_DURATION = Histogram("durableq_job_duration_seconds", "Handler run time",
                         ["queue", "kind"], buckets=_DURATION_BUCKETS)
CLAIM_LATENCY = Histogram("durableq_claim_latency_seconds", "Time of one claim statement",
                          ["queue"], buckets=_LATENCY_BUCKETS)


def record_outcome(job: dict, status: str) -> None:
    """Count a committed outcome. `status` is the job's new status."""
    q, k = job["queue"], job["kind"]
    if status == "queued":
        RETRIES.labels(q, k).inc()
        return
    COMPLETED.labels(q, k, status).inc()
    if status == "dead":
        DEAD_LETTERED.labels(q, k).inc()


class QueueDepthCollector(Collector):
    """durableq_queue_depth{queue,status}: computed from the database at scrape time, so it
    is always right no matter which process enqueued or claimed. Registered in the API."""

    def __init__(self, pool):
        self.pool = pool

    def collect(self):
        g = GaugeMetricFamily("durableq_queue_depth", "Jobs waiting or running",
                              labels=["queue", "status"])
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT queue, status, count(*) AS n FROM jobs"
                " WHERE status IN ('queued', 'running') GROUP BY queue, status"
            ).fetchall()
        for r in rows:
            g.add_metric([r["queue"], r["status"]], r["n"])
        yield g
