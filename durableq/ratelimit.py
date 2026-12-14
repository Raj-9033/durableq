"""Token buckets in Postgres, one row per key: provider budgets and per-IP API limits.

A bucket holds up to `capacity` tokens and refills at `refill_per_sec`. Refill is lazy:
no background process, we add `elapsed * rate` whenever someone takes. `SELECT ... FOR
UPDATE` serializes takers on the same key, so the budget can't be overspent by races.
"""

from psycopg import Connection

# provider -> (capacity tokens, refill tokens/sec). Think "tokens per minute" limits of an
# LLM API. fake-llm: bursts up to 6k tokens, sustained 1.5k tokens/sec.
PROVIDERS: dict[str, tuple[float, float]] = {
    "fake-llm": (6000.0, 1500.0),
}


def take(conn: Connection, key: str, cost: float, capacity: float, refill_per_sec: float,
         *, reserve: bool = False) -> float:
    """Try to take `cost` tokens. Returns 0 if taken, otherwise the seconds until enough
    tokens will have refilled.

    reserve=False (API limits): a short take spends nothing.
    reserve=True (job budgets): a short take spends anyway, pushing the balance negative,
    and the returned wait is when this caller's tokens will exist. Each waiter then lines up
    behind the previous ones instead of all of them waking at the same moment and retrying
    (a stampede: one succeeds, the rest defer again, over and over)."""
    if cost > capacity:
        raise ValueError(f"cost {cost} exceeds bucket capacity {capacity} for {key}")
    with conn.transaction():
        # New buckets start full; config changes apply on the next take.
        conn.execute(
            "INSERT INTO rate_buckets (key, capacity, refill_per_sec, tokens, updated_at)"
            " VALUES (%(k)s, %(c)s, %(r)s, %(c)s, clock_timestamp())"
            " ON CONFLICT (key) DO UPDATE"
            " SET capacity = excluded.capacity, refill_per_sec = excluded.refill_per_sec",
            dict(k=key, c=capacity, r=refill_per_sec),
        )
        # clock_timestamp(), not now(): now() is frozen at transaction start, which would
        # be wrong after waiting for the row lock.
        b = conn.execute(
            "SELECT tokens, extract(epoch FROM clock_timestamp() - updated_at) AS elapsed"
            " FROM rate_buckets WHERE key = %s FOR UPDATE",
            (key,),
        ).fetchone()
        tokens = min(capacity, b["tokens"] + float(b["elapsed"]) * refill_per_sec)
        wait = 0.0 if tokens >= cost else (cost - tokens) / refill_per_sec
        if wait == 0 or reserve:
            tokens -= cost
        conn.execute(
            "UPDATE rate_buckets SET tokens = %s, updated_at = clock_timestamp() WHERE key = %s",
            (tokens, key),
        )
        return wait
