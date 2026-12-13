"""A simulated LLM provider: random latency, random 429/500 errors, token costs.

No network calls and no API key: it behaves like a flaky, rate-limited LLM API so the
engine's retries, backoff and rate budgets have something realistic to deal with.
"""

import random
import time

from durableq import queue as q
from durableq.worker import Retry

PROMPTS = [
    "Summarize this support ticket about a delayed refund",
    "Classify the sentiment of this product review",
    "Extract the invoice number and total from this email",
    "Translate this delivery note to Hindi",
    "Write a one-line title for this bug report",
]


def call_fake_llm(prompt: str, cost: int, *, latency=(0.05, 0.8), p429=0.05, p500=0.03,
                  retry_after=2.0) -> dict:
    """One simulated completion call. Raises like a real client would."""
    time.sleep(random.uniform(*latency))
    roll = random.random()
    if roll < p429:
        raise Retry("429 Too Many Requests (fake-llm)", after=retry_after)
    if roll < p429 + p500:
        raise RuntimeError("500 Internal Server Error (fake-llm)")
    completion = int(cost * random.uniform(0.2, 0.4))
    return {
        "model": "fake-llm-1",
        "prompt_tokens": cost - completion,
        "completion_tokens": completion,
        "text": f"[fake completion] {prompt[:60]}",
    }


_KNOBS = ("latency", "p429", "p500", "retry_after")


def fake_llm(job, pool):
    """Handler. Payload: prompt, cost (tokens, also charged to the provider budget), and
    optional test knobs: latency [lo, hi] seconds, p429, p500, retry_after."""
    p = job["payload"]
    return call_fake_llm(p["prompt"], p["cost"], **{k: p[k] for k in _KNOBS if k in p})


def enqueue_demo(conn, n: int = 20) -> list[dict]:
    """Enqueue n simulated LLM jobs that share the fake-llm budget."""
    jobs = []
    for _ in range(n):
        job, _ = q.enqueue(conn, "fake_llm", {
            "provider": "fake-llm",
            "cost": random.randint(200, 1500),
            "prompt": random.choice(PROMPTS),
        }, max_attempts=4)
        jobs.append(job)
    return jobs
