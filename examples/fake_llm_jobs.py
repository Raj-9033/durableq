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


def fake_llm(job, pool):
    """Payload: prompt, cost (tokens, also charged to the provider budget), and optional
    knobs for tests: latency [lo, hi] seconds, p429, p500, retry_after."""
    p = job["payload"]
    time.sleep(random.uniform(*p.get("latency", (0.05, 0.8))))
    roll = random.random()
    if roll < p.get("p429", 0.05):
        raise Retry("429 Too Many Requests (fake-llm)", after=p.get("retry_after", 2.0))
    if roll < p.get("p429", 0.05) + p.get("p500", 0.03):
        raise RuntimeError("500 Internal Server Error (fake-llm)")
    completion = int(p["cost"] * random.uniform(0.2, 0.4))
    return {
        "model": "fake-llm-1",
        "prompt_tokens": p["cost"] - completion,
        "completion_tokens": completion,
        "text": f"[fake completion] {p['prompt'][:60]}",
    }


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
