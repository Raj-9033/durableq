"""A small always-on DAG for the live demo: every 10 minutes, "summarize" support
tickets with the simulated LLM (fan-out, sharing the fake-llm rate budget), then build
a digest (fan-in). Keeps the demo VM busy and the dashboard alive."""

import random

from durableq.dag import DAG, TaskContext
from examples.fake_llm_jobs import PROMPTS, call_fake_llm

digest_dag = DAG("llm_digest", schedule="*/10 * * * *")


@digest_dag.task()
def fetch_tickets(ctx: TaskContext) -> dict:
    rng = random.Random(ctx.logical_date.isoformat())  # same date -> same tickets
    return {"tickets": rng.randint(20, 80)}


def _summarize(ctx: TaskContext, team: str) -> dict:
    return {"team": team, **call_fake_llm(f"{random.choice(PROMPTS)} ({team})", 800)}


@digest_dag.task(deps=["fetch_tickets"], max_attempts=5, provider="fake-llm", cost=800)
def summarize_billing(ctx: TaskContext) -> dict:
    return _summarize(ctx, "billing")


@digest_dag.task(deps=["fetch_tickets"], max_attempts=5, provider="fake-llm", cost=800)
def summarize_shipping(ctx: TaskContext) -> dict:
    return _summarize(ctx, "shipping")


@digest_dag.task(deps=["fetch_tickets"], max_attempts=5, provider="fake-llm", cost=800)
def summarize_accounts(ctx: TaskContext) -> dict:
    return _summarize(ctx, "accounts")


@digest_dag.task(deps=["summarize_billing", "summarize_shipping", "summarize_accounts"])
def digest(ctx: TaskContext) -> dict:
    with ctx.pool.connection() as conn:
        rows = conn.execute(
            "SELECT task_name, result FROM jobs WHERE dag_run_id = %s AND task_name LIKE"
            " 'summarize_%%'", (ctx.dag_run_id,)).fetchall()
    return {"sections": sorted(r["task_name"] for r in rows),
            "tokens": sum(r["result"]["prompt_tokens"] + r["result"]["completion_tokens"]
                          for r in rows)}
