"""HTTP API. Routes are added milestone by milestone; M0 only has the health check."""

from contextlib import asynccontextmanager

from fastapi import FastAPI

from durableq.db import make_pool


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = make_pool()
    yield
    app.state.pool.close()


app = FastAPI(title="DurableQ", lifespan=lifespan)


@app.get("/healthz")
def healthz() -> dict:
    # Sync route: FastAPI runs it in a threadpool, so the blocking DB call is fine.
    with app.state.pool.connection() as conn:
        conn.execute("SELECT 1")
    return {"ok": True}
