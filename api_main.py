from contextlib import asynccontextmanager
from fastapi import FastAPI, Response
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST

from app.database import engine, Base
from app.routes.jobs import router as jobs_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Auto-create tables on startup (no Alembic needed for dev)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield


app = FastAPI(
    title="Distributed Task Queue",
    description="""
A production-grade background task queue with:
- **Priority scheduling** (HIGH/MEDIUM/LOW) via Redis sorted sets
- **Exponential backoff retry** with configurable max attempts
- **Dead Letter Queue** for permanently failed jobs
- **Distributed locking** to prevent duplicate job execution
- **Delayed job scheduling** — run a job at a future time
- **Idempotency keys** to prevent duplicate submissions
- **Prometheus metrics** at `/metrics`
    """,
    version="1.0.0",
    lifespan=lifespan,
)

app.include_router(jobs_router)


@app.get("/health", tags=["system"])
async def health():
    return {"status": "ok"}


@app.get("/metrics", tags=["system"], include_in_schema=False)
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
