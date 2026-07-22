from contextlib import asynccontextmanager
import redis.asyncio as aioredis
from fastapi import FastAPI, Depends
from fastapi.responses import PlainTextResponse, JSONResponse
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST, Gauge, Counter
import redis_client as rc
from config import settings
from database import get_db
from routers import jobs, dlq

# Prometheus metrics
queue_depth_gauge = Gauge("taskqueue_queue_depth", "Number of jobs ready to run in the queue")
scheduled_depth_gauge = Gauge("taskqueue_scheduled_depth", "Number of delayed/retry jobs waiting for their scheduled time")
processing_depth_gauge = Gauge("taskqueue_processing_depth", "Number of jobs currently claimed by a worker")
dlq_depth_gauge = Gauge("taskqueue_dlq_depth", "Number of jobs in the dead letter queue")
jobs_submitted_counter = Counter("taskqueue_jobs_submitted_total", "Total jobs submitted")


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.redis = aioredis.from_url(settings.REDIS_URL, decode_responses=True)
    yield
    await app.state.redis.aclose()


app = FastAPI(
    title="Distributed Task Queue",
    description="Priority task queue with retry, DLQ, and metrics",
    version="1.0.0",
    lifespan=lifespan,
)

# dlq.router must be included BEFORE jobs.router: otherwise GET /jobs/dlq
# gets swallowed by jobs.router's GET /jobs/{job_id} (matches "dlq" as a job id).
app.include_router(dlq.router)
app.include_router(jobs.router)


@app.get("/health/live")
async def health_live():
    """Liveness: is this process up and able to respond at all? Doesn't
    check dependencies — a load balancer/orchestrator uses this to decide
    whether to restart the container, and restarting won't fix a dead DB."""
    return {"status": "ok", "service": "taskqueue-api"}


@app.get("/health")
@app.get("/health/ready")
async def health_ready(db: AsyncSession = Depends(get_db)):
    """Readiness: can this instance actually serve traffic right now?
    Checks the dependencies that matter for handling a request."""
    checks: dict[str, bool] = {}

    try:
        await app.state.redis.ping()
        checks["redis"] = True
    except Exception:
        checks["redis"] = False

    try:
        await db.execute(text("SELECT 1"))
        checks["postgres"] = True
    except Exception:
        checks["postgres"] = False

    try:
        worker_keys = await app.state.redis.keys("worker:*:heartbeat")
        checks["workers_online"] = len(worker_keys)
    except Exception:
        checks["workers_online"] = 0

    healthy = checks["redis"] and checks["postgres"]
    status_code = 200 if healthy else 503
    body = {"status": "ok" if healthy else "degraded", "checks": checks}
    return JSONResponse(content=body, status_code=status_code)


@app.get("/metrics", response_class=PlainTextResponse)
async def metrics():
    depth = await rc.get_queue_depth(app.state.redis)
    scheduled = await rc.get_scheduled_depth(app.state.redis)
    processing = await rc.get_processing_depth(app.state.redis)
    dlq_d = await rc.get_dlq_depth(app.state.redis)
    queue_depth_gauge.set(depth)
    scheduled_depth_gauge.set(scheduled)
    processing_depth_gauge.set(processing)
    dlq_depth_gauge.set(dlq_d)
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/stats")
async def stats():
    depth = await rc.get_queue_depth(app.state.redis)
    scheduled = await rc.get_scheduled_depth(app.state.redis)
    processing = await rc.get_processing_depth(app.state.redis)
    dlq_d = await rc.get_dlq_depth(app.state.redis)
    return {
        "queue_depth": depth,
        "scheduled_depth": scheduled,
        "processing_depth": processing,
        "dlq_depth": dlq_d,
    }
