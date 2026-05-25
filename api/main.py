from contextlib import asynccontextmanager
import redis.asyncio as aioredis
from fastapi import FastAPI
from fastapi.responses import PlainTextResponse
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST, Gauge, Counter
import redis_client as rc
from config import settings
from routers import jobs, dlq

# Prometheus metrics
queue_depth_gauge = Gauge("taskqueue_queue_depth", "Number of jobs waiting in the queue")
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

app.include_router(jobs.router)
app.include_router(dlq.router)


@app.get("/health")
async def health():
    return {"status": "ok", "service": "taskqueue-api"}


@app.get("/metrics", response_class=PlainTextResponse)
async def metrics():
    depth = await rc.get_queue_depth(app.state.redis)
    dlq_d = await rc.get_dlq_depth(app.state.redis)
    queue_depth_gauge.set(depth)
    dlq_depth_gauge.set(dlq_d)
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/stats")
async def stats():
    depth = await rc.get_queue_depth(app.state.redis)
    dlq_d = await rc.get_dlq_depth(app.state.redis)
    return {
        "queue_depth": depth,
        "dlq_depth": dlq_d,
    }
