import time
from typing import Optional
import redis.asyncio as aioredis
from config import settings

# See worker/redis_client.py for the full rationale. Short version: ready
# jobs (score = priority 1-10) and scheduled/delayed jobs (score = a future
# Unix timestamp) are kept in SEPARATE sorted sets. Mixing them in one set
# means a due delayed job (huge timestamp score) always loses to any fresh
# priority job (tiny score) — i.e. delayed/retry jobs could starve
# indefinitely under continuous traffic. The worker's promoter loop moves
# jobs from queue:scheduled to queue:ready once they're due.
QUEUE_KEY = "queue:ready"
SCHEDULED_KEY = "queue:scheduled"
DLQ_KEY = "queue:dead"
# Written only by the worker (see worker/redis_client.py for the full
# rationale); the API just reads its size for the /stats and /metrics
# endpoints.
PROCESSING_KEY = "queue:processing"


def make_redis(url: str = None) -> aioredis.Redis:
    return aioredis.from_url(url or settings.REDIS_URL, decode_responses=True)


async def enqueue(r: aioredis.Redis, job_id: str, priority: int, run_at: Optional[float] = None) -> None:
    if run_at is not None:
        await r.zadd(SCHEDULED_KEY, {job_id: run_at})
    else:
        await r.zadd(QUEUE_KEY, {job_id: float(priority)})


async def remove_from_queues(r: aioredis.Redis, job_id: str) -> None:
    """Removes a job from wherever it might currently be sitting — used when
    cancelling a job that could be either ready or still scheduled/delayed."""
    await r.zrem(QUEUE_KEY, job_id)
    await r.zrem(SCHEDULED_KEY, job_id)


async def enqueue_dlq(r: aioredis.Redis, job_id: str) -> None:
    await r.zadd(DLQ_KEY, {job_id: time.time()})


async def remove_from_dlq(r: aioredis.Redis, job_id: str) -> None:
    await r.zrem(DLQ_KEY, job_id)


async def get_dlq_items(r: aioredis.Redis, limit: int = 50) -> list[tuple[str, float]]:
    results = await r.zrange(DLQ_KEY, 0, limit - 1, withscores=True)
    return results


async def get_queue_depth(r: aioredis.Redis) -> int:
    return await r.zcard(QUEUE_KEY)


async def get_scheduled_depth(r: aioredis.Redis) -> int:
    return await r.zcard(SCHEDULED_KEY)


async def get_dlq_depth(r: aioredis.Redis) -> int:
    return await r.zcard(DLQ_KEY)


async def get_processing_depth(r: aioredis.Redis) -> int:
    return await r.zcard(PROCESSING_KEY)
