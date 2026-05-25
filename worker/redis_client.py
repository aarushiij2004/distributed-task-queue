import time
from typing import Optional
import redis.asyncio as aioredis
from config import settings

POP_READY_JOB_SCRIPT = """
local result = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 1)
if #result == 0 then return nil end
redis.call('ZREM', KEYS[1], result[1])
return result[1]
"""

QUEUE_KEY = "queue:jobs"
DLQ_KEY = "queue:dead"


def make_redis() -> aioredis.Redis:
    return aioredis.from_url(settings.REDIS_URL, decode_responses=True)


async def dequeue(r: aioredis.Redis) -> Optional[str]:
    threshold = max(10.0, time.time())
    return await r.eval(POP_READY_JOB_SCRIPT, 1, QUEUE_KEY, threshold)


async def enqueue_retry(r: aioredis.Redis, job_id: str, delay: float) -> None:
    score = time.time() + delay
    await r.zadd(QUEUE_KEY, {job_id: score})


async def enqueue_dlq(r: aioredis.Redis, job_id: str) -> None:
    await r.zadd(DLQ_KEY, {job_id: time.time()})


async def acquire_lock(r: aioredis.Redis, job_id: str, worker_id: str, ttl: int = 30) -> bool:
    result = await r.set(f"lock:job:{job_id}", worker_id, nx=True, ex=ttl)
    return result is not None


async def release_lock(r: aioredis.Redis, job_id: str) -> None:
    await r.delete(f"lock:job:{job_id}")


async def update_heartbeat(r: aioredis.Redis, worker_id: str, ttl: int = 10) -> None:
    await r.set(f"worker:{worker_id}:heartbeat", str(time.time()), ex=ttl)
