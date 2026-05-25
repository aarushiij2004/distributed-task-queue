import time
from typing import Optional
import redis.asyncio as aioredis
from config import settings

# Lua script: atomically pop the highest-priority job that is ready to run.
# Score for priority jobs is 1-10 (low number = high priority).
# Score for delayed/retry jobs is a Unix timestamp (very large number).
# threshold = max(10, now) means: pop any priority job OR any delayed job whose time has passed.
POP_READY_JOB_SCRIPT = """
local result = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 1)
if #result == 0 then return nil end
redis.call('ZREM', KEYS[1], result[1])
return result[1]
"""

QUEUE_KEY = "queue:jobs"
DLQ_KEY = "queue:dead"


def make_redis(url: str = None) -> aioredis.Redis:
    return aioredis.from_url(url or settings.REDIS_URL, decode_responses=True)


async def enqueue(r: aioredis.Redis, job_id: str, priority: int, run_at: Optional[float] = None) -> None:
    score = run_at if run_at is not None else float(priority)
    await r.zadd(QUEUE_KEY, {job_id: score})


async def dequeue(r: aioredis.Redis) -> Optional[str]:
    threshold = max(10.0, time.time())
    result = await r.eval(POP_READY_JOB_SCRIPT, 1, QUEUE_KEY, threshold)
    return result


async def enqueue_dlq(r: aioredis.Redis, job_id: str) -> None:
    await r.zadd(DLQ_KEY, {job_id: time.time()})


async def remove_from_dlq(r: aioredis.Redis, job_id: str) -> None:
    await r.zrem(DLQ_KEY, job_id)


async def get_dlq_items(r: aioredis.Redis, limit: int = 50) -> list[tuple[str, float]]:
    results = await r.zrange(DLQ_KEY, 0, limit - 1, withscores=True)
    return results


async def acquire_lock(r: aioredis.Redis, job_id: str, worker_id: str, ttl: int = 30) -> bool:
    result = await r.set(f"lock:job:{job_id}", worker_id, nx=True, ex=ttl)
    return result is not None


async def release_lock(r: aioredis.Redis, job_id: str) -> None:
    await r.delete(f"lock:job:{job_id}")


async def update_heartbeat(r: aioredis.Redis, worker_id: str, ttl: int = 10) -> None:
    await r.set(f"worker:{worker_id}:heartbeat", str(time.time()), ex=ttl)


async def get_queue_depth(r: aioredis.Redis) -> int:
    return await r.zcard(QUEUE_KEY)


async def get_dlq_depth(r: aioredis.Redis) -> int:
    return await r.zcard(DLQ_KEY)
