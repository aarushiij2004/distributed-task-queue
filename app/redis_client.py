import time
import redis.asyncio as aioredis
from app.config import settings

QUEUE_KEY = "queue:jobs"
DLQ_KEY = "queue:dead"

_redis_client = None

# Atomic Lua script: ZRANGEBYSCORE + ZREM in one operation
# Prevents two workers from popping the same job in a race condition
DEQUEUE_SCRIPT = """
local results = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', '0', '1')
if #results == 0 then return nil end
local job_id = results[1]
local removed = redis.call('ZREM', KEYS[1], job_id)
if removed == 0 then return nil end
return job_id
"""


async def get_redis() -> aioredis.Redis:
    global _redis_client
    if _redis_client is None:
        _redis_client = aioredis.from_url(settings.redis_url, decode_responses=True)
    return _redis_client


async def enqueue(job_id: str, priority_score: float, run_at_ts: float = None):
    """
    Add a job to the sorted set.
    Score: priority (1/5/10) for immediate jobs, Unix timestamp for delayed jobs.
    Since priority scores (1-10) are always << current Unix timestamp (~1.7B),
    immediate jobs always dequeue before delayed ones that haven't matured.
    """
    r = await get_redis()
    score = run_at_ts if run_at_ts else priority_score
    await r.zadd(QUEUE_KEY, {job_id: score})


async def dequeue() -> str | None:
    """
    Atomically pop the job with the lowest score where score <= now.
    This handles both priority jobs (score 1-10) and matured delayed jobs.
    """
    r = await get_redis()
    result = await r.eval(DEQUEUE_SCRIPT, 1, QUEUE_KEY, time.time())
    return result


async def enqueue_dlq(job_id: str):
    """Move a permanently failed job to the Dead Letter Queue."""
    r = await get_redis()
    await r.zadd(DLQ_KEY, {job_id: time.time()})


async def remove_from_queue(job_id: str):
    """Remove a job from both queues (for cancellation)."""
    r = await get_redis()
    await r.zrem(QUEUE_KEY, job_id)
    await r.zrem(DLQ_KEY, job_id)


async def get_queue_depth() -> int:
    r = await get_redis()
    return await r.zcard(QUEUE_KEY)


async def get_dlq_depth() -> int:
    r = await get_redis()
    return await r.zcard(DLQ_KEY)


async def get_dlq_jobs(limit: int = 50) -> list[str]:
    r = await get_redis()
    return await r.zrange(DLQ_KEY, 0, limit - 1)


async def set_worker_heartbeat(worker_id: str):
    """Each worker pings this every few seconds so we know it's alive."""
    r = await get_redis()
    await r.set(f"worker:{worker_id}:heartbeat", time.time(), ex=15)


async def get_active_workers() -> list[str]:
    r = await get_redis()
    keys = await r.keys("worker:*:heartbeat")
    return [k.split(":")[1] for k in keys]
