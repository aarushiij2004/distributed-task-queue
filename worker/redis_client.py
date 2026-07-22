import time
from typing import Optional
import redis.asyncio as aioredis
from config import settings

# Pop the highest-priority job (lowest score) off the ready queue and record
# a processing claim on it in one atomic step.
POP_READY_JOB_SCRIPT = """
local result = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', '+inf', 'LIMIT', 0, 1)
if #result == 0 then return nil end
redis.call('ZREM', KEYS[1], result[1])
redis.call('ZADD', KEYS[2], ARGV[1], result[1])
return result[1]
"""

RELEASE_LOCK_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
else
    return 0
end
"""

# Only extends the lock's TTL if we still own it — otherwise a worker that
# lost ownership (e.g. it was slow and the lock already expired) could
# resurrect a lock it no longer legitimately holds.
RENEW_LOCK_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('EXPIRE', KEYS[1], ARGV[2])
else
    return 0
end
"""

# Only promote a scheduled job to the ready queue once, even if two workers'
# promotion loops race on the same due job at the same time.
PROMOTE_SCRIPT = """
local removed = redis.call('ZREM', KEYS[1], ARGV[1])
if removed == 1 then
    redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
end
return removed
"""

# queue:ready   — score = priority (1-10). Only ever contains jobs that are
#                 immediately eligible to run; nothing time-based lives here.
# queue:scheduled — score = the Unix timestamp a job becomes eligible
#                 (future run_at, or a retry's backoff delay). A worker-side
#                 promoter loop moves jobs from here to queue:ready once due,
#                 preserving their original priority.
#
# These are deliberately kept SEPARATE. Mixing priority scores (1-10) and
# timestamp scores (~1.7 billion) in one sorted set means a due
# delayed/retry job (huge score) always loses to *any* fresh priority job
# (tiny score) under ZRANGEBYSCORE's ascending order — i.e. delayed/retry
# jobs can starve indefinitely under continuous traffic. Two queues avoids
# that: once a job is promoted to queue:ready, its score IS its priority,
# so it competes fairly with everything else there.
QUEUE_KEY = "queue:ready"
SCHEDULED_KEY = "queue:scheduled"
DLQ_KEY = "queue:dead"

# Jobs currently claimed by a worker. score = when this claim expires.
# If a worker crashes after popping a job but before finishing it, the job
# would otherwise vanish (removed from queue:ready, never marked done, DB
# still says PENDING/RUNNING forever). This set lets a reaper detect and
# requeue jobs whose claim went stale — a scoped visibility-timeout pattern.
# A worker actively processing a job renews both its lock AND its claim
# periodically (see renew_lock/renew_claim), so a genuinely long-running
# job is never mistaken for an orphaned one.
PROCESSING_KEY = "queue:processing"


def make_redis() -> aioredis.Redis:
    return aioredis.from_url(settings.REDIS_URL, decode_responses=True)


async def dequeue(r: aioredis.Redis, visibility_timeout: float = 60.0) -> Optional[str]:
    """Atomically pop the highest-priority ready job AND record a claim on
    it. The claim expires after `visibility_timeout` seconds unless renewed;
    if the worker that popped it never calls mark_claim_done() or
    renew_claim(), a reaper can detect and requeue it."""
    claim_expiry = time.time() + visibility_timeout
    return await r.eval(POP_READY_JOB_SCRIPT, 2, QUEUE_KEY, PROCESSING_KEY, claim_expiry)


async def get_due_scheduled_jobs(r: aioredis.Redis, limit: int = 100) -> list[str]:
    """Job ids in queue:scheduled whose time has come."""
    now = time.time()
    return await r.zrangebyscore(SCHEDULED_KEY, "-inf", now, start=0, num=limit)


async def promote_job(r: aioredis.Redis, job_id: str, priority: float) -> bool:
    """Move a due job from queue:scheduled to queue:ready, using its
    priority as the new score. Returns False if another promoter already
    won the race for this job (safe to ignore)."""
    removed = await r.eval(PROMOTE_SCRIPT, 2, SCHEDULED_KEY, QUEUE_KEY, job_id, float(priority))
    return bool(removed)


async def mark_claim_done(r: aioredis.Redis, job_id: str) -> None:
    """Call once a job reaches a terminal outcome for this attempt (success,
    requeued for retry, or sent to DLQ) so it's no longer tracked as 'in flight'."""
    await r.zrem(PROCESSING_KEY, job_id)


async def get_stale_claims(r: aioredis.Redis, limit: int = 100) -> list[str]:
    """Job ids whose visibility timeout has elapsed — i.e. a worker claimed
    them but never reported back (crashed, killed, network partition, etc)."""
    now = time.time()
    return await r.zrangebyscore(PROCESSING_KEY, "-inf", now, start=0, num=limit)


async def enqueue_retry(r: aioredis.Redis, job_id: str, delay: float) -> None:
    """Retries always go through queue:scheduled (never straight back to
    queue:ready) so they can't starve fresh jobs, and so the promoter is the
    single place that puts jobs back on the priority-ordered ready queue."""
    score = time.time() + delay
    await r.zadd(SCHEDULED_KEY, {job_id: score})


async def enqueue_dlq(r: aioredis.Redis, job_id: str) -> None:
    await r.zadd(DLQ_KEY, {job_id: time.time()})


async def acquire_lock(r: aioredis.Redis, job_id: str, worker_id: str, ttl: int = 30) -> bool:
    result = await r.set(f"lock:job:{job_id}", worker_id, nx=True, ex=ttl)
    return result is not None


async def release_lock(r: aioredis.Redis, job_id: str, worker_id: str) -> bool:
    """Only deletes the lock if it's still owned by this worker. Without this
    check, a worker whose lock already expired (e.g. it ran long, or was
    slow) could delete a *different* worker's lock on the same job — the
    classic unsafe-release distributed-lock bug."""
    result = await r.eval(RELEASE_LOCK_SCRIPT, 1, f"lock:job:{job_id}", worker_id)
    return bool(result)


async def renew_lock(r: aioredis.Redis, job_id: str, worker_id: str, ttl: int = 30) -> bool:
    """Extends the lock's TTL while a worker is actively processing a job.
    Without this, a job that legitimately runs longer than the lock TTL
    would have its lock expire mid-execution — and once the reaper is also
    in play, that job would get requeued and picked up by a second worker
    while the first is still running it (duplicate execution)."""
    result = await r.eval(RENEW_LOCK_SCRIPT, 1, f"lock:job:{job_id}", worker_id, ttl)
    return bool(result)


async def renew_claim(r: aioredis.Redis, job_id: str, visibility_timeout: float = 60.0) -> None:
    """Pushes a job's processing-claim expiry further out. XX=True means
    this only updates an existing claim — it will never recreate one that
    was already cleared (e.g. by mark_claim_done racing ahead of it)."""
    await r.zadd(PROCESSING_KEY, {job_id: time.time() + visibility_timeout}, xx=True)


async def update_heartbeat(r: aioredis.Redis, worker_id: str, ttl: int = 10) -> None:
    await r.set(f"worker:{worker_id}:heartbeat", str(time.time()), ex=ttl)


async def requeue_stale_job(r: aioredis.Redis, job_id: str, priority: float) -> None:
    """Put a job whose claim went stale back onto the ready queue directly
    (not queue:scheduled — it's due right now, that's the whole point) and
    clear its processing claim. Used by the reaper."""
    await r.zadd(QUEUE_KEY, {job_id: priority})
    await r.zrem(PROCESSING_KEY, job_id)
