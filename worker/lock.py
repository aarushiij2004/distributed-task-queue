"""
Distributed lock using Redis SET NX EX.

Why we need this:
  ZPOPMIN is atomic — two workers won't pop the same job_id.
  But if a worker pops a job, then crashes before writing RUNNING to Postgres,
  the job disappears from Redis and stays PENDING in Postgres forever.

  The lock also guards against: a worker picks up a job, updates Postgres to RUNNING,
  but then a second worker somehow also fetches it (shouldn't happen with ZPOPMIN,
  but belt-and-suspenders).

  The TTL ensures: if a worker crashes mid-job, the lock expires in LOCK_TTL seconds
  and a cleanup routine can reset the job back to PENDING.
"""
LOCK_TTL = 30          # lock expires after 30s of no refresh
HEARTBEAT_INTERVAL = 5  # refresh lock every 5s


async def acquire_lock(redis_client, job_id: str, worker_id: str) -> bool:
    """Returns True if lock acquired, False if another worker already holds it."""
    result = await redis_client.set(
        f"lock:job:{job_id}",
        worker_id,
        nx=True,   # only set if Not eXists
        ex=LOCK_TTL,
    )
    return result is not None


async def release_lock(redis_client, job_id: str):
    await redis_client.delete(f"lock:job:{job_id}")


async def refresh_lock(redis_client, job_id: str, worker_id: str):
    """Reset TTL so the lock doesn't expire while the job is still running."""
    await redis_client.set(f"lock:job:{job_id}", worker_id, ex=LOCK_TTL)
