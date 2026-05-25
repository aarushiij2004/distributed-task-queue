"""
Worker process: polls Redis, executes jobs, handles retries and DLQ.

Run: python worker.py
Scale: docker compose up --scale worker=3
"""
import asyncio
import logging
import os
import random
import signal
import socket
import time
from datetime import datetime, timezone

from sqlalchemy import select
import redis.asyncio as aioredis

import redis_client as rc
from config import settings
from database import async_session_factory
from handlers import dispatch
from metrics import (
    jobs_processed,
    job_duration,
    retry_count,
    worker_active_jobs,
    start_metrics_server,
)
from models import Job

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("worker")

# Unique ID for this worker process (hostname + pid for multi-replica setups)
WORKER_ID = f"{socket.gethostname()}-{os.getpid()}"


def calculate_retry_delay(attempts: int) -> float:
    """Exponential backoff with ±10% jitter."""
    delay = settings.BASE_RETRY_DELAY * (2 ** attempts)
    jitter = delay * 0.1 * random.uniform(-1, 1)
    return max(1.0, delay + jitter)


async def process_job(r: aioredis.Redis, job_id: str) -> None:
    """Fetch a job, execute its handler, and update its status."""
    async with async_session_factory() as db:
        # 1. Acquire distributed lock — prevents two workers racing on same job
        locked = await rc.acquire_lock(r, job_id, WORKER_ID, ttl=settings.JOB_LOCK_TTL)
        if not locked:
            logger.warning(f"Could not acquire lock for {job_id} — another worker got it")
            return

        try:
            # 2. Fetch job from Postgres
            result = await db.execute(select(Job).where(Job.id == job_id))
            job = result.scalar_one_or_none()
            if not job:
                logger.error(f"Job {job_id} not found in DB")
                return
            if job.status not in ("PENDING", "FAILED"):
                logger.info(f"Job {job_id} already in status {job.status}, skipping")
                return

            # 3. Mark as RUNNING
            job.status = "RUNNING"
            job.worker_id = WORKER_ID
            job.started_at = datetime.now(timezone.utc)
            await db.commit()

            worker_active_jobs.inc()
            logger.info(f"[{WORKER_ID}] Starting job {job_id} (type={job.payload.get('type')}, attempt={job.attempts + 1})")

            # 4. Execute the job handler
            start = time.perf_counter()
            try:
                job_result = await dispatch(job.payload)
                elapsed = time.perf_counter() - start
                job_duration.observe(elapsed)

                # 5a. SUCCESS
                job.status = "SUCCESS"
                job.result = job_result
                job.finished_at = datetime.now(timezone.utc)
                await db.commit()

                jobs_processed.labels(status="success").inc()
                logger.info(f"[{WORKER_ID}] Job {job_id} completed in {elapsed:.3f}s")

            except Exception as exc:
                elapsed = time.perf_counter() - start
                job.attempts += 1
                job.error = str(exc)
                job.finished_at = datetime.now(timezone.utc)

                if job.attempts < job.max_retries:
                    # 5b. RETRY — re-enqueue with exponential backoff
                    delay = calculate_retry_delay(job.attempts)
                    job.status = "PENDING"
                    job.retry_after = datetime.fromtimestamp(
                        time.time() + delay, tz=timezone.utc
                    )
                    await db.commit()
                    await rc.enqueue_retry(r, job_id, delay)
                    retry_count.inc()
                    logger.warning(
                        f"[{WORKER_ID}] Job {job_id} failed (attempt {job.attempts}/{job.max_retries}), "
                        f"retrying in {delay:.1f}s — {exc}"
                    )
                else:
                    # 5c. DEAD — max retries exceeded, send to DLQ
                    job.status = "DEAD"
                    await db.commit()
                    await rc.enqueue_dlq(r, job_id)
                    jobs_processed.labels(status="dead").inc()
                    logger.error(
                        f"[{WORKER_ID}] Job {job_id} permanently failed after "
                        f"{job.attempts} attempts — moved to DLQ"
                    )

        except Exception as exc:
            logger.exception(f"Unexpected error processing {job_id}: {exc}")
        finally:
            worker_active_jobs.dec()
            await rc.release_lock(r, job_id)


async def heartbeat_loop(r: aioredis.Redis, stop_event: asyncio.Event) -> None:
    """Periodically write a heartbeat key so the system knows this worker is alive."""
    while not stop_event.is_set():
        await rc.update_heartbeat(r, WORKER_ID, ttl=settings.HEARTBEAT_TTL)
        await asyncio.sleep(settings.HEARTBEAT_INTERVAL)


async def poll_loop(r: aioredis.Redis, stop_event: asyncio.Event) -> None:
    """Main polling loop: grab a job from Redis and process it."""
    logger.info(f"Worker {WORKER_ID} started, polling every {settings.POLL_INTERVAL}s")
    while not stop_event.is_set():
        try:
            job_id = await rc.dequeue(r)
            if job_id:
                await process_job(r, job_id)
            else:
                await asyncio.sleep(settings.POLL_INTERVAL)
        except Exception as exc:
            logger.exception(f"Poll loop error: {exc}")
            await asyncio.sleep(1.0)


async def main() -> None:
    start_metrics_server()

    r = rc.make_redis()
    stop_event = asyncio.Event()

    # Graceful shutdown on SIGTERM / SIGINT
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, lambda: stop_event.set())

    logger.info(f"Worker {WORKER_ID} online")

    await asyncio.gather(
        poll_loop(r, stop_event),
        heartbeat_loop(r, stop_event),
    )

    logger.info(f"Worker {WORKER_ID} shutting down gracefully")
    await r.aclose()


if __name__ == "__main__":
    asyncio.run(main())
