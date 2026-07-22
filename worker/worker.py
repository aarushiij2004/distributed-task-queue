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


async def _renew_while_running(r: aioredis.Redis, job_id: str, worker_id: str) -> None:
    """Runs alongside an in-progress job, periodically extending its lock
    TTL and processing-claim visibility timeout so long-running jobs aren't
    mistaken for orphaned ones. Cancelled as soon as the job finishes."""
    interval = max(1.0, settings.JOB_LOCK_TTL / 3)
    while True:
        await asyncio.sleep(interval)
        renewed = await rc.renew_lock(r, job_id, worker_id, ttl=settings.JOB_LOCK_TTL)
        if not renewed:
            # We no longer own the lock (shouldn't normally happen) — stop
            # renewing rather than resurrect a claim we don't legitimately hold.
            logger.error(f"[{worker_id}] Lost lock ownership for {job_id} mid-run")
            return
        await rc.renew_claim(r, job_id, visibility_timeout=settings.VISIBILITY_TIMEOUT)


async def process_job(r: aioredis.Redis, job_id: str) -> None:
    """Fetch a job, execute its handler, and update its status."""
    async with async_session_factory() as db:
        # 1. Acquire distributed lock — prevents two workers racing on same job
        locked = await rc.acquire_lock(r, job_id, WORKER_ID, ttl=settings.JOB_LOCK_TTL)
        if not locked:
            logger.warning(f"Could not acquire lock for {job_id} — another worker got it")
            # Someone else holds the lock and is responsible for this claim.
            return

        job_started = False  # only True once we actually incremented the active-jobs gauge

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
            job_started = True
            logger.info(f"[{WORKER_ID}] Starting job {job_id} (type={job.payload.get('type')}, attempt={job.attempts + 1})")

            # 4. Execute the job handler, while a background task keeps our
            #    lock/claim alive in case this job runs long. Without this,
            #    a job that legitimately takes longer than JOB_LOCK_TTL
            #    would have its lock expire mid-run — and once the claim's
            #    visibility timeout also elapsed, the reaper would requeue
            #    it and a second worker could pick it up while the first is
            #    still running it.
            start = time.perf_counter()
            renew_task = asyncio.create_task(_renew_while_running(r, job_id, WORKER_ID))
            try:
                try:
                    job_result = await dispatch(job.payload)
                finally:
                    renew_task.cancel()
                    try:
                        await renew_task
                    except asyncio.CancelledError:
                        pass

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

                # NOTE on semantics: max_retries counts TOTAL attempts, not
                # additional retries after the first. attempts starts at 0
                # and increments on every failure (including the first), so
                # with max_retries=3 the job gets 3 total executions before
                # going to the DLQ (not 1 initial + 3 retries = 4).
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
            if job_started:
                worker_active_jobs.dec()
            # This job is no longer "in flight" from the queue's point of
            # view — either it finished, or it was skipped for a legitimate
            # reason (already handled / not found). Either way the claim
            # should be cleared so the reaper doesn't treat it as stale.
            await rc.mark_claim_done(r, job_id)
            await rc.release_lock(r, job_id, WORKER_ID)


async def reap_stale_claims(r: aioredis.Redis, stop_event: asyncio.Event) -> None:
    """Recovers jobs that were popped off the queue but never finished —
    e.g. the worker that claimed them crashed, was OOM-killed, or lost
    network access mid-job. Without this, such a job disappears from Redis
    entirely while Postgres still shows it as PENDING/RUNNING forever.

    A stale claim only means the *visibility window* elapsed; if the lock
    key is still present, a worker may genuinely still be working on a
    slow job, so we leave it alone rather than risk double-processing.
    """
    while not stop_event.is_set():
        await asyncio.sleep(settings.REAP_INTERVAL)
        try:
            stale_job_ids = await rc.get_stale_claims(r)
            for job_id in stale_job_ids:
                lock_holder = await r.get(f"lock:job:{job_id}")
                if lock_holder is not None:
                    # Still actively owned by some worker — leave it be.
                    continue

                async with async_session_factory() as db:
                    result = await db.execute(select(Job).where(Job.id == job_id))
                    job = result.scalar_one_or_none()
                    if not job or job.status not in ("PENDING", "RUNNING"):
                        # Already resolved through the normal path (or
                        # doesn't exist) — just clear the stale claim.
                        await rc.mark_claim_done(r, job_id)
                        continue

                    original_status = job.status
                    job.status = "PENDING"
                    job.worker_id = None
                    await db.commit()

                await rc.requeue_stale_job(r, job_id, priority=float(job.priority))
                logger.warning(
                    f"Reaper requeued orphaned job {job_id} "
                    f"(claim expired, no active lock, was {original_status})"
                )
        except Exception:
            logger.exception("Reaper loop error")


async def promote_due_jobs(r: aioredis.Redis, stop_event: asyncio.Event) -> None:
    """Moves jobs from queue:scheduled to queue:ready once their time has
    come, restoring their original priority so they compete fairly with
    fresh submissions instead of always losing to them (see redis_client.py
    for why they're kept in separate sorted sets)."""
    while not stop_event.is_set():
        await asyncio.sleep(settings.PROMOTE_INTERVAL)
        try:
            due_ids = await rc.get_due_scheduled_jobs(r)
            for job_id in due_ids:
                async with async_session_factory() as db:
                    result = await db.execute(select(Job).where(Job.id == job_id))
                    job = result.scalar_one_or_none()
                if not job:
                    # Orphaned scheduled entry (e.g. job was deleted) — drop it.
                    await r.zrem(rc.SCHEDULED_KEY, job_id)
                    continue
                await rc.promote_job(r, job_id, job.priority)
        except Exception:
            logger.exception("Promote loop error")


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
            job_id = await rc.dequeue(r, visibility_timeout=settings.VISIBILITY_TIMEOUT)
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
        reap_stale_claims(r, stop_event),
        promote_due_jobs(r, stop_event),
    )

    logger.info(f"Worker {WORKER_ID} shutting down gracefully")
    await r.aclose()


if __name__ == "__main__":
    asyncio.run(main())
