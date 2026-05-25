import uuid
import time
from datetime import datetime
from fastapi import APIRouter, Depends, HTTPException, Query, Header
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func

from app.database import get_db
from app.models import Job, JobStatus, JobPriority, PRIORITY_SCORES
from app.schemas import JobCreate, JobResponse, JobListResponse
from app.redis_client import (
    enqueue, remove_from_queue, get_queue_depth, get_dlq_depth,
    get_dlq_jobs, get_active_workers,
)
from app.metrics import jobs_submitted, queue_depth_gauge
from app.config import settings

router = APIRouter(prefix="/jobs", tags=["jobs"])


def verify_api_key(x_api_key: str = Header(..., description="Your API key")):
    if x_api_key != settings.api_key:
        raise HTTPException(status_code=401, detail="Invalid API key")


@router.post("", response_model=JobResponse, status_code=201, summary="Submit a new job")
async def submit_job(
    job_in: JobCreate,
    db: AsyncSession = Depends(get_db),
    _: str = Depends(verify_api_key),
):
    # Idempotency: if same key was submitted before, return that job
    if job_in.idempotency_key:
        result = await db.execute(
            select(Job).where(Job.idempotency_key == job_in.idempotency_key)
        )
        existing = result.scalar_one_or_none()
        if existing:
            return existing

    job = Job(
        id=str(uuid.uuid4()),
        job_type=job_in.job_type,
        payload=job_in.payload,
        priority=job_in.priority.value,
        max_retries=job_in.max_retries,
        idempotency_key=job_in.idempotency_key,
        run_at=job_in.run_at,
    )
    db.add(job)
    await db.commit()
    await db.refresh(job)

    score = PRIORITY_SCORES[job_in.priority]
    run_at_ts = job_in.run_at.timestamp() if job_in.run_at else None
    await enqueue(job.id, score, run_at_ts)

    jobs_submitted.labels(priority=job_in.priority.value).inc()
    queue_depth_gauge.set(await get_queue_depth())

    return job


@router.get("", response_model=JobListResponse, summary="List all jobs")
async def list_jobs(
    status: str = Query(None, description="Filter by status"),
    job_type: str = Query(None, description="Filter by job type"),
    limit: int = Query(20, le=100),
    offset: int = Query(0),
    db: AsyncSession = Depends(get_db),
    _: str = Depends(verify_api_key),
):
    query = select(Job).order_by(Job.created_at.desc()).limit(limit).offset(offset)
    count_query = select(func.count()).select_from(Job)

    if status:
        query = query.where(Job.status == status)
        count_query = count_query.where(Job.status == status)
    if job_type:
        query = query.where(Job.job_type == job_type)
        count_query = count_query.where(Job.job_type == job_type)

    result = await db.execute(query)
    jobs = result.scalars().all()
    total = await db.scalar(count_query)

    return JobListResponse(jobs=list(jobs), total=total, limit=limit, offset=offset)


@router.get("/stats", summary="Queue and worker stats")
async def get_stats(
    db: AsyncSession = Depends(get_db),
    _: str = Depends(verify_api_key),
):
    queue_depth = await get_queue_depth()
    dlq_depth = await get_dlq_depth()
    active_workers = await get_active_workers()

    status_counts = {}
    for status in JobStatus:
        count = await db.scalar(
            select(func.count()).select_from(Job).where(Job.status == status.value)
        )
        status_counts[status.value] = count

    return {
        "queue_depth": queue_depth,
        "dlq_depth": dlq_depth,
        "active_workers": len(active_workers),
        "worker_ids": active_workers,
        "job_counts": status_counts,
    }


@router.get("/dlq", summary="List dead letter queue jobs")
async def list_dlq(_: str = Depends(verify_api_key)):
    jobs = await get_dlq_jobs()
    return {"dead_jobs": jobs, "count": len(jobs)}


@router.post("/dlq/{job_id}/retry", summary="Manually retry a dead job")
async def retry_dead_job(
    job_id: str,
    db: AsyncSession = Depends(get_db),
    _: str = Depends(verify_api_key),
):
    result = await db.execute(select(Job).where(Job.id == job_id))
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    if job.status != JobStatus.DEAD.value:
        raise HTTPException(status_code=400, detail=f"Job status is '{job.status}', expected 'dead'")

    job.status = JobStatus.PENDING.value
    job.attempts = 0
    job.error = None
    await db.commit()

    score = PRIORITY_SCORES.get(JobPriority(job.priority), 5)
    await enqueue(job_id, score)

    return {"message": "Job requeued successfully", "job_id": job_id}


@router.get("/{job_id}", response_model=JobResponse, summary="Get job by ID")
async def get_job(
    job_id: str,
    db: AsyncSession = Depends(get_db),
    _: str = Depends(verify_api_key),
):
    result = await db.execute(select(Job).where(Job.id == job_id))
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return job


@router.delete("/{job_id}", status_code=204, summary="Cancel a pending job")
async def cancel_job(
    job_id: str,
    db: AsyncSession = Depends(get_db),
    _: str = Depends(verify_api_key),
):
    result = await db.execute(select(Job).where(Job.id == job_id))
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    if job.status != JobStatus.PENDING.value:
        raise HTTPException(status_code=400, detail="Only PENDING jobs can be cancelled")

    job.status = JobStatus.CANCELLED.value
    await db.commit()
    await remove_from_queue(job_id)
