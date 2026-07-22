import uuid
from typing import Optional
from datetime import timezone
from fastapi import APIRouter, Depends, HTTPException, Query, status, Request
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func
from sqlalchemy.exc import IntegrityError
import redis.asyncio as aioredis

from database import get_db
from models import Job
from schemas import JobCreate, JobResponse, JobListResponse, JobStatus
from auth import rate_limit
import redis_client as rc

router = APIRouter(prefix="/jobs", tags=["jobs"])


@router.post("", response_model=JobResponse, status_code=status.HTTP_201_CREATED)
async def submit_job(
    body: JobCreate,
    request: Request,
    db: AsyncSession = Depends(get_db),
    _: None = Depends(rate_limit),
):
    r: aioredis.Redis = request.app.state.redis

    # Idempotency: return existing job if key already used
    if body.idempotency_key:
        result = await db.execute(
            select(Job).where(Job.idempotency_key == body.idempotency_key)
        )
        existing = result.scalar_one_or_none()
        if existing:
            return existing

    job = Job(
        id=str(uuid.uuid4()),
        payload=body.payload,
        priority=body.priority,
        max_retries=body.max_retries,
        idempotency_key=body.idempotency_key,
        status="PENDING",
    )
    db.add(job)
    try:
        await db.flush()
    except IntegrityError:
        # Two concurrent requests with the same idempotency_key can both
        # pass the SELECT above before either commits. The DB's unique
        # constraint catches the duplicate — recover cleanly by returning
        # whichever row actually won, instead of surfacing a raw 500.
        await db.rollback()
        if body.idempotency_key:
            result = await db.execute(
                select(Job).where(Job.idempotency_key == body.idempotency_key)
            )
            existing = result.scalar_one_or_none()
            if existing:
                return existing
        raise

    run_at = body.run_at.timestamp() if body.run_at else None
    await rc.enqueue(r, job.id, body.priority, run_at=run_at)

    return job


@router.get("", response_model=JobListResponse)
async def list_jobs(
    status_filter: Optional[str] = Query(default=None, alias="status"),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    db: AsyncSession = Depends(get_db),
    _: None = Depends(rate_limit),
    request: Request = None,
):
    query = select(Job).order_by(Job.created_at.desc())
    count_query = select(func.count()).select_from(Job)

    if status_filter:
        query = query.where(Job.status == status_filter.upper())
        count_query = count_query.where(Job.status == status_filter.upper())

    total_result = await db.execute(count_query)
    total = total_result.scalar_one()

    result = await db.execute(query.limit(limit).offset(offset))
    jobs = result.scalars().all()

    return JobListResponse(jobs=list(jobs), total=total)


@router.get("/{job_id}", response_model=JobResponse)
async def get_job(
    job_id: str,
    db: AsyncSession = Depends(get_db),
    _: None = Depends(rate_limit),
    request: Request = None,
):
    result = await db.execute(select(Job).where(Job.id == job_id))
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return job


@router.delete("/{job_id}", status_code=status.HTTP_204_NO_CONTENT)
async def cancel_job(
    job_id: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
    _: None = Depends(rate_limit),
):
    r: aioredis.Redis = request.app.state.redis

    result = await db.execute(select(Job).where(Job.id == job_id))
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    if job.status != "PENDING":
        raise HTTPException(
            status_code=400,
            detail=f"Cannot cancel a job with status {job.status}",
        )

    await rc.remove_from_queues(r, job_id)
    job.status = "FAILED"
    job.error = "Cancelled by client"
