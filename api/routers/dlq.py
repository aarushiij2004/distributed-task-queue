from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
import redis.asyncio as aioredis

from database import get_db
from models import Job
from schemas import JobResponse
from auth import verify_api_key
import redis_client as rc

router = APIRouter(prefix="/jobs/dlq", tags=["dead-letter-queue"])


@router.get("", dependencies=[Depends(verify_api_key)])
async def list_dlq(request: Request, limit: int = 50):
    r: aioredis.Redis = request.app.state.redis
    items = await rc.get_dlq_items(r, limit=limit)
    return {"dead_jobs": [{"job_id": jid, "queued_at": score} for jid, score in items]}


@router.post("/{job_id}/retry", response_model=JobResponse)
async def retry_dead_job(
    job_id: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
    _: None = Depends(verify_api_key),
):
    r: aioredis.Redis = request.app.state.redis

    result = await db.execute(select(Job).where(Job.id == job_id))
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    if job.status != "DEAD":
        raise HTTPException(status_code=400, detail="Job is not in DLQ")

    await rc.remove_from_dlq(r, job_id)
    job.status = "PENDING"
    job.attempts = 0
    job.error = None
    await rc.enqueue(r, job.id, job.priority)
    return job
