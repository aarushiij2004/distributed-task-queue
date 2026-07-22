from enum import Enum
from datetime import datetime
from typing import Any, Optional
from pydantic import BaseModel, Field


class JobStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    DEAD = "DEAD"


class JobCreate(BaseModel):
    payload: dict[str, Any]
    priority: int = Field(default=5, ge=1, le=10, description="1=HIGH, 5=MEDIUM, 10=LOW")
    max_retries: int = Field(
        default=3, ge=0, le=10,
        description="Total attempts before the job is sent to the DLQ "
                     "(counts the first attempt, not just retries after it)",
    )
    idempotency_key: Optional[str] = Field(default=None, max_length=255)
    run_at: Optional[datetime] = Field(default=None, description="Schedule for future execution")


class JobResponse(BaseModel):
    id: str
    status: JobStatus
    priority: int
    payload: dict[str, Any]
    max_retries: int
    attempts: int
    result: Optional[dict[str, Any]] = None
    error: Optional[str] = None
    worker_id: Optional[str] = None
    retry_after: Optional[datetime] = None
    created_at: datetime
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None

    model_config = {"from_attributes": True}


class JobListResponse(BaseModel):
    jobs: list[JobResponse]
    total: int


class DLQJobResponse(BaseModel):
    job_id: str
    queued_at: float
