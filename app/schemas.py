from pydantic import BaseModel, Field
from typing import Optional
from datetime import datetime
from app.models import JobPriority


class JobCreate(BaseModel):
    job_type: str = Field(..., description="Handler to invoke e.g. send_email, generate_invoice")
    payload: dict = Field(default_factory=dict, description="Arbitrary JSON passed to the handler")
    priority: JobPriority = Field(default=JobPriority.MEDIUM)
    max_retries: int = Field(default=3, ge=0, le=10)
    idempotency_key: Optional[str] = Field(default=None, description="Unique key to prevent duplicate submissions")
    run_at: Optional[datetime] = Field(default=None, description="Schedule job for a future time (UTC)")


class JobResponse(BaseModel):
    id: str
    status: str
    priority: str
    job_type: str
    payload: dict
    max_retries: int
    attempts: int
    result: Optional[dict] = None
    error: Optional[str] = None
    worker_id: Optional[str] = None
    created_at: datetime
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    run_at: Optional[datetime] = None

    model_config = {"from_attributes": True}


class JobListResponse(BaseModel):
    jobs: list[JobResponse]
    total: int
    limit: int
    offset: int
