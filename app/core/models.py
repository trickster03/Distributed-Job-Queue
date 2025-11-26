import uuid
from datetime import datetime
from enum import Enum
from typing import Any, Optional

from pydantic import BaseModel, Field, field_validator


class JobStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


class JobPriority(str, Enum):
    LOW = "low"
    NORMAL = "normal"
    HIGH = "high"


class JobSubmission(BaseModel):
    payload: dict[str, Any] = Field(
        ...,
        description="Job payload - arbitrary JSON data",
        examples=[{"task": "process_image", "url": "https://example.com/image.jpg"}],
    )
    idempotency_key: Optional[str] = Field(
        default=None,
        description="Optional idempotency key to prevent duplicate submissions",
        max_length=256,
    )
    priority: JobPriority = Field(
        default=JobPriority.NORMAL,
        description="Job priority (future use)",
    )

    @field_validator("payload")
    @classmethod
    def validate_payload(cls, v: dict[str, Any]) -> dict[str, Any]:
        """Ensure payload is not empty."""
        if not v:
            raise ValueError("Payload cannot be empty")
        return v


class Job(BaseModel):
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    user_id: str = Field(..., description="User/tenant identifier")
    status: JobStatus = Field(default=JobStatus.PENDING)
    payload: dict[str, Any] = Field(..., description="Job data")
    result: Optional[str] = Field(default=None, description="Job execution result")
    error: Optional[str] = Field(default=None, description="Last error message")
    retries: int = Field(default=0, ge=0)
    priority: JobPriority = Field(default=JobPriority.NORMAL)
    created_at: datetime = Field(default_factory=datetime.utcnow)
    started_at: Optional[datetime] = Field(default=None)
    completed_at: Optional[datetime] = Field(default=None)
    trace_id: str = Field(default_factory=lambda: str(uuid.uuid4()))

    @field_validator("payload")
    @classmethod
    def validate_payload(cls, v: dict[str, Any]) -> dict[str, Any]:
        """Ensure payload is not empty."""
        if not v:
            raise ValueError("Payload cannot be empty")
        return v


class JobResponse(BaseModel):
    job_id: str
    status: JobStatus
    trace_id: str
    message: str = "Job submitted successfully"


class JobStatusResponse(BaseModel):
    job_id: str
    status: JobStatus
    payload: dict[str, Any]
    result: Optional[str] = None
    error: Optional[str] = None
    retries: int
    created_at: datetime
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    trace_id: str


class DashboardStats(BaseModel):
    pending: int = 0
    running: int = 0
    completed: int = 0
    failed: int = 0
    total: int = 0
    dlq_count: int = 0


class DashboardData(BaseModel):
    stats: DashboardStats
    recent_jobs: list[JobStatusResponse]
    timestamp: datetime = Field(default_factory=datetime.utcnow)


class HealthCheck(BaseModel):
    status: str = "healthy"
    redis_connected: bool
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    version: str = "0.1.0"


class ErrorResponse(BaseModel):
    error: str
    detail: Optional[str] = None
    trace_id: Optional[str] = None
