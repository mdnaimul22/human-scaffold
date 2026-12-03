from __future__ import annotations
import enum
from typing import Optional
from pydantic import BaseModel, ConfigDict, Field


class JobStatus(str, enum.Enum):
    RECEIVED = "received"
    VALIDATED = "validated"
    QUEUED = "queued"
    LEASING = "leasing"
    PROCESSING = "processing"
    DRAINING = "draining"
    COMMITTING = "committing"
    COMPLETE = "complete"
    CANCELED = "canceled"
    FAILED = "failed"
    TIMEOUT = "timeout"
    TOMBSTONE = "tombstone"
    PURGED = "purged"


class JobResponse(BaseModel):
    job_id: str
    status: JobStatus = JobStatus.RECEIVED
    message: str = "Job received"


class JobProgress(BaseModel):
    job_id: str
    status: JobStatus
    progress: int = Field(default=0, ge=0, le=100)
    message: str = ""
    user_id: Optional[str] = None
    artifact_url: Optional[str] = None
    error: Optional[str] = None
    metadata: Optional[dict[str, str | int | float | bool | list | dict | None]] = None
    tombstone_until: Optional[float] = None
    generation_id: int = 0


class JobCancelRequest(BaseModel):
    reason: str = Field(default="user_requested", min_length=1, max_length=256)

    model_config = ConfigDict(extra="forbid")


class JobCancelSignal(BaseModel):
    job_id: str = Field(..., min_length=1, max_length=128)
    reason: str = Field(default="user_requested", min_length=1, max_length=256)
    requester_id: Optional[str] = Field(default=None)
    requested_at: str = Field(..., min_length=1)

    model_config = ConfigDict(extra="forbid")


class JobCancelResult(BaseModel):
    job_id: str
    status: JobStatus
    canceled: bool
    already_terminal: bool = False
    reason: str = ""

    model_config = ConfigDict(extra="forbid")


class HealthResponse(BaseModel):
    status: str = "ok"
    active_jobs: int = 0
    version: str = "1.0.0"
