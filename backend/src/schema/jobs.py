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


class WorkerHeartbeat(BaseModel):
    node_id: str = Field(..., min_length=1, max_length=128)
    pid: int = Field(..., gt=0)
    hostname: str = Field(..., min_length=1, max_length=128)
    enabled_pools: list[str] = Field(default_factory=list)
    active_jobs: int = Field(default=0, ge=0)
    pool_stats: dict[str, dict[str, int | bool | str]] = Field(default_factory=dict)
    load_level: str = Field(default="normal")
    gpu_health: str = Field(default="unavailable")
    cpu_percent: float = Field(default=0.0, ge=0.0)
    ram_percent: float = Field(default=0.0, ge=0.0)
    available_ram_mb: int = Field(default=0, ge=0)
    active_leases: int = Field(default=0, ge=0)
    committed_threads: int = Field(default=0, ge=0)
    committed_ram_mb: int = Field(default=0, ge=0)
    committed_gpu_sess: int = Field(default=0, ge=0)
    committed_vram_mb: int = Field(default=0, ge=0)
    device_circuits: dict[str, str] = Field(default_factory=dict)
    updated_at: float = Field(default=0.0, ge=0.0)

    model_config = ConfigDict(extra="forbid")
