from __future__ import annotations
import json
from typing import Optional
from sse_starlette import EventSourceResponse
from starlette.requests import Request
from src.apps.jobs import JobManager, get_job_manager
from src.apps.redis import get_redis_manager
from src.config import Settings, setup_logger
from src.helpers import NotFoundError, PermissionDeniedError, ValidationError
from src.schema import JobCancelResult, JobProgress
from src.services.apps.sse import EventStreamService, get_sse_service

logger = setup_logger(Settings.LOG_DIR / "service.log", name="services.apps.jobs")


def _extract_meta_owner(progress: JobProgress) -> Optional[str]:
    meta = progress.metadata
    if type(meta) is dict:
        owner = meta.get("user_id")
        return str(owner) if owner else None
    return None


def _check_job_owner(owner_id: Optional[str], requester_id: Optional[str], is_admin: bool) -> None:
    if is_admin:
        return
    if requester_id is not None and (owner_id is None or owner_id != requester_id):
        raise PermissionDeniedError("Not authorized to access this job")


class JobService:
    def __init__(
        self,
        job_manager: Optional[JobManager] = None,
        sse_service: Optional[EventStreamService] = None,
    ) -> None:
        self._jobs_override = job_manager
        self._sse_override = sse_service

    def _jobs(self) -> JobManager:
        return self._jobs_override if self._jobs_override is not None else get_job_manager()

    def _sse(self) -> EventStreamService:
        return self._sse_override if self._sse_override is not None else get_sse_service()

    async def _load_redis_state(self, job_id: str) -> Optional[tuple[JobProgress, Optional[str]]]:
        redis = get_redis_manager()
        if not redis.connected:
            return None
        raw = await redis.get(f"job:state:{job_id}")
        if raw is None:
            return None
        try:
            parsed = json.loads(raw)
            progress = JobProgress.model_validate(parsed)
        except (json.JSONDecodeError, ValueError):
            return None
        owner = parsed.get("user_id") if type(parsed) is dict else None
        owner_id = str(owner) if owner else _extract_meta_owner(progress)
        return progress, owner_id

    async def get_status(
        self,
        job_id: str,
        *,
        requester_id: Optional[str] = None,
        is_admin: bool = False,
    ) -> JobProgress:
        clean_id = job_id.strip()
        if not clean_id:
            raise ValidationError("job_id cannot be empty")
        job = self._jobs().get(clean_id)
        if job is not None:
            _check_job_owner(job.user_id, requester_id, is_admin)
            return job.to_progress()
        cached = await self._load_redis_state(clean_id)
        if cached is not None:
            progress, owner_id = cached
            _check_job_owner(owner_id, requester_id, is_admin)
            return progress
        raise NotFoundError("Job", clean_id)

    async def cancel_job(
        self,
        job_id: str,
        *,
        reason: str = "user_requested",
        requester_id: Optional[str] = None,
        is_admin: bool = False,
    ) -> JobCancelResult:
        effective_requester = None if is_admin else requester_id
        return await self._jobs().cancel_job(
            job_id,
            reason=reason,
            requester_id=effective_requester,
        )

    def get_active_count(self) -> int:
        return self._jobs().active_count()

    def get_pool_stats(self) -> dict[str, dict[str, int | bool | str]]:
        return self._jobs().get_pool_stats()

    async def stream_events(
        self,
        request: Request,
        job_id: str,
        *,
        sources: Optional[list[str]] = None,
        requester_id: Optional[str] = None,
        is_admin: bool = False,
    ) -> EventSourceResponse:
        clean_id = job_id.strip()
        if not clean_id:
            raise ValidationError("job_id cannot be empty")
        job = self._jobs().get(clean_id)
        if job is not None:
            _check_job_owner(job.user_id, requester_id, is_admin)
        else:
            cached = await self._load_redis_state(clean_id)
            if cached is None:
                raise NotFoundError("Job", clean_id)
            _check_job_owner(cached[1], requester_id, is_admin)
        return self._sse().create_stream(request, "jobs", sources=sources, scope=clean_id)


def get_job_service() -> JobService:
    return JobService()


__all__ = [
    "JobService",
    "get_job_service",
]
