from __future__ import annotations
from typing import Optional
from sse_starlette import EventSourceResponse
from starlette.requests import Request
from src.apps.jobs import JobManager, get_job_manager
from src.apps.sse import SseSnapshot
from src.config import Settings, setup_logger
from src.helpers import NotFoundError, PermissionDeniedError, ValidationError
from src.schema import JobCancelResult, JobProgress, JobStatus
from src.services.apps.sse import EventStreamService, get_sse_service

logger = setup_logger(Settings.LOG_DIR / "service.log", name="services.apps.jobs")

_TERMINAL_JOB_STATUSES: frozenset[JobStatus] = frozenset({
    JobStatus.COMPLETE,
    JobStatus.CANCELED,
    JobStatus.FAILED,
    JobStatus.TIMEOUT,
    JobStatus.TOMBSTONE,
    JobStatus.PURGED,
})


def _extract_progress_owner(progress: JobProgress) -> Optional[str]:
    if progress.user_id:
        return progress.user_id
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
        progress = await self._jobs().get_progress(clean_id)
        if progress is None:
            raise NotFoundError("Job", clean_id)
        _check_job_owner(_extract_progress_owner(progress), requester_id, is_admin)
        return progress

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

    async def get_active_count(self) -> int:
        return await self._jobs().cluster_active_count()

    async def get_pool_stats(self) -> dict[str, dict[str, int | bool | str]]:
        return await self._jobs().cluster_pool_stats()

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
        progress = await self._jobs().get_progress(clean_id)
        if progress is None:
            raise NotFoundError("Job", clean_id)
        _check_job_owner(_extract_progress_owner(progress), requester_id, is_admin)
        snapshot = SseSnapshot(
            event="snapshot",
            data=progress.model_dump(mode="json"),
            terminal=progress.status in _TERMINAL_JOB_STATUSES,
        )
        return self._sse().create_stream(
            request,
            "jobs",
            sources=sources,
            scope=clean_id,
            initial_snapshot=snapshot,
        )


def get_job_service() -> JobService:
    return JobService()


__all__ = [
    "JobService",
    "get_job_service",
]
