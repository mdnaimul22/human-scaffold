from __future__ import annotations
import asyncio
import json
from typing import AsyncGenerator, Awaitable, Callable, Optional
from sse_starlette import EventSourceResponse
from starlette.requests import Request
from src.config import Settings, delete, ensure_dir, exists, setup_logger
from src.helpers import NotFoundError, PermissionDeniedError, ValidationError, get_now_iso
from src.schema import JobCancelResult, JobCancelSignal, JobStatus
from src.apps.redis import get_redis_manager
from src.apps.sse import SseSourceSpec, get_sse_manager
from src.apps.system import SystemManager, get_system_manager
from .helpers import (
    JobControl,
    JobJournalStore,
    JobRecord,
    JobResults,
    JobRunner,
    JobSubmission,
    JobWorker,
    LiveMonitor,
    StreamWorkerConsumer,
    kill_stale_tree_async,
    plan_recovery,
    sanitize_client_error,
)

logger = setup_logger(Settings.LOG_DIR / "jobs.log", name="jobs.manager")

_JOBS_SSE_SOURCES: tuple[SseSourceSpec, ...] = (
    SseSourceSpec(
        name="lifecycle",
        description="Job admission, resource leasing, completion, cancellation, and failure transitions",
        event_types=["queued", "leasing", "committing", "complete", "canceled", "failed", "timeout"],
    ),
    SseSourceSpec(
        name="progress",
        description="Live job execution progress updates",
        event_types=["updated"],
    ),
)

_TERMINAL_STATUSES: frozenset[JobStatus] = frozenset({
    JobStatus.COMPLETE,
    JobStatus.CANCELED,
    JobStatus.FAILED,
    JobStatus.TIMEOUT,
    JobStatus.TOMBSTONE,
    JobStatus.PURGED,
})

class JobManager:
    _singleton: Optional[JobManager] = None

    def __init__(
        self,
        system_manager: Optional[SystemManager] = None,
        journal_path: str = "data/jobs_journal.json",
    ) -> None:
        self._jobs: dict[str, JobRecord] = {}
        self._handlers: dict[str, Callable[..., Awaitable[str]]] = {}
        sm = system_manager or get_system_manager()
        self.control = JobControl(sm)
        self.runner = JobRunner()
        self.results = JobResults(self._jobs)
        self.worker = JobWorker(self.control, self.runner, self.results)
        self.submission = JobSubmission(self._jobs, self.control, self.worker, handlers=self._handlers)
        self.stream_worker = StreamWorkerConsumer(self._jobs, self.control, self.worker, self._handlers)
        self.monitor = LiveMonitor(self._jobs, self.control)
        self.monitor.set_cancel_handler(self._handle_cancel_signal)
        self.journal = JobJournalStore(journal_path)
        JobRecord._journal_store = self.journal

    def _register_sse_sources(self) -> None:
        sse = get_sse_manager()
        if sse.list_sources("jobs").get("jobs"):
            return
        for spec in _JOBS_SSE_SOURCES:
            sse.register_source("jobs", spec)

    async def _abort_local_job(self, job_id: str, reason: str) -> None:
        job = self._jobs.get(job_id)
        if job is not None and not job.is_terminal:
            job.cancel(reason)
        for pid, cmd in self.control.pop_pids(job_id):
            await kill_stale_tree_async(pid, cmd)
        task = self.control.get_task(job_id)
        if task is not None and not task.done():
            task.cancel()

    async def _handle_cancel_signal(self, sig: JobCancelSignal) -> None:
        if sig.job_id in self._jobs:
            await self._abort_local_job(sig.job_id, sig.reason)

    def _recover_completed_job(self, jid: str, raw_data: dict) -> bool:
        job = JobRecord.from_dict(raw_data)
        if job.output_path and exists(job.output_path):
            self._jobs[jid] = job
            return True
        job.status = JobStatus.PURGED
        self._jobs[jid] = job
        self.journal.save_record_sync(job.to_dict())
        return False

    def _recover_in_flight_job(self, jid: str, raw_data: dict) -> None:
        job = JobRecord.from_dict(raw_data)
        job.status = JobStatus.FAILED
        job.progress = 100
        job.message = "Job interrupted by server restart. Please retry."
        job.error = "ServerRestartInterruption: Execution was interrupted by backend restart."
        job.diagnostic_error = "Server restarted while job was in-flight."
        self._jobs[jid] = job
        self.journal.save_record_sync(job.to_dict())
        job_dir = f"{Settings.JOB_ARTIFACTS_DIR}/{jid}"
        if exists(job_dir):
            try:
                delete(job_dir)
            except OSError as del_err:
                logger.debug(f"Cleanup of interrupted directory {job_dir} failed: {del_err}")

    async def recover_persisted_jobs(self) -> None:
        records = self.journal.load_records()
        if not records:
            return
        plan = plan_recovery(records)
        recovered_count = 0
        for jid in plan.completed:
            raw = records.get(jid)
            if raw and self._recover_completed_job(jid, raw):
                recovered_count += 1
        for jid in plan.in_flight:
            raw = records.get(jid)
            if raw:
                self._recover_in_flight_job(jid, raw)
        for jid in plan.failed:
            raw = records.get(jid)
            if raw:
                self._jobs[jid] = JobRecord.from_dict(raw)
        logger.info(
            f"jobs.recovered completed={recovered_count} in_flight_interrupted={len(plan.in_flight)} "
            f"failed={len(plan.failed)} total_loaded={len(self._jobs)}"
        )

    async def start(self) -> None:
        ensure_dir(Settings.JOB_ARTIFACTS_DIR)
        self._register_sse_sources()
        await self.recover_persisted_jobs()
        self.monitor.start()
        logger.info("JobManager started")

    async def shutdown(self) -> None:
        for job in list(self._jobs.values()):
            if not job.is_terminal:
                job.fail("ServerShutdown: Job interrupted by server shutdown.")
        self.journal.flush()
        await self.monitor.shutdown()
        self.control.pools.shutdown()
        logger.info("JobManager shutdown")

    def register_handler(
        self,
        service_type: str,
        handler: Callable[..., Awaitable[str]],
    ) -> None:
        clean = service_type.strip()
        if not clean:
            raise ValidationError("service_type cannot be empty")
        self._handlers[clean] = handler

    def get_handler(self, service_type: str) -> Optional[Callable[..., Awaitable[str]]]:
        return self._handlers.get(service_type.strip())

    async def process_stream_once(self, *, block_ms: Optional[int] = None, wait: bool = True) -> int:
        return await self.stream_worker.process_once(block_ms=block_ms, wait=wait)

    async def run_stream_worker(self, stop_event: Optional[asyncio.Event] = None) -> None:
        await self.stream_worker.run_forever(stop_event=stop_event)

    def find_duplicate(self, content_hash: str) -> Optional[JobRecord]:
        return self.submission.find_duplicate(content_hash)

    async def submit(
        self,
        job_id: str,
        service_type: str,
        client_ip: str,
        executor: Optional[Callable[..., Awaitable[str]]] = None,
        *args,
        workload_type: Optional[str] = None,
        user_id: Optional[str] = None,
        content_hash: Optional[str] = None,
        target: Optional[str] = None,
        params: Optional[dict] = None,
        tier: Optional[str] = None,
        timeout: float = 30.0,
        **kwargs,
    ) -> JobRecord:
        return await self.submission.submit(
            job_id,
            service_type,
            client_ip,
            executor,
            *args,
            workload_type=workload_type,
            user_id=user_id,
            content_hash=content_hash,
            target=target,
            params=params,
            tier=tier,
            timeout=timeout,
            **kwargs,
        )

    def get(self, job_id: str) -> Optional[JobRecord]:
        return self.results.get(job_id)

    def active_count(self) -> int:
        return self.results.active_count()

    def get_pool_stats(self) -> dict[str, dict[str, int | bool | str]]:
        return self.control.pools.snapshot()

    async def _read_redis_job_state(
        self, job_id: str
    ) -> tuple[Optional[JobStatus], Optional[str]]:
        redis = get_redis_manager()
        if not redis.connected:
            return None, None
        raw_state = await redis.get(f"job:state:{job_id}")
        if raw_state is None:
            return None, None
        try:
            parsed = json.loads(raw_state)
            status = JobStatus(str(parsed.get("status", "processing")))
            meta = parsed.get("metadata")
            raw_owner = parsed.get("user_id") or (meta.get("user_id") if type(meta) is dict else None)
            return status, (str(raw_owner) if raw_owner else None)
        except (json.JSONDecodeError, ValueError):
            return JobStatus.PROCESSING, None

    async def cancel_job(
        self,
        job_id: str,
        reason: str = "user_requested",
        requester_id: Optional[str] = None,
    ) -> JobCancelResult:
        clean_id = job_id.strip()
        if not clean_id:
            raise ValidationError("job_id cannot be empty")
        clean_reason = reason.strip() if reason else "user_requested"

        job = self._jobs.get(clean_id)
        redis = get_redis_manager()
        if job is not None:
            current_status: Optional[JobStatus] = job.status
            owner_user_id: Optional[str] = job.user_id
        else:
            current_status, owner_user_id = await self._read_redis_job_state(clean_id)

        if current_status is None:
            raise NotFoundError("Job", clean_id)

        if requester_id is not None and (owner_user_id is None or owner_user_id != requester_id):
            raise PermissionDeniedError("Not authorized to cancel this job")

        if current_status in _TERMINAL_STATUSES:
            return JobCancelResult(
                job_id=clean_id,
                status=current_status,
                canceled=False,
                already_terminal=True,
                reason=f"Job is already in terminal state '{current_status.value}'",
            )

        sig = JobCancelSignal(
            job_id=clean_id,
            reason=clean_reason,
            requester_id=requester_id,
            requested_at=get_now_iso(),
        )
        if redis.connected:
            payload = sig.model_dump_json()
            await redis.set_val(f"job:cancel:{clean_id}", payload, ex=3600)
            await redis.publish("jobs:cancel", payload)

        if job is not None:
            await self._abort_local_job(clean_id, clean_reason)

        return JobCancelResult(
            job_id=clean_id,
            status=JobStatus.CANCELED,
            canceled=True,
            already_terminal=False,
            reason=clean_reason,
        )

    def create_sse_response(
        self,
        request: Request,
        job_id: Optional[str] = None,
        sources: Optional[list[str]] = None,
    ) -> EventSourceResponse:
        self._register_sse_sources()
        scope = job_id.strip() if job_id else ""
        return get_sse_manager().create_response(request, "jobs", sources=sources, scope=scope)

    def stream_progress(self, job_id: str) -> AsyncGenerator[str, None]:
        return self.monitor.stream_progress(job_id)

    @classmethod
    def get_instance(cls) -> JobManager:
        if cls._singleton is None:
            cls._singleton = cls()
        return cls._singleton

    @classmethod
    def reset_instance(cls) -> None:
        cls._singleton = None
        JobRecord._journal_store = None

def get_job_manager() -> JobManager:
    return JobManager.get_instance()

__all__ = [
    "JobManager",
    "JobRecord",
    "get_job_manager",
    "sanitize_client_error",
]
