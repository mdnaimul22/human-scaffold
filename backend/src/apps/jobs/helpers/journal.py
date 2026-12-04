from __future__ import annotations
import asyncio
from collections import deque
import time
from typing import Optional
from sqlalchemy.exc import SQLAlchemyError
from src.config import Settings, setup_logger
from src.db import JobRepository, get_db_manager
from src.schema import JobProgress, JobStatus
from src.helpers import (
    AppError,
    ExternalServiceError,
    retry_async_on_failure,
    sanitize_client_error,
    sanitize_client_path,
)
from src.apps.redis import get_redis_manager
from src.apps.sse import get_sse_manager

logger = setup_logger(Settings.LOG_DIR / "jobs.log", name="jobs.journal")


class JobRecord:
    __slots__ = (
        "job_id",
        "service_type",
        "workload_type",
        "status",
        "progress",
        "message",
        "created_at",
        "started_at",
        "_started_mono",
        "completed_at",
        "output_path",
        "error",
        "diagnostic_error",
        "client_ip",
        "_event",
        "cancel_event",
        "_update_count",
        "_cancelled",
        "_loop",
        "user_id",
        "_tier",
        "metadata",
        "tombstone_until",
        "generation_id",
        "_dispatch_queue",
        "_dispatch_task",
        "_last_persisted_status",
    )

    def __init__(
        self,
        job_id: str,
        service_type: str,
        client_ip: str,
        user_id: Optional[str] = None,
        tier: Optional[str] = None,
        workload_type: str = "io",
    ) -> None:
        self.job_id = job_id
        self.service_type = service_type
        self.workload_type = workload_type
        self.status = JobStatus.RECEIVED
        self.progress = 0
        self.message = "Job received"
        self.created_at = time.time()
        self.started_at: Optional[float] = None
        self._started_mono: Optional[float] = None
        self.completed_at: Optional[float] = None
        self.output_path: Optional[str] = None
        self.error: Optional[str] = None
        self.diagnostic_error: Optional[str] = None
        self.client_ip = client_ip
        self.user_id = user_id
        self._tier: Optional[str] = tier.lower().strip() if tier else None
        self.metadata: Optional[dict] = {"tier": self._tier} if self._tier else None
        self.tombstone_until: Optional[float] = None
        self.generation_id: int = 0
        self._event = asyncio.Event()
        self.cancel_event = asyncio.Event()
        self._update_count = 0
        self._cancelled = False
        self._dispatch_queue: deque[tuple[str, str, str, int, str, str, bool]] = deque()
        self._dispatch_task: Optional[asyncio.Task[None]] = None
        self._last_persisted_status: Optional[JobStatus] = None
        try:
            self._loop: Optional[asyncio.AbstractEventLoop] = asyncio.get_running_loop()
        except RuntimeError:
            self._loop = None

    @property
    def tier(self) -> Optional[str]:
        if self._tier is not None:
            return self._tier
        raw = self.metadata.get("tier") if self.metadata else None
        return str(raw).lower().strip() if raw else None

    @tier.setter
    def tier(self, value: Optional[str]) -> None:
        self._tier = value.lower().strip() if value else None
        if self._tier is not None:
            if self.metadata is None:
                self.metadata = {}
            self.metadata["tier"] = self._tier

    def update(
        self,
        progress: int,
        message: str,
        status: Optional[JobStatus] = None,
        metadata: Optional[dict] = None,
    ) -> None:
        if self.is_terminal:
            return
        self.progress = max(self.progress, min(progress, 99))
        self.message = message
        if status:
            self.status = status
        if metadata is not None:
            if self.metadata is None:
                self.metadata = {}
            self.metadata.update(metadata)
            if self._tier is not None and "tier" not in self.metadata:
                self.metadata["tier"] = self._tier
        self._update_count += 1
        self._signal()

    def complete(self, output_path: str) -> None:
        if self._cancelled or self.is_terminal:
            return
        self.status = JobStatus.COMPLETE
        self.progress = 100
        self.message = "Complete"
        self.output_path = output_path
        self.completed_at = time.time()
        self._update_count += 1
        self._signal()

    def fail(self, error: BaseException | str) -> None:
        if self.is_terminal:
            return
        sanitized = sanitize_client_error(error)
        match error:
            case AppError() as app_err:
                raw_error = f"{app_err.__class__.__name__}: {app_err}"
                err_code = app_err.error_code
                err_type = app_err.__class__.__name__
                classification_val = app_err.classification.value
            case BaseException() as base_err:
                raw_error = f"{base_err.__class__.__name__}: {base_err}"
                err_code = "JOB_FAILED"
                err_type = base_err.__class__.__name__
                classification_val = "system_error"
            case _:
                raw_error = str(error)
                err_code = "JOB_FAILED"
                err_type = "JobError"
                classification_val = "system_error"

        clean_raw = sanitize_client_path(raw_error)
        self.diagnostic_error = clean_raw
        self.status = JobStatus.FAILED
        self.message = sanitized
        self.error = sanitized
        self.completed_at = time.time()
        self._update_count += 1
        logger.error(
            f"Job {self.job_id} failed: {sanitized}",
            extra={
                "job_id": self.job_id,
                "error_code": err_code,
                "error_type": err_type,
                "classification": classification_val,
                "diagnostic_error": clean_raw,
            },
        )
        self._signal()

    def cancel(self, reason: str = "user_requested") -> None:
        self._cancelled = True
        self.cancel_event.set()
        if self.is_terminal:
            return
        clean_reason = reason.strip() if reason else "user_requested"
        self.status = JobStatus.CANCELED
        self.message = "Job canceled by user" if clean_reason == "user_requested" else f"Job canceled: {clean_reason}"
        self.error = self.message
        self.completed_at = time.time()
        self._update_count += 1
        self._signal()

    def mark_tombstone(self, ttl: float = 60.0) -> None:
        self.status = JobStatus.TOMBSTONE
        self.tombstone_until = time.time() + ttl
        self._update_count += 1
        self._signal()

    def is_tombstone_expired(self) -> bool:
        if self.status != JobStatus.TOMBSTONE or self.tombstone_until is None:
            return False
        return time.time() > self.tombstone_until

    def purge(self) -> None:
        self.status = JobStatus.PURGED
        self._update_count += 1
        self._signal()

    @property
    def is_terminal(self) -> bool:
        return self.status in (
            JobStatus.COMPLETE,
            JobStatus.CANCELED,
            JobStatus.FAILED,
            JobStatus.TIMEOUT,
            JobStatus.TOMBSTONE,
            JobStatus.PURGED,
        )

    async def _emit_sse_update(
        self,
        source: str,
        event_type: str,
        progress: int,
        status_val: str,
        message: str,
    ) -> None:
        sse = get_sse_manager()
        try:
            await sse.publish(
                "jobs",
                source,
                event_type,
                entity_id=self.job_id,
                scope=self.job_id,
                meta={"progress": progress, "status": status_val, "message": message[:200]},
            )
        except Exception as exc:
            logger.debug(f"Job SSE emit skipped for {self.job_id}: {exc}")

    @retry_async_on_failure(
        max_attempts=3,
        initial_wait=0.05,
        max_wait=0.3,
        retryable=(SQLAlchemyError, ConnectionError, TimeoutError, OSError, ExternalServiceError),
    )
    async def _upsert_db_row(self, prog: JobProgress) -> None:
        db = get_db_manager()
        async with db.session_scope() as session:
            await JobRepository(session).upsert_state(
                job_id=self.job_id,
                service_type=self.service_type,
                workload_type=self.workload_type,
                client_ip=self.client_ip,
                user_id=self.user_id,
                tier=self.tier,
                status=self.status.value,
                progress=self.progress,
                message=prog.message,
                output_path=self.output_path,
                artifact_url=prog.artifact_url,
                error=prog.error,
                diagnostic_error=self.diagnostic_error,
                metadata=prog.metadata,
                generation_id=self.generation_id,
                tombstone_until=self.tombstone_until,
                created_at=self.created_at,
                started_at=self.started_at,
                completed_at=self.completed_at,
            )

    async def sync_db(self) -> None:
        db = get_db_manager()
        if not db.is_initialized:
            return
        prog = self.to_progress()
        try:
            await self._upsert_db_row(prog)
        except Exception as exc:
            logger.error(f"DB job state sync failed for {self.job_id}: {exc}")
            raise

    async def flush_dispatch(self) -> None:
        task = self._dispatch_task
        if task is not None and not task.done():
            await task
        if self._dispatch_queue:
            await self._drain_dispatch()

    async def _drain_dispatch(self) -> None:
        redis = get_redis_manager()
        while self._dispatch_queue:
            payload, source, event_type, progress, status_val, message, is_db_sync = self._dispatch_queue.popleft()
            if redis.connected:
                try:
                    await redis.set_val(f"job:state:{self.job_id}", payload, ex=3600)
                except Exception as exc:
                    logger.debug(f"Redis job state update skipped for {self.job_id}: {exc}")
                await self._emit_sse_update(source, event_type, progress, status_val, message)
            if is_db_sync and get_db_manager().is_initialized:
                try:
                    await self.sync_db()
                except Exception as exc:
                    logger.debug(f"DB lifecycle sync skipped for {self.job_id}: {exc}")

    def _signal(self) -> None:
        current_loop = None
        try:
            current_loop = asyncio.get_running_loop()
        except RuntimeError:
            current_loop = None

        if current_loop and self._loop and current_loop is self._loop:
            self._event.set()
        elif self._loop and self._loop.is_running():
            self._loop.call_soon_threadsafe(self._event.set)
        else:
            self._event.set()

        loop = current_loop or self._loop
        redis = get_redis_manager()
        db_ready = get_db_manager().is_initialized
        if (redis.connected or db_ready) and loop and loop.is_running():
            payload = self.to_progress().model_dump_json()
            is_lifecycle = self.status in (
                JobStatus.QUEUED,
                JobStatus.LEASING,
                JobStatus.COMMITTING,
                JobStatus.COMPLETE,
                JobStatus.CANCELED,
                JobStatus.FAILED,
                JobStatus.TIMEOUT,
            )
            is_db_sync = self.status in (
                JobStatus.QUEUED,
                JobStatus.COMPLETE,
                JobStatus.CANCELED,
                JobStatus.FAILED,
                JobStatus.TIMEOUT,
            )
            source = "lifecycle" if is_lifecycle else "progress"
            event_type = self.status.value if is_lifecycle else "updated"
            item = (payload, source, event_type, self.progress, self.status.value, self.message, is_db_sync)
            if current_loop is loop:
                self._dispatch_queue.append(item)
                if self._dispatch_task is None or self._dispatch_task.done():
                    self._dispatch_task = loop.create_task(self._drain_dispatch())
            else:
                def _enqueue_and_start() -> None:
                    self._dispatch_queue.append(item)
                    if self._dispatch_task is None or self._dispatch_task.done():
                        self._dispatch_task = loop.create_task(self._drain_dispatch())
                loop.call_soon_threadsafe(_enqueue_and_start)

    def to_dict(self) -> dict[str, str | int | float | dict | None]:
        safe_meta: dict = {}
        match self.metadata:
            case dict() as meta_dict:
                for k, v in meta_dict.items():
                    if k == "resource_permit":
                        continue
                    match v:
                        case str() | int() | float() | bool() | list() | dict() | None:
                            safe_meta[k] = v
                        case _:
                            safe_meta[k] = str(v)
            case _:
                pass
        return {
            "job_id": self.job_id,
            "service_type": self.service_type,
            "workload_type": self.workload_type,
            "status": self.status.value,
            "progress": self.progress,
            "message": self.message,
            "client_ip": self.client_ip,
            "user_id": self.user_id,
            "tier": self.tier,
            "output_path": self.output_path,
            "error": self.error,
            "diagnostic_error": self.diagnostic_error,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "completed_at": self.completed_at,
            "metadata": safe_meta or None,
            "tombstone_until": self.tombstone_until,
            "generation_id": self.generation_id,
            "saved_at": time.time(),
        }

    @classmethod
    def from_dict(cls, data: dict[str, str | int | float | dict | None]) -> JobRecord:
        raw_meta = data.get("metadata")
        tier_raw = data.get("tier")
        tier_val = str(tier_raw) if tier_raw else ""
        if not tier_val:
            match raw_meta:
                case dict() as m:
                    tier_val = str(m.get("tier", ""))
                case _:
                    tier_val = ""
        job = cls(
            job_id=str(data.get("job_id", "")),
            service_type=str(data.get("service_type", "unknown")),
            client_ip=str(data.get("client_ip", "127.0.0.1")),
            user_id=str(data["user_id"]) if data.get("user_id") else None,
            tier=tier_val or None,
            workload_type=str(data.get("workload_type", "io") or "io"),
        )
        status_str = str(data.get("status", "received"))
        try:
            job.status = JobStatus(status_str)
        except ValueError:
            job.status = JobStatus.FAILED
        job.progress = int(data.get("progress", 0))
        job.message = str(data.get("message", ""))
        job.output_path = str(data["output_path"]) if data.get("output_path") else None
        job.error = str(data["error"]) if data.get("error") else None
        job.diagnostic_error = str(data["diagnostic_error"]) if data.get("diagnostic_error") else None
        if data.get("created_at"):
            job.created_at = float(data["created_at"])
        if data.get("started_at"):
            job.started_at = float(data["started_at"])
        if data.get("completed_at"):
            job.completed_at = float(data["completed_at"])
        match raw_meta:
            case dict() as meta_dict:
                job.metadata = dict(meta_dict)
                if job.tier and "tier" not in job.metadata:
                    job.metadata["tier"] = job.tier
            case _:
                job.metadata = {"tier": job.tier} if job.tier else None
        job.tombstone_until = float(data["tombstone_until"]) if data.get("tombstone_until") else None
        job.generation_id = int(data.get("generation_id", 0))
        return job

    def to_progress(self) -> JobProgress:
        tpl = Settings.JOB_ARTIFACT_URL_TEMPLATE
        artifact_url = tpl.format(job_id=self.job_id) if (self.status == JobStatus.COMPLETE and tpl) else None
        raw_meta: Optional[dict] = None
        if self.metadata:
            filtered: dict = {}
            for k, v in self.metadata.items():
                if k == "resource_permit":
                    continue
                match v:
                    case str() | int() | float() | bool() | list() | dict() | None:
                        filtered[k] = v
                    case _:
                        filtered[k] = str(v)
            raw_meta = filtered or None
        safe_meta = sanitize_client_path(raw_meta) if raw_meta else None
        if safe_meta and "logs" in safe_meta:
            match safe_meta["logs"]:
                case list() as log_items if len(log_items) > 30:
                    safe_meta["logs"] = log_items[-30:]
                case _:
                    pass
        return JobProgress(
            job_id=self.job_id,
            status=self.status,
            progress=self.progress,
            message=sanitize_client_path(self.message),
            user_id=self.user_id,
            artifact_url=artifact_url,
            error=sanitize_client_path(self.error),
            metadata=safe_meta,
            tombstone_until=self.tombstone_until,
            generation_id=self.generation_id,
        )
