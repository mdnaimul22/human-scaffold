from __future__ import annotations
import asyncio
import json
import time
from typing import Awaitable, Callable, Optional
from pydantic import JsonValue, ValidationError as PydanticValidationError
from src.config import Settings, ensure_dir, setup_logger
from src.db import JobRepository, get_db_manager
from src.helpers import NotFoundError, PermissionDeniedError, ValidationError, get_now_iso
from src.schema import JobCancelResult, JobCancelSignal, JobProgress, JobStatus, WorkerHeartbeat
from src.apps.redis import get_redis_manager
from src.apps.sse import get_sse_manager
from src.apps.system import SystemManager, get_system_manager
from .helpers import (
    JobControl,
    JobRecord,
    JobResults,
    JobRunner,
    JobSubmission,
    JobWorker,
    LiveMonitor,
    StreamWorkerConsumer,
    kill_stale_tree_async,
    sanitize_client_error,
)

logger = setup_logger(Settings.LOG_DIR / "jobs.log", name="jobs.manager")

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

    def __init__(self, system_manager: Optional[SystemManager] = None) -> None:
        self._jobs: dict[str, JobRecord] = {}
        self._handlers: dict[str, Callable[..., Awaitable[str]]] = {}
        sm = system_manager or get_system_manager()
        self.control = JobControl(sm)
        self.runner = JobRunner()
        self.results = JobResults(self._jobs)
        self.worker = JobWorker(self.control, self.runner, self.results)
        self.submission = JobSubmission(self._jobs, self.control)
        self.stream_worker = StreamWorkerConsumer(self._jobs, self.control, self.worker, self._handlers)
        self.monitor = LiveMonitor(self._jobs, self.control)
        self.monitor.set_cancel_handler(self._handle_cancel_signal)

    def _register_sse_sources(self) -> None:
        sse = get_sse_manager()
        if not sse.list_sources("jobs").get("jobs"):
            sse.load_channels_file()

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

    async def start(self) -> None:
        ensure_dir(Settings.JOB_ARTIFACTS_DIR)
        self._register_sse_sources()
        self.monitor.start()
        logger.info("JobManager started")

    async def shutdown(self) -> None:
        for job in list(self._jobs.values()):
            if not job.is_terminal:
                job.fail("ServerShutdown: Job interrupted by server shutdown.")
        await asyncio.gather(
            *(j.flush_dispatch() for j in list(self._jobs.values())),
            return_exceptions=True,
        )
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

    async def submit(
        self,
        job_id: str,
        service_type: str,
        client_ip: str,
        *,
        workload_type: Optional[str] = None,
        user_id: Optional[str] = None,
        content_hash: Optional[str] = None,
        target: Optional[str] = None,
        params: Optional[dict[str, JsonValue]] = None,
        tier: Optional[str] = None,
        timeout: float = 30.0,
    ) -> JobRecord:
        return await self.submission.submit(
            job_id,
            service_type,
            client_ip,
            workload_type=workload_type,
            user_id=user_id,
            content_hash=content_hash,
            target=target,
            params=params,
            tier=tier,
            timeout=timeout,
        )

    def get(self, job_id: str) -> Optional[JobRecord]:
        return self.results.get(job_id)

    def active_count(self) -> int:
        return self.results.active_count()

    def get_pool_stats(self) -> dict[str, dict[str, int | bool | str]]:
        return self.control.pools.snapshot()

    async def list_workers(self) -> list[WorkerHeartbeat]:
        redis = get_redis_manager()
        if not redis.connected:
            return []
        now = time.time()
        await redis.zremrangebyscore("workers:nodes", "-inf", now)
        node_ids = await redis.zrangebyscore("workers:nodes", now, "+inf")
        if not node_ids:
            return []
        raw_items = await redis.mget(*(f"worker:node:{nid}" for nid in node_ids))
        workers: list[WorkerHeartbeat] = []
        for nid, raw in zip(node_ids, raw_items):
            if raw is None:
                continue
            try:
                workers.append(WorkerHeartbeat.model_validate_json(raw))
            except PydanticValidationError as exc:
                logger.warning(f"Dropped malformed worker heartbeat for '{nid}': {exc}")
        return workers

    async def cluster_active_count(self) -> int:
        workers = await self.list_workers()
        return sum(w.active_jobs for w in workers)

    async def cluster_pool_stats(self) -> dict[str, dict[str, int | bool | str]]:
        workers = await self.list_workers()
        if not workers:
            base = self.get_pool_stats()
            return {
                name: {
                    "pool": name,
                    "enabled": False,
                    "active": 0,
                    "queued": 0,
                    "max_concurrent": 0,
                    "max_queue_depth": int(stats.get("max_queue_depth", 0)),
                    "completed": 0,
                    "failed": 0,
                    "rejected": 0,
                }
                for name, stats in base.items()
            }
        agg: dict[str, dict[str, int | bool | str]] = {}
        for worker in workers:
            for pool_name, raw_stat in worker.pool_stats.items():
                entry = agg.get(pool_name)
                if entry is None:
                    entry = {
                        "pool": pool_name,
                        "enabled": False,
                        "active": 0,
                        "queued": 0,
                        "max_concurrent": 0,
                        "max_queue_depth": 0,
                        "completed": 0,
                        "failed": 0,
                        "rejected": 0,
                    }
                    agg[pool_name] = entry
                if bool(raw_stat.get("enabled", False)):
                    entry["enabled"] = True
                    entry["max_concurrent"] = int(entry["max_concurrent"]) + int(raw_stat.get("max_concurrent", 0))
                    entry["max_queue_depth"] = max(int(entry["max_queue_depth"]), int(raw_stat.get("max_queue_depth", 0)))
                for field_name in ("active", "queued", "completed", "failed", "rejected"):
                    entry[field_name] = int(entry[field_name]) + int(raw_stat.get(field_name, 0))
        redis = get_redis_manager()
        if redis.connected:
            for pool_name, entry in agg.items():
                queued_total = 0
                for tier_name in ("premium", "registered", "guest"):
                    queued_total += await redis.xlen(f"jobs:stream:{pool_name}:{tier_name}")
                entry["queued"] = queued_total
        return agg

    async def _read_db_job_progress(self, job_id: str) -> Optional[JobProgress]:
        db = get_db_manager()
        if not db.is_initialized:
            return None
        try:
            async with db.read_session_scope() as session:
                row = await JobRepository(session).get_job(job_id)
                return JobRepository.to_progress(row) if row is not None else None
        except Exception as exc:
            logger.warning(f"DB job lookup failed for '{job_id}': {exc}")
            return None

    def _parse_redis_state(self, raw_state: str) -> Optional[JobProgress]:
        try:
            parsed = json.loads(raw_state)
            progress = JobProgress.model_validate(parsed)
        except (json.JSONDecodeError, ValueError):
            return None
        if not progress.user_id and type(parsed) is dict:
            meta = parsed.get("metadata")
            raw_owner = parsed.get("user_id") or (meta.get("user_id") if type(meta) is dict else None)
            if raw_owner:
                progress.user_id = str(raw_owner)
        return progress

    async def get_progress(self, job_id: str) -> Optional[JobProgress]:
        clean_id = job_id.strip()
        if not clean_id:
            return None
        job = self._jobs.get(clean_id)
        if job is not None:
            return job.to_progress()
        redis = get_redis_manager()
        if redis.connected:
            raw_state = await redis.get(f"job:state:{clean_id}")
            if raw_state is not None:
                parsed = self._parse_redis_state(raw_state)
                if parsed is not None:
                    return parsed
        return await self._read_db_job_progress(clean_id)

    async def _read_redis_job_state(
        self, job_id: str
    ) -> tuple[Optional[JobStatus], Optional[str], bool]:
        redis = get_redis_manager()
        if redis.connected:
            raw_state = await redis.get(f"job:state:{job_id}")
            if raw_state is not None:
                try:
                    parsed = json.loads(raw_state)
                    status = JobStatus(str(parsed.get("status", "processing")))
                    meta = parsed.get("metadata")
                    raw_owner = parsed.get("user_id") or (meta.get("user_id") if type(meta) is dict else None)
                    return status, (str(raw_owner) if raw_owner else None), True
                except (json.JSONDecodeError, ValueError):
                    return JobStatus.PROCESSING, None, True
        db_prog = await self._read_db_job_progress(job_id)
        if db_prog is not None:
            meta = db_prog.metadata
            owner = db_prog.user_id or (str(meta["user_id"]) if (type(meta) is dict and meta.get("user_id")) else None)
            return db_prog.status, owner, False
        return None, None, False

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
        from_redis = False
        if job is not None:
            current_status: Optional[JobStatus] = job.status
            owner_user_id: Optional[str] = job.user_id
        else:
            current_status, owner_user_id, from_redis = await self._read_redis_job_state(clean_id)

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
            await job.flush_dispatch()
        else:
            if from_redis and redis.connected and current_status in (JobStatus.RECEIVED, JobStatus.QUEUED):
                msg = "Job canceled by user" if clean_reason == "user_requested" else f"Job canceled: {clean_reason}"
                canceled_prog = JobProgress(
                    job_id=clean_id,
                    status=JobStatus.CANCELED,
                    progress=0,
                    message=msg,
                    user_id=owner_user_id,
                    error=msg,
                )
                await redis.set_val(f"job:state:{clean_id}", canceled_prog.model_dump_json(), ex=3600)
            if not from_redis and get_db_manager().is_initialized:
                async with get_db_manager().session_scope() as session:
                    await JobRepository(session).mark_canceled(clean_id, clean_reason)

        return JobCancelResult(
            job_id=clean_id,
            status=JobStatus.CANCELED,
            canceled=True,
            already_terminal=False,
            reason=clean_reason,
        )

    @classmethod
    def get_instance(cls) -> JobManager:
        if cls._singleton is None:
            cls._singleton = cls()
        return cls._singleton

    @classmethod
    def reset_instance(cls) -> None:
        cls._singleton = None

def get_job_manager() -> JobManager:
    return JobManager.get_instance()

__all__ = [
    "JobManager",
    "JobRecord",
    "get_job_manager",
    "sanitize_client_error",
]
