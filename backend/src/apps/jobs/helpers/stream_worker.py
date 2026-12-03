from __future__ import annotations
import asyncio
import json
import os
import socket
from typing import Awaitable, Callable, Optional
from src.apps.redis import get_redis_manager
from src.apps.sse import get_sse_manager
from src.config import Settings, setup_logger
from src.helpers import AppError
from src.schema import JobStatus
from .control import JobControl
from .journal import JobRecord
from .jobworker import JobWorker
from .pools import ALL_POOLS

logger = setup_logger(Settings.LOG_DIR / "jobs.log", name="jobs.stream_worker")

JobHandler = Callable[..., Awaitable[str]]
_TIER_PRIORITY: tuple[str, ...] = ("premium", "registered", "guest")


def build_priority_lanes(enabled_pools: list[str] | tuple[str, ...] | set[str]) -> list[str]:
    """Build Redis stream lanes ordered strictly by tier priority across enabled pools."""
    ordered_pools = [p for p in ALL_POOLS if p in enabled_pools]
    lanes: list[str] = []
    for tier in _TIER_PRIORITY:
        for pool in ordered_pools:
            lanes.append(f"jobs:stream:{pool}:{tier}")
    return lanes


class StreamWorkerConsumer:
    """Consumes queued jobs from Redis Streams across enabled isolated pools."""

    def __init__(
        self,
        jobs_registry: dict[str, JobRecord],
        control: JobControl,
        worker: JobWorker,
        handlers: dict[str, JobHandler],
        *,
        group: Optional[str] = None,
        consumer_name: Optional[str] = None,
    ) -> None:
        self._jobs = jobs_registry
        self.control = control
        self.worker = worker
        self._handlers = handlers
        self.group = group or getattr(Settings, "JOB_STREAM_GROUP", "scaffold-workers")
        self.consumer_name = consumer_name or f"{socket.gethostname()}-{os.getpid()}"
        self._in_flight: set[asyncio.Task[None]] = set()
        self._groups_ready: bool = False

    def enabled_lanes(self) -> list[str]:
        enabled = [p for p in ALL_POOLS if self.control.pools.is_enabled(p)]
        return build_priority_lanes(enabled)

    async def ensure_groups(self) -> list[str]:
        redis = get_redis_manager()
        lanes = self.enabled_lanes()
        if not redis.connected:
            return lanes
        for lane in lanes:
            await redis.xgroup_create(lane, self.group, mkstream=True)
        self._groups_ready = True
        return lanes

    async def _poll_next_entry(self, block_ms: Optional[int]) -> Optional[tuple[str, str, dict[str, str]]]:
        redis = get_redis_manager()
        lanes = self.enabled_lanes()
        if not lanes or not redis.connected:
            return None
        if not self._groups_ready:
            await self.ensure_groups()

        # Phase 1: strict priority drain (premium -> registered -> guest)
        for tier in _TIER_PRIORITY:
            tier_lanes = [lane for lane in lanes if lane.endswith(f":{tier}")]
            if not tier_lanes:
                continue
            res = await redis.xreadgroup(
                self.group,
                self.consumer_name,
                {lane: ">" for lane in tier_lanes},
                count=1,
                block_ms=None,
            )
            for stream_name, entries in res:
                if entries:
                    entry_id, fields = entries[0]
                    return stream_name, entry_id, fields

        # Phase 2: idle block across all enabled lanes
        if block_ms is not None and block_ms > 0:
            res = await redis.xreadgroup(
                self.group,
                self.consumer_name,
                {lane: ">" for lane in lanes},
                count=1,
                block_ms=block_ms,
            )
            for stream_name, entries in res:
                if entries:
                    entry_id, fields = entries[0]
                    return stream_name, entry_id, fields
        return None

    async def _finalize_rejected_entry(
        self,
        stream_name: str,
        entry_id: str,
        job_id: str,
        client_ip: str,
        user_id: Optional[str],
        content_hash: Optional[str],
        quota_keys: tuple[str, ...],
        status: JobStatus,
        message: str,
    ) -> None:
        redis = get_redis_manager()
        job = JobRecord(job_id, "stream_job", client_ip, user_id=user_id)
        if status == JobStatus.CANCELED:
            job.cancel(message)
        else:
            job.fail(AppError(message, status_code=500))
        if redis.connected:
            await redis.set_val(f"job:state:{job_id}", job.to_progress().model_dump_json(), ex=3600)
            try:
                event_type = "canceled" if status == JobStatus.CANCELED else "failed"
                await get_sse_manager().publish(
                    "jobs",
                    "lifecycle",
                    event_type,
                    entity_id=job_id,
                    scope=job_id,
                    meta={"progress": job.progress, "status": status.value, "message": job.message[:200]},
                )
            except Exception:
                pass
            if content_hash:
                await redis.release_dedup(f"job:dedup:{content_hash}", job_id)
            if quota_keys and hasattr(redis, "release_concurrency_quota"):
                await redis.release_concurrency_quota(quota_keys)
            await redis.xack(stream_name, self.group, entry_id)

    async def _execute_entry(self, stream_name: str, entry_id: str, fields: dict[str, str]) -> None:
        redis = get_redis_manager()
        job_id = fields.get("job_id", "").strip()
        service_type = fields.get("service_type", "").strip()
        client_ip = fields.get("client_ip", "127.0.0.1").strip() or "127.0.0.1"
        user_id = fields.get("user_id") or None
        tier = fields.get("tier") or None
        workload_type = fields.get("workload_type") or None
        content_hash = fields.get("content_hash") or None
        target = fields.get("target") or None
        timeout = float(fields.get("timeout", "30.0") or 30.0)
        raw_params = fields.get("params_json", "")
        params = json.loads(raw_params) if raw_params else {}
        raw_qkeys = fields.get("quota_keys_json", "")
        quota_keys: tuple[str, ...] = tuple(json.loads(raw_qkeys)) if raw_qkeys else ()

        if not job_id or not service_type:
            if redis.connected:
                await redis.xack(stream_name, self.group, entry_id)
            return

        if redis.connected and await redis.exists_key(f"job:cancel:{job_id}"):
            await self._finalize_rejected_entry(
                stream_name, entry_id, job_id, client_ip, user_id, content_hash, quota_keys,
                JobStatus.CANCELED, "user_requested",
            )
            return

        handler = self._handlers.get(service_type)
        if handler is None:
            await self._finalize_rejected_entry(
                stream_name, entry_id, job_id, client_ip, user_id, content_hash, quota_keys,
                JobStatus.FAILED, f"No job handler registered for service '{service_type}'",
            )
            return

        job = JobRecord(job_id, service_type, client_ip, user_id=user_id, tier=tier)
        if target is not None:
            if job.metadata is None:
                job.metadata = {}
            job.metadata["target"] = target
        self._jobs[job_id] = job
        async with self.control.lock:
            self.control.record_active_job(client_ip, content_hash, job_id, user_id=user_id)
            if quota_keys:
                self.control._redis_quota_keys[job_id] = quota_keys

        kwargs: dict = {}
        if target is not None:
            kwargs["target"] = target
        if params:
            kwargs["params"] = params

        try:
            await self.worker.execute_job(
                job,
                handler,
                (),
                kwargs,
                content_hash=content_hash,
                workload_type=workload_type,
                timeout=timeout,
            )
        finally:
            if redis.connected:
                try:
                    await redis.xack(stream_name, self.group, entry_id)
                except Exception as exc:
                    logger.warning(f"[{job_id}] xack failed for {stream_name}/{entry_id}: {exc}")

    async def process_once(self, *, block_ms: Optional[int] = None, wait: bool = True) -> int:
        entry = await self._poll_next_entry(block_ms=block_ms)
        if entry is None:
            return 0
        stream_name, entry_id, fields = entry
        if wait:
            await self._execute_entry(stream_name, entry_id, fields)
            return 1

        task = asyncio.create_task(self._execute_entry(stream_name, entry_id, fields))
        self._in_flight.add(task)
        task.add_done_callback(self._in_flight.discard)
        return 1

    async def reclaim_stale(self, min_idle_time_ms: Optional[int] = None) -> int:
        redis = get_redis_manager()
        if not redis.connected:
            return 0
        idle_ms = min_idle_time_ms or int(getattr(Settings, "JOB_STREAM_RECLAIM_IDLE_MS", 60000))
        reclaimed = 0
        for lane in self.enabled_lanes():
            entries = await redis.xautoclaim(lane, self.group, self.consumer_name, idle_ms, count=5)
            for entry_id, fields in entries:
                await self._execute_entry(lane, entry_id, fields)
                reclaimed += 1
        return reclaimed

    async def run_forever(self, stop_event: Optional[asyncio.Event] = None) -> None:
        await self.ensure_groups()
        block_ms = int(getattr(Settings, "JOB_STREAM_BLOCK_MS", 500))
        reclaim_counter = 0
        while stop_event is None or not stop_event.is_set():
            try:
                processed = await self.process_once(block_ms=block_ms, wait=False)
                reclaim_counter += 1
                if reclaim_counter >= 20:
                    reclaim_counter = 0
                    await self.reclaim_stale()
                if processed == 0:
                    await asyncio.sleep(0.01)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.error(f"StreamWorkerConsumer loop error: {exc}", exc_info=True)
                await asyncio.sleep(0.25)

        if self._in_flight:
            logger.info(f"Draining {len(self._in_flight)} in-flight stream worker task(s)...")
            await asyncio.gather(*list(self._in_flight), return_exceptions=True)
