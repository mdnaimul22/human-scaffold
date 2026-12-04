from __future__ import annotations
import asyncio
from collections import deque
import json
import os
import socket
import time
from typing import Awaitable, Callable, Optional
from sqlalchemy.exc import SQLAlchemyError
from src.apps.redis import get_redis_manager
from src.apps.sse import get_sse_manager
from src.config import Settings, setup_logger
from src.helpers import AppError, ExternalServiceError
from src.schema import JobStatus, WorkerHeartbeat
from .control import JobControl
from .journal import JobRecord
from .jobworker import JobWorker, PermitBusyError
from .pools import ALL_POOLS, POOL_LIGHT

logger = setup_logger(Settings.LOG_DIR / "jobs.log", name="jobs.stream_worker")

JobHandler = Callable[..., Awaitable[str]]
_TIER_PRIORITY: tuple[str, ...] = ("premium", "registered", "guest")
_WFQ_CYCLE: tuple[str, ...] = (
    "premium",
    "premium",
    "premium",
    "registered",
    "premium",
    "registered",
    "premium",
    "guest",
    "registered",
    "premium",
)


def build_priority_lanes(enabled_pools: list[str] | tuple[str, ...] | set[str]) -> list[str]:
    """Build Redis stream lanes ordered strictly by tier priority across enabled pools."""
    ordered_pools = [p for p in ALL_POOLS if p in enabled_pools]
    lanes: list[str] = []
    for tier in _TIER_PRIORITY:
        for pool in ordered_pools:
            lanes.append(f"jobs:stream:{pool}:{tier}")
    return lanes


def _pool_lane(stream_name: str) -> str:
    parts = stream_name.split(":")
    if len(parts) >= 4 and parts[2] in ALL_POOLS:
        return parts[2]
    return POOL_LIGHT


def _wfq_tiers(cursor: int) -> tuple[str, ...]:
    primary = _WFQ_CYCLE[cursor % len(_WFQ_CYCLE)]
    return (primary,) + tuple(t for t in _TIER_PRIORITY if t != primary)


class StreamWorkerConsumer:
    """Consumes queued jobs from Redis Streams using hardware-gated Pull-Before-Dequeue."""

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
        self.group = group or Settings.JOB_STREAM_GROUP
        self.consumer_name = consumer_name or f"{socket.gethostname()}-{os.getpid()}"
        self._in_flight: set[asyncio.Task[None]] = set()
        self._pool_in_flight: dict[str, int] = {p: 0 for p in ALL_POOLS}
        self._active_entries: dict[tuple[str, str], tuple[str, str, Optional[str]]] = {}
        self._prefetched: deque[tuple[str, str, dict[str, str]]] = deque()
        self._groups_ready: bool = False
        self._wfq_cursor: int = 0
        self._pool_cursor: int = 0
        self._slot_freed: Optional[asyncio.Event] = None

    def _slot_event(self) -> asyncio.Event:
        if self._slot_freed is None:
            self._slot_freed = asyncio.Event()
        return self._slot_freed

    def enabled_lanes(self) -> list[str]:
        enabled = [p for p in ALL_POOLS if self.control.pools.is_enabled(p)]
        return build_priority_lanes(enabled)

    def enabled_pools(self) -> list[str]:
        return [p for p in ALL_POOLS if self.control.pools.is_enabled(p)]

    def _has_pool_cap(self, pool_name: str) -> bool:
        if not self.control.pools.is_enabled(pool_name):
            return False
        cap = self.control.system_manager.get_capacity(pool_name)
        return cap > 0 and self._pool_in_flight.get(pool_name, 0) < cap

    def available_lanes(self) -> list[str]:
        ready_pools = {p for p in self.enabled_pools() if self._has_pool_cap(p)}
        if not ready_pools:
            return []
        return build_priority_lanes(ready_pools)

    def _reserve_pool(self, pool_name: str) -> None:
        self._pool_in_flight[pool_name] = self._pool_in_flight.get(pool_name, 0) + 1

    def _release_pool(self, pool_name: str) -> None:
        self._pool_in_flight[pool_name] = max(0, self._pool_in_flight.get(pool_name, 0) - 1)
        if self._slot_freed is not None:
            self._slot_freed.set()

    async def publish_heartbeat(self) -> Optional[WorkerHeartbeat]:
        redis = get_redis_manager()
        if not redis.connected:
            return None
        snap = await self.control.system_manager.get_status_snapshot_async(force_refresh=False)
        active_jobs = sum(1 for j in self._jobs.values() if not j.is_terminal)
        hb = WorkerHeartbeat(
            node_id=self.consumer_name,
            pid=os.getpid(),
            hostname=socket.gethostname(),
            enabled_pools=self.enabled_pools(),
            active_jobs=active_jobs,
            pool_stats=self.control.pools.snapshot(),
            load_level=snap.load_level.value,
            gpu_health=snap.gpu_health.value,
            cpu_percent=round(snap.hardware.cpu.load_percent, 1),
            ram_percent=round(snap.hardware.ram.percent, 1),
            available_ram_mb=snap.budget.available_ram_mb,
            active_leases=snap.ledger.active_leases,
            committed_threads=snap.ledger.committed_threads,
            committed_ram_mb=snap.ledger.committed_ram_mb,
            committed_gpu_sess=snap.ledger.committed_gpu_sessions,
            committed_vram_mb=snap.ledger.committed_vram_mb,
            device_circuits={k: v.state.value for k, v in snap.device_circuits.items()},
            updated_at=time.time(),
        )
        await redis.set_val(f"worker:node:{self.consumer_name}", hb.model_dump_json(), ex=15)
        await redis.zadd("workers:nodes", {self.consumer_name: time.time() + 15.0})
        return hb

    async def deregister_heartbeat(self) -> None:
        redis = get_redis_manager()
        if not redis.connected:
            return
        try:
            await redis.delete(f"worker:node:{self.consumer_name}")
            await redis.zrem("workers:nodes", self.consumer_name)
        except Exception as exc:
            logger.warning(f"Worker heartbeat deregister failed: {exc}")

    async def renew_active_leases(self) -> None:
        entries = list(self._active_entries.items())
        if not entries:
            return
        redis = get_redis_manager()
        by_stream: dict[str, list[str]] = {}
        active_job_ids: set[str] = set()
        for (stream_name, entry_id), (job_id, client_ip, user_id) in entries:
            by_stream.setdefault(stream_name, []).append(entry_id)
            active_job_ids.add(job_id)
            await self.control.renew_distributed_quota(job_id, client_ip=client_ip, user_id=user_id)
        if active_job_ids:
            await self.control.renew_active_tokens(active_job_ids)
        if not redis.connected:
            return
        for stream_name, entry_ids in by_stream.items():
            try:
                await redis.xclaim_renew(stream_name, self.group, self.consumer_name, *entry_ids)
            except Exception as exc:
                logger.debug(f"PEL xclaim_renew skipped for '{stream_name}': {exc}")

    async def _heartbeat_loop(self, stop_event: Optional[asyncio.Event]) -> None:
        while stop_event is None or not stop_event.is_set():
            try:
                await self.publish_heartbeat()
                await self.renew_active_leases()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning(f"Worker heartbeat/lease renew failed: {exc}")
            try:
                if stop_event is not None:
                    await asyncio.wait_for(stop_event.wait(), timeout=5.0)
                    break
                await asyncio.sleep(5.0)
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                break

    async def ensure_groups(self) -> list[str]:
        redis = get_redis_manager()
        lanes = self.enabled_lanes()
        if not redis.connected:
            return lanes
        for lane in lanes:
            await redis.xgroup_create(lane, self.group, mkstream=True)
        self._groups_ready = True
        return lanes

    def _pop_prefetched(self) -> Optional[tuple[str, str, dict[str, str]]]:
        for _ in range(len(self._prefetched)):
            item = self._prefetched.popleft()
            if self._has_pool_cap(_pool_lane(item[0])):
                return item
            self._prefetched.append(item)
        return None

    async def _poll_next_entry(self, block_ms: Optional[int]) -> Optional[tuple[str, str, dict[str, str]]]:
        buffered = self._pop_prefetched()
        if buffered is not None:
            return buffered

        redis = get_redis_manager()
        if not redis.connected:
            return None
        if not self._groups_ready:
            await self.ensure_groups()

        ready_pools = [p for p in self.enabled_pools() if self._has_pool_cap(p)]
        if not ready_pools:
            return None

        tier_order = _wfq_tiers(self._wfq_cursor)
        self._wfq_cursor = (self._wfq_cursor + 1) % len(_WFQ_CYCLE)

        pool_offset = self._pool_cursor % len(ready_pools)
        rotated_pools = ready_pools[pool_offset:] + ready_pools[:pool_offset]
        self._pool_cursor = (self._pool_cursor + 1) % len(ALL_POOLS)

        for tier in tier_order:
            tier_lanes = {f"jobs:stream:{pool_name}:{tier}": ">" for pool_name in rotated_pools}
            res = await redis.xreadgroup(
                self.group,
                self.consumer_name,
                tier_lanes,
                count=1,
                block_ms=None,
            )
            by_stream = {s: entries for s, entries in res if entries}
            if not by_stream:
                continue
            picked: Optional[tuple[str, str, dict[str, str]]] = None
            for pool_name in rotated_pools:
                lane = f"jobs:stream:{pool_name}:{tier}"
                entries = by_stream.get(lane)
                if not entries:
                    continue
                entry_id, fields = entries[0]
                if picked is None:
                    picked = (lane, entry_id, fields)
                else:
                    self._prefetched.append((lane, entry_id, fields))
            if picked is not None:
                return picked

        if block_ms is not None and block_ms > 0:
            lanes = build_priority_lanes(ready_pools)
            eff_block = min(block_ms, 50) if len(ready_pools) < len(self.enabled_pools()) else block_ms
            res = await redis.xreadgroup(
                self.group,
                self.consumer_name,
                {lane: ">" for lane in lanes},
                count=1,
                block_ms=eff_block,
            )
            collected: list[tuple[str, str, dict[str, str]]] = []
            for stream_name, entries in res:
                for entry_id, fields in entries:
                    collected.append((stream_name, entry_id, fields))
            if collected:
                for extra in collected[1:]:
                    self._prefetched.append(extra)
                return collected[0]
        return None

    async def _handle_rejected(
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
            await job.sync_db()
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
            except Exception as sse_exc:
                logger.debug(f"[{job_id}] Rejected SSE emit skipped: {sse_exc}")
            if content_hash:
                await redis.release_dedup(f"job:dedup:{content_hash}", job_id)
            if quota_keys:
                self.control._redis_quota_keys[job_id] = quota_keys
            await self.control.release_distributed_quota(job_id, client_ip=client_ip, user_id=user_id)
            await redis.xack_del(stream_name, self.group, entry_id)

    async def _requeue_transient(
        self,
        stream_name: str,
        entry_id: str,
        fields: dict[str, str],
        job_id: str,
        client_ip: str,
        user_id: Optional[str],
        workload_type: Optional[str],
        content_hash: Optional[str],
        quota_keys: tuple[str, ...],
        reason: str,
    ) -> None:
        redis = get_redis_manager()
        retry_count = int(fields.get("retry_count", "0") or 0)
        if retry_count < Settings.JOB_MAX_RETRIES and redis.connected:
            next_fields = dict(fields)
            next_fields["retry_count"] = str(retry_count + 1)
            delay = min(0.25, 0.05 * (2 ** retry_count))
            await asyncio.sleep(delay)
            retry_job = JobRecord(
                job_id,
                fields.get("service_type", "stream_job") or "stream_job",
                client_ip,
                user_id=user_id,
                tier=fields.get("tier") or None,
                workload_type=workload_type or "io",
            )
            retry_job.status = JobStatus.QUEUED
            retry_job.message = f"Retrying ({retry_count + 1}/{Settings.JOB_MAX_RETRIES}): {reason[:120]}"
            await redis.set_val(f"job:state:{job_id}", retry_job.to_progress().model_dump_json(), ex=3600)
            await redis.xadd(stream_name, next_fields, maxlen=Settings.JOB_STREAM_MAXLEN)
            await redis.xack_del(stream_name, self.group, entry_id)
            return
        await self._handle_rejected(
            stream_name,
            entry_id,
            job_id,
            client_ip,
            user_id,
            content_hash,
            quota_keys,
            JobStatus.FAILED,
            f"Transient {workload_type or 'io'} failure after {Settings.JOB_MAX_RETRIES} retries: {reason[:120]}",
        )

    def _build_stream_job(self, fields: dict[str, str]) -> tuple[JobRecord, dict]:
        job_id = fields.get("job_id", "").strip()
        service_type = fields.get("service_type", "").strip()
        client_ip = fields.get("client_ip", "127.0.0.1").strip() or "127.0.0.1"
        user_id = fields.get("user_id") or None
        tier = fields.get("tier") or None
        workload_type = fields.get("workload_type") or None
        target = fields.get("target") or None
        raw_params = fields.get("params_json", "")
        params = json.loads(raw_params) if raw_params else {}
        job = JobRecord(
            job_id,
            service_type,
            client_ip,
            user_id=user_id,
            tier=tier,
            workload_type=workload_type or "io",
        )
        kwargs: dict = {}
        if target is not None:
            job.metadata = {"target": target}
            kwargs["target"] = target
        if params:
            kwargs["params"] = params
        return job, kwargs

    async def _execute_entry(
        self,
        stream_name: str,
        entry_id: str,
        fields: dict[str, str],
        pre_reserved: bool = False,
    ) -> None:
        pool_name = _pool_lane(stream_name)
        if not pre_reserved:
            self._reserve_pool(pool_name)

        redis = get_redis_manager()
        job_id = fields.get("job_id", "").strip()
        service_type = fields.get("service_type", "").strip()
        client_ip = fields.get("client_ip", "127.0.0.1").strip() or "127.0.0.1"
        user_id = fields.get("user_id") or None
        workload_type = fields.get("workload_type") or None
        content_hash = fields.get("content_hash") or None
        timeout = float(fields.get("timeout", "30.0") or 30.0)
        raw_qkeys = fields.get("quota_keys_json", "")
        quota_keys: tuple[str, ...] = tuple(json.loads(raw_qkeys)) if raw_qkeys else ()

        acked_by_handler = False
        current_task = asyncio.current_task()
        if job_id and current_task is not None:
            self.control.register_task(job_id, current_task)
        try:
            if not job_id or not service_type:
                if redis.connected:
                    await redis.xack_del(stream_name, self.group, entry_id)
                    acked_by_handler = True
                return

            if redis.connected and await redis.exists_key(f"job:cancel:{job_id}"):
                await self._handle_rejected(
                    stream_name, entry_id, job_id, client_ip, user_id, content_hash, quota_keys,
                    JobStatus.CANCELED, "user_requested",
                )
                acked_by_handler = True
                return

            handler = self._handlers.get(service_type)
            if handler is None:
                await self._handle_rejected(
                    stream_name, entry_id, job_id, client_ip, user_id, content_hash, quota_keys,
                    JobStatus.FAILED, f"No job handler registered for service '{service_type}'",
                )
                acked_by_handler = True
                return

            job, kwargs = self._build_stream_job(fields)
            self._jobs[job_id] = job
            if quota_keys:
                async with self.control.lock:
                    self.control._redis_quota_keys[job_id] = quota_keys

            self._active_entries[(stream_name, entry_id)] = (job_id, client_ip, user_id)
            try:
                await self.worker.execute_job(
                    job,
                    handler,
                    (),
                    kwargs,
                    content_hash=content_hash,
                    workload_type=workload_type,
                    timeout=timeout,
                    raise_on_busy=True,
                )
            except (PermitBusyError, ExternalServiceError, ConnectionError, SQLAlchemyError) as exc:
                await self._requeue_transient(
                    stream_name, entry_id, fields, job_id, client_ip, user_id,
                    workload_type, content_hash, quota_keys, str(exc) or type(exc).__name__,
                )
                acked_by_handler = True
        finally:
            if job_id:
                self.control.unregister_task(job_id)
            self._active_entries.pop((stream_name, entry_id), None)
            self._release_pool(pool_name)
            if not acked_by_handler and redis.connected:
                try:
                    await redis.xack_del(stream_name, self.group, entry_id)
                except Exception as exc:
                    logger.warning(f"[{job_id}] xack failed for {stream_name}/{entry_id}: {exc}")

    def _spawn_entry(self, stream_name: str, entry_id: str, fields: dict[str, str]) -> None:
        pool_name = _pool_lane(stream_name)
        self._reserve_pool(pool_name)
        task = asyncio.create_task(self._execute_entry(stream_name, entry_id, fields, pre_reserved=True))
        self._in_flight.add(task)
        task.add_done_callback(self._in_flight.discard)

    async def process_once(self, *, block_ms: Optional[int] = None, wait: bool = True) -> int:
        entry = await self._poll_next_entry(block_ms=block_ms)
        if entry is None:
            return 0
        stream_name, entry_id, fields = entry
        if wait:
            await self._execute_entry(stream_name, entry_id, fields, pre_reserved=False)
            return 1
        self._spawn_entry(stream_name, entry_id, fields)
        return 1

    async def _reclaim_entry(
        self,
        lane: str,
        entry_id: str,
        fields: dict[str, str],
        wait: bool,
    ) -> bool:
        redis = get_redis_manager()
        deliveries = await redis.xpending_count(lane, self.group, entry_id)
        if deliveries > Settings.JOB_MAX_RETRIES + 1:
            job_id = fields.get("job_id", "").strip() or entry_id
            client_ip = fields.get("client_ip", "127.0.0.1").strip() or "127.0.0.1"
            user_id = fields.get("user_id") or None
            content_hash = fields.get("content_hash") or None
            raw_qkeys = fields.get("quota_keys_json", "")
            quota_keys: tuple[str, ...] = tuple(json.loads(raw_qkeys)) if raw_qkeys else ()
            await self._handle_rejected(
                lane,
                entry_id,
                job_id,
                client_ip,
                user_id,
                content_hash,
                quota_keys,
                JobStatus.FAILED,
                f"Exceeded max stream delivery attempts ({Settings.JOB_MAX_RETRIES})",
            )
            return True
        if not self._has_pool_cap(_pool_lane(lane)):
            return False
        if wait:
            await self._execute_entry(lane, entry_id, fields, pre_reserved=False)
        else:
            self._spawn_entry(lane, entry_id, fields)
        return True

    async def reclaim_stale(
        self,
        min_idle_time_ms: Optional[int] = None,
        wait: bool = False,
    ) -> int:
        redis = get_redis_manager()
        if not redis.connected:
            return 0
        idle_ms = min_idle_time_ms or Settings.JOB_STREAM_RECLAIM_IDLE_MS
        reclaimed = 0
        for lane in self.enabled_lanes():
            entries = await redis.xautoclaim(lane, self.group, self.consumer_name, idle_ms, count=5)
            for entry_id, fields in entries:
                if await self._reclaim_entry(lane, entry_id, fields, wait=wait):
                    reclaimed += 1
        return reclaimed

    async def _run_loop_step(self, block_ms: int, reclaim_counter: int) -> int:
        drained = 0
        while drained < 16:
            count = await self.process_once(block_ms=None, wait=False)
            if count == 0:
                break
            drained += count
        if drained == 0:
            drained = await self.process_once(block_ms=block_ms, wait=False)
        next_counter = reclaim_counter + 1
        if next_counter >= 20:
            next_counter = 0
            await self.reclaim_stale(wait=False)
        if drained == 0:
            slot_ev = self._slot_event()
            slot_ev.clear()
            if not any(self._has_pool_cap(p) for p in self.enabled_pools()):
                try:
                    await asyncio.wait_for(slot_ev.wait(), timeout=0.05)
                except asyncio.TimeoutError:
                    pass
            else:
                await asyncio.sleep(0.02)
        return next_counter

    async def run_forever(self, stop_event: Optional[asyncio.Event] = None) -> None:
        await self.ensure_groups()
        await self.publish_heartbeat()
        hb_task = asyncio.create_task(self._heartbeat_loop(stop_event))
        block_ms = Settings.JOB_STREAM_BLOCK_MS
        reclaim_counter = 0
        try:
            while stop_event is None or not stop_event.is_set():
                try:
                    reclaim_counter = await self._run_loop_step(block_ms, reclaim_counter)
                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    logger.error(f"StreamWorkerConsumer loop error: {exc}", exc_info=True)
                    await asyncio.sleep(0.25)
        finally:
            hb_task.cancel()
            await asyncio.gather(hb_task, return_exceptions=True)
            if self._in_flight:
                logger.info(f"Draining {len(self._in_flight)} in-flight stream worker task(s)...")
                await asyncio.gather(*list(self._in_flight), return_exceptions=True)
            await self.deregister_heartbeat()
