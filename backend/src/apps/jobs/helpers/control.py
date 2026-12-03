from __future__ import annotations
import asyncio
import shutil
import time
from collections import defaultdict
from types import TracebackType
from typing import Optional
from src.config import Settings, setup_logger, exists, get_abs_path
from src.helpers import AppError, ExternalServiceError, RateLimitError
from src.apps.redis import get_redis_manager
from src.apps.system import ResourceLease, ResourcePermit, SystemManager, UserTier
from .pools import WorkerPoolRegistry, WorkerPoolState

logger = setup_logger(Settings.LOG_DIR / "jobs.log", name="apps.jobs.control")

def _positive_int(value: int | float | str | None, default: int) -> int:
    try:
        val = int(value)
        return val if val > 0 else default
    except (TypeError, ValueError):
        return default

class StateLock:
    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self.generation_id: int = 0

    @property
    def is_locked(self) -> bool:
        return self._lock.locked()

    async def __aenter__(self) -> int:
        await self._lock.acquire()
        self.generation_id += 1
        return self.generation_id

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self._lock.release()

class JobControl:
    def __init__(self, system_manager: SystemManager) -> None:
        if system_manager is None:
            raise ExternalServiceError("system", "SystemManager is strictly required and cannot be None")
        self.lock = asyncio.Lock()
        self.state_lock = StateLock()
        self.system_manager = system_manager
        self._workload_sems: dict[str, asyncio.Semaphore] = {
            "io": asyncio.Semaphore(_positive_int(Settings.MAX_CONCURRENT_IO, 10)),
            "compute": asyncio.Semaphore(_positive_int(Settings.MAX_CONCURRENT_COMPUTE, 2)),
            "light": asyncio.Semaphore(_positive_int(Settings.MAX_CONCURRENT_LIGHT, 4)),
            "background": asyncio.Semaphore(_positive_int(Settings.MAX_CONCURRENT_BACKGROUND, 4)),
        }
        self.global_sem = asyncio.Semaphore(_positive_int(Settings.MAX_QUEUE_DEPTH, 35))
        self.ip_active: dict[str, int] = defaultdict(int)
        self.user_active: dict[str, int] = defaultdict(int)
        self.dedup_index: dict[str, str] = {}
        self._governor_leases: dict[str, ResourceLease] = {}
        self._active_tokens: dict[str, float] = {}
        self._active_tasks: dict[str, asyncio.Task[None]] = {}
        self._active_pids: dict[str, list[tuple[int, list[str]]]] = {}
        self._redis_quota_keys: dict[str, tuple[str, ...]] = {}
        self.pools = WorkerPoolRegistry(system_manager=system_manager)

    def resolve_pool(self, workload_type: Optional[str]) -> str:
        return self.pools.resolve_pool(workload_type)

    def pool_slot(self, workload_type: Optional[str]):
        return self.pools.acquire_slot(workload_type)

    def register_task(self, job_id: str, task: asyncio.Task[None]) -> None:
        self._active_tasks[job_id] = task

    def unregister_task(self, job_id: str) -> None:
        self._active_tasks.pop(job_id, None)

    def get_task(self, job_id: str) -> Optional[asyncio.Task[None]]:
        return self._active_tasks.get(job_id)

    def register_pid(self, job_id: str, pid: int, cmd: list[str]) -> None:
        entries = self._active_pids.setdefault(job_id, [])
        if not any(existing_pid == pid for existing_pid, _ in entries):
            entries.append((pid, list(cmd)))

    def unregister_pid(self, job_id: str, pid: int) -> None:
        entries = self._active_pids.get(job_id)
        if entries is None:
            return
        remaining = [(p, c) for p, c in entries if p != pid]
        if remaining:
            self._active_pids[job_id] = remaining
        else:
            self._active_pids.pop(job_id, None)

    def pop_pids(self, job_id: str) -> list[tuple[int, list[str]]]:
        return self._active_pids.pop(job_id, [])

    @property
    def active_tokens(self) -> int:
        return len(self._active_tokens)

    def get_workload_semaphore(self, workload_type: str) -> asyncio.Semaphore:
        key = workload_type.strip().lower()
        sem = self._workload_sems.get(key)
        if sem is None:
            sem = asyncio.Semaphore(_positive_int(Settings.MAX_CONCURRENT_JOBS, 20))
            self._workload_sems[key] = sem
        return sem

    async def acquire_resource_permit(
        self,
        workload_type: str,
        job_id: str,
        user_tier: UserTier = UserTier.GUEST,
        timeout: float = 3.0,
    ) -> Optional[ResourcePermit]:
        try:
            permit = await self.system_manager.acquire_resource_permit(
                workload_type=workload_type,
                job_id=job_id,
                user_tier=user_tier,
                timeout=timeout,
            )
            async with self.lock:
                self._active_tokens[job_id] = time.time()
                if permit.lease is not None:
                    self._governor_leases[job_id] = permit.lease
            return permit
        except (asyncio.TimeoutError, AppError) as e:
            logger.warning(f"Resource permit acquisition rejected for {job_id} ({workload_type}): {e}")
            return None
        except Exception as e:
            logger.error(f"Resource permit acquisition failed for {job_id} ({workload_type}): {e}")
            return None

    async def acquire_resource_token(
        self,
        workload_type: str,
        job_id: str,
        user_tier: UserTier = UserTier.GUEST,
        timeout: float = 3.0,
    ) -> Optional[ResourceLease]:
        try:
            lease = await self.system_manager.acquire_permit(
                workload_type=workload_type,
                job_id=job_id,
                user_tier=user_tier,
                timeout=timeout,
            )
            async with self.lock:
                self._active_tokens[job_id] = time.time()
                self._governor_leases[job_id] = lease
            return lease
        except (asyncio.TimeoutError, AppError) as e:
            logger.warning(f"Governor permit acquisition rejected for {job_id} ({workload_type}): {e}")
            return None
        except Exception as e:
            logger.error(f"Resource token acquisition failed for {job_id} ({workload_type}): {e}")
            return None

    async def release_resource_token(self, job_id: str) -> None:
        lease: Optional[ResourceLease] = None
        async with self.lock:
            self._active_tokens.pop(job_id, None)
            lease = self._governor_leases.pop(job_id, None)
        if lease is not None:
            try:
                self.system_manager.release_permit(lease)
            except Exception as e:
                logger.debug(f"Governor release bypassed for {job_id}: {e}")

    async def renew_active_tokens(self, job_ids: set[str], ttl: float = 300.0) -> int:
        if not job_ids:
            return 0
        now = time.time()
        renewed = 0
        async with self.lock:
            for jid in job_ids:
                if jid in self._active_tokens:
                    self._active_tokens[jid] = now
                    lease = self._governor_leases.get(jid)
                    if lease is not None and not lease.released:
                        lease.expires_at = max(lease.expires_at, now + ttl)
                    renewed += 1
        return renewed

    async def reap_expired_tokens(self, ttl: float = 300.0) -> list[str]:
        now = time.time()
        reaped: list[str] = []
        leases_to_release: list[ResourceLease] = []
        async with self.lock:
            for jid, leased_at in list(self._active_tokens.items()):
                if now - leased_at > ttl:
                    reaped.append(jid)
                    self._active_tokens.pop(jid, None)
                    lease = self._governor_leases.pop(jid, None)
                    if lease is not None:
                        leases_to_release.append(lease)
        for l in leases_to_release:
            try:
                self.system_manager.release_permit(l)
            except Exception as e:
                logger.debug(f"Governor permit reap release: {e}")
        try:
            self.system_manager.reap_expired_leases()
        except Exception as e:
            logger.debug(f"Governor reap error: {e}")
        return reaped

    def _resolve_tier_limit(self, tier: Optional[str]) -> int:
        ip_limit = Settings.MAX_ACTIVE_JOBS_PER_IP
        base_user_limit = Settings.MAX_USER_CONCURRENT_JOBS
        clean_tier = (tier or "").lower().strip()
        if clean_tier == "registered":
            return max(10, base_user_limit)
        if clean_tier == "premium":
            return max(25, base_user_limit * 2)
        return max(10, ip_limit)

    def check_capacity(
        self,
        client_ip: str,
        user_id: Optional[str] = None,
        tier: Optional[str] = None,
        workload_type: Optional[str] = None,
    ) -> None:
        ip_limit = Settings.MAX_ACTIVE_JOBS_PER_IP
        if self.ip_active[client_ip] >= ip_limit:
            raise RateLimitError(f"Too many active jobs for IP ({ip_limit} max)")
        limit = self._resolve_tier_limit(tier)
        if user_id:
            if self.user_active[user_id] >= limit:
                raise RateLimitError(f"Too many active jobs ({limit} max for {tier or 'registered'})")
        else:
            if self.ip_active[client_ip] >= limit:
                raise RateLimitError(f"Too many active jobs ({limit} max for guest)")
        if workload_type is not None:
            self.pools.check_pool_capacity(workload_type)
        elif not self.global_sem._value:
            raise RateLimitError(f"Queue full ({Settings.MAX_QUEUE_DEPTH} max). Try later.")
        temp_path = Settings.JOB_ARTIFACTS_DIR if exists(Settings.JOB_ARTIFACTS_DIR) else Settings.RAW_TEMP_DIR
        if exists(temp_path):
            temp_abs = get_abs_path(temp_path)
            free_gb = shutil.disk_usage(temp_abs).free / (1024 ** 3)
            if free_gb < 2.0:
                raise AppError(f"Low disk space: {free_gb:.1f} GB free", status_code=503)

    async def acquire_distributed_quota(
        self,
        job_id: str,
        client_ip: str,
        user_id: Optional[str] = None,
        tier: Optional[str] = None,
    ) -> None:
        redis = get_redis_manager()
        if not redis.connected or not hasattr(redis, "acquire_concurrency_quota"):
            return
        ip_limit = Settings.MAX_ACTIVE_JOBS_PER_IP
        keys_list = [f"job:quota:ip:{client_ip}"]
        limits_list = [ip_limit]
        if user_id:
            user_limit = self._resolve_tier_limit(tier)
            keys_list.append(f"job:quota:user:{user_id}")
            limits_list.append(user_limit)
        keys = tuple(keys_list)
        limits = tuple(limits_list)
        ttl = max(300, int(Settings.JOB_MAX_RUNTIME) + 60)
        allowed, rejected_idx = await redis.acquire_concurrency_quota(keys, limits, ttl=ttl)
        if not allowed:
            if rejected_idx == 1:
                raise RateLimitError(f"Too many active jobs for IP ({ip_limit} max)")
            raise RateLimitError(f"Too many active jobs ({limits[-1]} max for {tier or 'registered'})")
        self._redis_quota_keys[job_id] = keys

    async def release_distributed_quota(self, job_id: str) -> None:
        keys = self._redis_quota_keys.pop(job_id, None)
        if not keys:
            return
        redis = get_redis_manager()
        if redis.connected and hasattr(redis, "release_concurrency_quota"):
            try:
                await redis.release_concurrency_quota(keys)
            except Exception as exc:
                logger.warning(f"Failed to release Redis quota for {job_id}: {exc}")

    def record_active_job(
        self,
        client_ip: str,
        content_hash: Optional[str],
        job_id: str,
        user_id: Optional[str] = None,
    ) -> None:
        self.ip_active[client_ip] += 1
        if user_id:
            self.user_active[user_id] += 1
        if content_hash:
            self.dedup_index[content_hash] = job_id

    async def register_submission(
        self,
        client_ip: str,
        content_hash: Optional[str],
        job_id: str,
        user_id: Optional[str] = None,
    ) -> None:
        async with self.lock:
            self.record_active_job(client_ip, content_hash, job_id, user_id=user_id)

    async def release_job(
        self,
        client_ip: str,
        content_hash: Optional[str],
        job_id: Optional[str] = None,
        user_id: Optional[str] = None,
    ) -> None:
        async with self.lock:
            self.ip_active[client_ip] = max(0, self.ip_active[client_ip] - 1)
            if user_id:
                self.user_active[user_id] = max(0, self.user_active[user_id] - 1)
            if content_hash:
                current_owner = self.dedup_index.get(content_hash)
                if job_id is None or current_owner == job_id:
                    self.dedup_index.pop(content_hash, None)
                redis = get_redis_manager()
                if redis.connected:
                    if job_id:
                        await redis.release_dedup(f"job:dedup:{content_hash}", job_id)
                    else:
                        await redis.delete(f"job:dedup:{content_hash}")
        if job_id:
            await self.release_distributed_quota(job_id)
            await self.release_resource_token(job_id)
