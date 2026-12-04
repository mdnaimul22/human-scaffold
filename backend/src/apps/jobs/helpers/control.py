from __future__ import annotations
import asyncio
import time
from types import TracebackType
from typing import Optional
from src.config import Settings, disk_usage_mb, setup_logger
from src.helpers import AppError, ExternalServiceError, RateLimitError
from src.apps.redis import get_redis_manager
from src.apps.system import ResourceLease, ResourcePermit, SystemManager, UserTier
from .pools import WorkerPoolRegistry, WorkerPoolState

logger = setup_logger(Settings.LOG_DIR / "jobs.log", name="apps.jobs.control")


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
        matched: set[str] = set()
        async with self.lock:
            for jid in job_ids:
                if jid in self._active_tokens:
                    self._active_tokens[jid] = now
                    matched.add(jid)
        if not matched:
            return 0
        sys_renewed = self.system_manager.renew_leases(matched, ttl=ttl)
        return sys_renewed if sys_renewed > 0 else len(matched)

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
        for lease in leases_to_release:
            try:
                self.system_manager.release_permit(lease)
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

    def _quota_keys(
        self,
        client_ip: Optional[str],
        user_id: Optional[str],
    ) -> tuple[str, ...]:
        keys: list[str] = []
        if client_ip:
            keys.append(f"job:quota:ip:{client_ip}")
        if user_id:
            keys.append(f"job:quota:user:{user_id}")
        return tuple(keys)

    def check_capacity(self, workload_type: Optional[str] = None) -> None:
        if workload_type is not None:
            self.pools.check_pool_capacity(workload_type)
        free_mb, _, _ = disk_usage_mb(Settings.JOB_ARTIFACTS_DIR)
        if free_mb < Settings.MIN_FREE_DISK_MB:
            raise AppError(
                f"Low disk space: {free_mb} MB free (minimum required: {Settings.MIN_FREE_DISK_MB} MB)",
                status_code=503,
            )

    async def acquire_distributed_quota(
        self,
        job_id: str,
        client_ip: str,
        user_id: Optional[str] = None,
        tier: Optional[str] = None,
    ) -> None:
        redis = get_redis_manager()
        if not redis.connected:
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
        allowed, rejected_idx = await redis.acquire_concurrency_quota(
            keys,
            limits,
            ttl=ttl,
            member=job_id,
        )
        if not allowed:
            if rejected_idx == 1:
                raise RateLimitError(f"Too many active jobs for IP ({ip_limit} max)")
            raise RateLimitError(f"Too many active jobs ({limits[-1]} max for {tier or 'registered'})")
        self._redis_quota_keys[job_id] = keys

    async def renew_distributed_quota(
        self,
        job_id: str,
        client_ip: Optional[str] = None,
        user_id: Optional[str] = None,
        ttl: Optional[int] = None,
    ) -> None:
        redis = get_redis_manager()
        if not redis.connected:
            return
        keys = self._redis_quota_keys.get(job_id) or self._quota_keys(client_ip, user_id)
        if not keys:
            return
        effective_ttl = ttl if ttl is not None else max(300, int(Settings.JOB_MAX_RUNTIME) + 60)
        try:
            await redis.renew_concurrency_quota(keys, member=job_id, ttl=effective_ttl)
        except Exception as exc:
            logger.debug(f"Failed to renew Redis quota for {job_id}: {exc}")

    async def release_distributed_quota(
        self,
        job_id: str,
        client_ip: Optional[str] = None,
        user_id: Optional[str] = None,
    ) -> None:
        keys = self._redis_quota_keys.pop(job_id, None) or self._quota_keys(client_ip, user_id)
        if not keys:
            return
        redis = get_redis_manager()
        if redis.connected:
            try:
                await redis.release_concurrency_quota(keys, member=job_id)
            except Exception as exc:
                logger.warning(f"Failed to release Redis quota for {job_id}: {exc}")

    async def release_job(
        self,
        client_ip: str,
        content_hash: Optional[str],
        job_id: Optional[str] = None,
        user_id: Optional[str] = None,
    ) -> None:
        if content_hash:
            redis = get_redis_manager()
            if redis.connected:
                if job_id:
                    await redis.release_dedup(f"job:dedup:{content_hash}", job_id)
                else:
                    await redis.delete(f"job:dedup:{content_hash}")
        if job_id:
            await self.release_distributed_quota(job_id, client_ip=client_ip, user_id=user_id)
            await self.release_resource_token(job_id)
