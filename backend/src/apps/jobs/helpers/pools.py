from __future__ import annotations
import asyncio
import concurrent.futures
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import AsyncGenerator, Optional
from src.apps.system import SystemManager, TokenType
from src.config import Settings
from src.helpers import AppError, RateLimitError

POOL_IO = "io"
POOL_COMPUTE = "compute"
POOL_ML = "ml"
POOL_LIGHT = "light"
ALL_POOLS: tuple[str, ...] = (POOL_IO, POOL_COMPUTE, POOL_ML, POOL_LIGHT)

_WORKLOAD_TO_POOL: dict[str, str] = {
    "io": POOL_IO,
    "network": POOL_IO,
    "download": POOL_IO,
    "upload": POOL_IO,
    "fetch": POOL_IO,
    "http": POOL_IO,
    "compute": POOL_COMPUTE,
    "encode": POOL_COMPUTE,
    "transcode": POOL_COMPUTE,
    "cpu": POOL_COMPUTE,
    "ml": POOL_ML,
    "gpu": POOL_ML,
    "inference": POOL_ML,
    "cuda": POOL_ML,
    "light": POOL_LIGHT,
    "background": POOL_LIGHT,
}


def _positive_int(value: int | float | str | None, default: int) -> int:
    try:
        val = int(value)
        return val if val > 0 else default
    except (TypeError, ValueError):
        return default


def parse_enabled_pools(raw: Optional[str]) -> frozenset[str]:
    """Parse JOB_WORKER_POOLS config ('*' or comma-separated pool names)."""
    clean = (raw or "*").strip().lower()
    if not clean or clean == "*":
        return frozenset(ALL_POOLS)
    selected = {part.strip() for part in clean.split(",") if part.strip()}
    valid = {p for p in selected if p in ALL_POOLS}
    return frozenset(valid)


def resolve_worker_pool(
    workload_type: Optional[str],
    system_manager: Optional[SystemManager] = None,
) -> str:
    """Resolve a workload name to an isolated worker pool without domain hardcoding."""
    norm = (workload_type or "").strip().lower()
    if not norm:
        return POOL_IO
    mapped = _WORKLOAD_TO_POOL.get(norm)
    if mapped is not None:
        return mapped
    if system_manager is not None and hasattr(system_manager, "has_workload_profile"):
        try:
            if system_manager.has_workload_profile(norm):
                profile = system_manager.get_workload_profile(norm)
                tok = str(getattr(profile, "token_type", "")).lower()
                if tok == TokenType.GPU.value:
                    return POOL_ML
                if tok == TokenType.HYBRID.value:
                    return POOL_COMPUTE
                if tok == TokenType.NETWORK.value:
                    return POOL_IO
        except Exception:
            pass
    return POOL_LIGHT


@dataclass
class WorkerPoolState:
    """Isolated runtime state, semaphores, and counters for a single worker pool."""

    name: str
    enabled: bool
    max_concurrent: int
    max_queue_depth: int
    exec_sem: asyncio.Semaphore
    queue_sem: asyncio.Semaphore
    active: int = 0
    queued: int = 0
    completed: int = 0
    failed: int = 0
    rejected: int = 0
    _thread_pool: Optional[concurrent.futures.ThreadPoolExecutor] = field(default=None, repr=False)

    def get_executor(self) -> concurrent.futures.ThreadPoolExecutor:
        if self._thread_pool is None:
            self._thread_pool = concurrent.futures.ThreadPoolExecutor(
                max_workers=max(1, self.max_concurrent),
                thread_name_prefix=f"pool-{self.name}",
            )
        return self._thread_pool

    def shutdown_executor(self) -> None:
        if self._thread_pool is not None:
            self._thread_pool.shutdown(wait=False)
            self._thread_pool = None

    def to_stats(self) -> dict[str, int | bool | str]:
        return {
            "pool": self.name,
            "enabled": self.enabled,
            "active": self.active,
            "queued": self.queued,
            "max_concurrent": self.max_concurrent,
            "max_queue_depth": self.max_queue_depth,
            "completed": self.completed,
            "failed": self.failed,
            "rejected": self.rejected,
        }


class WorkerPoolRegistry:
    """Manages isolated io, compute, ml, and light worker pools."""

    def __init__(
        self,
        system_manager: Optional[SystemManager] = None,
        enabled_pools: Optional[str] = None,
    ) -> None:
        self._system_manager = system_manager
        raw_enabled = enabled_pools if enabled_pools is not None else getattr(Settings, "JOB_WORKER_POOLS", "*")
        enabled_set = parse_enabled_pools(raw_enabled)
        queue_cap = _positive_int(Settings.MAX_QUEUE_DEPTH, 50)
        capacities = {
            POOL_IO: _positive_int(Settings.MAX_CONCURRENT_IO, 10),
            POOL_COMPUTE: _positive_int(Settings.MAX_CONCURRENT_COMPUTE, 2),
            POOL_ML: _positive_int(getattr(Settings, "MAX_CONCURRENT_ML", 2), 2),
            POOL_LIGHT: _positive_int(Settings.MAX_CONCURRENT_LIGHT, 4),
        }
        self._pools: dict[str, WorkerPoolState] = {
            name: WorkerPoolState(
                name=name,
                enabled=name in enabled_set,
                max_concurrent=max_c,
                max_queue_depth=queue_cap,
                exec_sem=asyncio.Semaphore(max_c),
                queue_sem=asyncio.Semaphore(queue_cap),
            )
            for name, max_c in capacities.items()
        }

    def resolve_pool(self, workload_type: Optional[str]) -> str:
        return resolve_worker_pool(workload_type, self._system_manager)

    def get_pool(self, pool_name: str) -> WorkerPoolState:
        return self._pools.get(pool_name, self._pools[POOL_LIGHT])

    def is_enabled(self, pool_name: str) -> bool:
        return self.get_pool(pool_name).enabled

    def has_any_enabled_pool(self) -> bool:
        return any(pool.enabled for pool in self._pools.values())

    def check_pool_capacity(self, workload_type: Optional[str]) -> str:
        pool_name = self.resolve_pool(workload_type)
        pool = self.get_pool(pool_name)
        if not pool.enabled:
            pool.rejected += 1
            raise AppError(f"Worker pool '{pool_name}' is disabled on this node", status_code=503)
        if not pool.queue_sem._value:
            pool.rejected += 1
            raise RateLimitError(
                f"Worker pool '{pool_name}' queue full ({pool.max_queue_depth} max). Try later."
            )
        return pool_name

    @asynccontextmanager
    async def acquire_slot(self, workload_type: Optional[str]) -> AsyncGenerator[WorkerPoolState, None]:
        pool_name = self.resolve_pool(workload_type)
        pool = self.get_pool(pool_name)
        if not pool.enabled:
            pool.rejected += 1
            raise AppError(f"Worker pool '{pool_name}' is disabled on this node", status_code=503)
        async with pool.queue_sem:
            pool.queued += 1
            entered_exec = False
            try:
                async with pool.exec_sem:
                    pool.queued = max(0, pool.queued - 1)
                    entered_exec = True
                    pool.active += 1
                    succeeded = False
                    try:
                        yield pool
                        succeeded = True
                    finally:
                        pool.active = max(0, pool.active - 1)
                        if succeeded:
                            pool.completed += 1
                        else:
                            pool.failed += 1
            except BaseException:
                if not entered_exec:
                    pool.queued = max(0, pool.queued - 1)
                raise

    def snapshot(self) -> dict[str, dict[str, int | bool | str]]:
        return {name: pool.to_stats() for name, pool in self._pools.items()}

    def shutdown(self) -> None:
        for pool in self._pools.values():
            pool.shutdown_executor()
