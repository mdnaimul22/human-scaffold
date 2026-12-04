from __future__ import annotations
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import AsyncGenerator, Optional
from src.apps.system import SystemManager
from src.config import Settings
from src.helpers import AppError

POOL_IO = "io"
POOL_COMPUTE = "compute"
POOL_ML = "ml"
POOL_LIGHT = "light"
ALL_POOLS: tuple[str, ...] = (POOL_IO, POOL_COMPUTE, POOL_ML, POOL_LIGHT)

_ALIAS_TO_POOL: dict[str, str] = {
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
    "gpu": POOL_COMPUTE,
    "ml": POOL_ML,
    "inference": POOL_ML,
    "cuda": POOL_ML,
    "light": POOL_LIGHT,
    "background": POOL_LIGHT,
}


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
    """Resolve workload name to stream pool using SystemManager's WorkloadProfile SSOT."""
    norm = (workload_type or "").strip().lower()
    if not norm:
        return POOL_IO
    if system_manager is not None and system_manager.has_workload_profile(norm):
        pool_name = system_manager.get_workload_profile(norm).stream_pool
        if pool_name in ALL_POOLS:
            return pool_name
        return POOL_LIGHT
    if norm in ALL_POOLS:
        return norm
    return _ALIAS_TO_POOL.get(norm, POOL_LIGHT)


@dataclass
class WorkerPoolState:
    """Per-pool enablement and execution counters; concurrency is owned by SystemManager."""

    name: str
    enabled: bool
    active: int = 0
    completed: int = 0
    failed: int = 0
    rejected: int = 0

    def to_stats(self, max_concurrent: int = 0) -> dict[str, int | bool | str]:
        return {
            "pool": self.name,
            "enabled": self.enabled,
            "active": self.active,
            "max_concurrent": max_concurrent,
            "max_queue_depth": Settings.MAX_QUEUE_DEPTH,
            "completed": self.completed,
            "failed": self.failed,
            "rejected": self.rejected,
        }


class WorkerPoolRegistry:
    """Tracks enabled stream pools and per-pool stats without local semaphore gating."""

    def __init__(
        self,
        system_manager: Optional[SystemManager] = None,
        enabled_pools: Optional[str] = None,
    ) -> None:
        self._system_manager = system_manager
        raw_enabled = enabled_pools if enabled_pools is not None else Settings.JOB_WORKER_POOLS
        enabled_set = parse_enabled_pools(raw_enabled)
        self._pools: dict[str, WorkerPoolState] = {
            name: WorkerPoolState(
                name=name,
                enabled=name in enabled_set,
            )
            for name in ALL_POOLS
        }

    def resolve_pool(self, workload_type: Optional[str]) -> str:
        return resolve_worker_pool(workload_type, self._system_manager)

    def get_pool(self, pool_name: str) -> WorkerPoolState:
        return self._pools.get(pool_name, self._pools[POOL_LIGHT])

    def is_enabled(self, pool_name: str) -> bool:
        return self.get_pool(pool_name).enabled

    def has_any_enabled_pool(self) -> bool:
        return any(pool.enabled for pool in self._pools.values())

    def enabled_pool_names(self) -> tuple[str, ...]:
        return tuple(name for name in ALL_POOLS if self._pools[name].enabled)

    def check_pool_capacity(self, workload_type: Optional[str]) -> str:
        pool_name = self.resolve_pool(workload_type)
        pool = self.get_pool(pool_name)
        if not pool.enabled:
            pool.rejected += 1
            raise AppError(f"Worker pool '{pool_name}' is disabled on this node", status_code=503)
        return pool_name

    def _pool_capacity(self, pool_name: str) -> int:
        if not self.get_pool(pool_name).enabled:
            return 0
        if self._system_manager is not None:
            return self._system_manager.get_capacity(pool_name)
        return 1

    @asynccontextmanager
    async def acquire_slot(self, workload_type: Optional[str]) -> AsyncGenerator[WorkerPoolState, None]:
        """Track pool metrics around execution; SystemManager governs hardware concurrency."""
        pool_name = self.resolve_pool(workload_type)
        pool = self.get_pool(pool_name)
        if not pool.enabled:
            pool.rejected += 1
            raise AppError(f"Worker pool '{pool_name}' is disabled on this node", status_code=503)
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

    def snapshot(self) -> dict[str, dict[str, int | bool | str]]:
        return {
            name: pool.to_stats(max_concurrent=self._pool_capacity(name))
            for name, pool in self._pools.items()
        }

    def shutdown(self) -> None:
        return None
