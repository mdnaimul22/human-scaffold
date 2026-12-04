from __future__ import annotations
import asyncio
from unittest.mock import AsyncMock, patch
import pytest
from src.apps.jobs import JobManager, JobRecord
from src.apps.jobs.helpers.control import JobControl
from src.apps.jobs.helpers.jobworker import JobWorker
from src.apps.jobs.helpers.pools import (
    POOL_COMPUTE,
    POOL_IO,
    POOL_LIGHT,
    POOL_ML,
    WorkerPoolRegistry,
    parse_enabled_pools,
    resolve_worker_pool,
)
from src.apps.jobs.helpers.results import JobResults
from src.apps.jobs.helpers.runner import JobRunner
from src.apps.system import SystemManager, TokenType, WorkloadProfile
from src.config import Settings
from src.helpers import AppError
from src.schema import JobStatus


@pytest.fixture(autouse=True)
def _clean_singletons() -> None:
    SystemManager.reset_instance()
    JobManager.reset_instance()
    yield
    SystemManager.reset_instance()
    JobManager.reset_instance()


def test_pool_resolution_uses_system_manager_workload_profile_ssot() -> None:
    assert parse_enabled_pools("*") == frozenset({POOL_IO, POOL_COMPUTE, POOL_ML, POOL_LIGHT})
    assert parse_enabled_pools("io, ml") == frozenset({POOL_IO, POOL_ML})

    sm = SystemManager.get_instance()
    sm.register_workload(WorkloadProfile(name="doc_ocr", token_type=TokenType.GPU.value, base_slots=1))
    sm.register_workload(WorkloadProfile(name="video_mix", token_type=TokenType.HYBRID.value, base_slots=2))
    sm.register_workload(WorkloadProfile(name="webhook_push", token_type=TokenType.NETWORK.value, base_slots=4))

    assert resolve_worker_pool("download", sm) == POOL_IO
    assert resolve_worker_pool("encode", sm) == POOL_COMPUTE
    assert resolve_worker_pool("ml", sm) == POOL_ML
    # "gpu" workload uses WorkloadProfile(stream_pool="compute") instead of conflicting _WORKLOAD_TO_POOL!
    assert resolve_worker_pool("gpu", sm) == POOL_COMPUTE
    assert resolve_worker_pool("background", sm) == POOL_LIGHT
    assert resolve_worker_pool("doc_ocr", sm) == POOL_ML
    assert resolve_worker_pool("video_mix", sm) == POOL_COMPUTE
    assert resolve_worker_pool("webhook_push", sm) == POOL_IO


@pytest.mark.asyncio
async def test_disabled_pool_rejects_workload_with_503_while_enabled_pool_runs() -> None:
    sm = SystemManager.get_instance()
    control = JobControl(sm)
    control.pools = WorkerPoolRegistry(system_manager=sm, enabled_pools="io,light")

    with pytest.raises(AppError) as err_info:
        control.check_capacity(workload_type="compute")
    assert err_info.value.status_code == 503
    assert "compute" in str(err_info.value)

    control.check_capacity(workload_type="io")
    async with control.pool_slot("io") as pool:
        assert pool.name == POOL_IO
        assert pool.active == 1
    assert control.pools.snapshot()[POOL_IO]["completed"] == 1


@pytest.mark.asyncio
async def test_worker_pool_registry_has_no_double_gating_semaphores() -> None:
    sm = SystemManager.get_instance()
    control = JobControl(sm)
    io_pool = control.pools.get_pool(POOL_IO)
    assert not hasattr(io_pool, "exec_sem")
    assert not hasattr(io_pool, "queue_sem")

    results = JobResults({})
    results.record_file = AsyncMock()
    worker = JobWorker(control, JobRunner(), results)

    async def fast_io(*args, **kwargs) -> str:
        return "tmp/io.bin"

    job_io = JobRecord("j_io_1", "download", "127.0.0.1")
    await asyncio.wait_for(worker.execute_job(job_io, fast_io, workload_type="io"), timeout=2.0)
    assert job_io.status == JobStatus.COMPLETE
    assert (job_io.metadata or {}).get("worker_pool") == POOL_IO
    stats = control.pools.snapshot()
    assert stats[POOL_IO]["completed"] == 1
    assert stats[POOL_IO]["max_concurrent"] == sm.get_capacity(POOL_IO)


@pytest.mark.asyncio
async def test_pipeline_switches_isolated_pools_across_stages() -> None:
    sm = SystemManager.get_instance()
    control = JobControl(sm)
    results = JobResults({})
    results.record_file = AsyncMock()
    worker = JobWorker(control, JobRunner(), results)
    job = JobRecord("j_pipe_pools", "pipeline", "127.0.0.1")

    observed_pools: list[tuple[str, int, int, bool]] = []

    async def stage_io(*args, **kwargs) -> str:
        snap = control.pools.snapshot()
        observed_pools.append(
            ("stage1", int(snap[POOL_IO]["active"]), int(snap[POOL_COMPUTE]["active"]), "resource_permit" in kwargs)
        )
        return "tmp/stage1.bin"

    async def stage_compute(prev: str, *args, **kwargs) -> str:
        snap = control.pools.snapshot()
        observed_pools.append(
            ("stage2", int(snap[POOL_IO]["active"]), int(snap[POOL_COMPUTE]["active"]), "resource_permit" in kwargs)
        )
        return "tmp/stage2.bin"

    out = await worker.execute_pipeline(
        job,
        [("fetch", "io", stage_io), ("encode", "compute", stage_compute)],
    )
    assert out == "tmp/stage2.bin"
    assert job.status == JobStatus.COMPLETE
    assert observed_pools == [("stage1", 1, 0, True), ("stage2", 0, 1, True)]


@pytest.mark.asyncio
async def test_job_manager_exposes_pool_stats_and_isolates_submission(monkeypatch: pytest.MonkeyPatch) -> None:
    from unittest.mock import MagicMock

    monkeypatch.setattr(Settings, "JOB_WORKER_POOLS", "io")
    mock_redis = MagicMock(connected=True)
    with patch("src.apps.jobs.helpers.submission.get_redis_manager", return_value=mock_redis), \
         patch("src.apps.jobs.helpers.control.get_redis_manager", return_value=mock_redis):
        jm = JobManager()
        stats = jm.get_pool_stats()
        assert stats[POOL_IO]["enabled"] is True
        assert stats[POOL_COMPUTE]["enabled"] is False
        assert stats[POOL_ML]["enabled"] is False

        with pytest.raises(AppError) as err_info:
            await jm.submit("j_ml_blocked", "infer", "127.0.0.1", workload_type="ml")
        assert err_info.value.status_code == 503
        await jm.shutdown()
