from __future__ import annotations
import asyncio
import time
from unittest.mock import AsyncMock, patch
import pytest
from src.schema import JobStatus
from src.apps.system import SystemManager
from src.apps.jobs.helpers.control import JobControl
from src.apps.jobs.helpers.journal import JobRecord
from src.apps.jobs.helpers.monitor import LiveMonitor


@pytest.mark.asyncio
async def test_live_monitor_evict_stale_memory_jobs() -> None:
    control = JobControl(SystemManager.get_instance())
    job_stale = JobRecord("stale_job", "svc", "127.0.0.1")
    job_stale.complete("out")
    job_stale.completed_at = time.time() - 7200.0

    job_active = JobRecord("active_job", "svc", "127.0.0.1")

    jobs = {job_stale.job_id: job_stale, job_active.job_id: job_active}
    monitor = LiveMonitor(jobs, control)

    await monitor._evict_stale_memory_jobs()
    assert "stale_job" not in jobs
    assert "active_job" in jobs


@pytest.mark.asyncio
async def test_live_monitor_tombstone_and_zombie_reaper() -> None:
    control = JobControl(SystemManager.get_instance())
    control.reap_expired_tokens = AsyncMock(return_value=["token_reaped_1"])

    job = JobRecord("tombstone_job", "svc", "127.0.0.1")
    job.mark_tombstone(ttl=-10.0)

    jobs = {job.job_id: job}
    monitor = LiveMonitor(jobs, control)

    purged = await monitor._sweep_tombstones()
    assert purged == 1
    assert "tombstone_job" not in jobs

    reaped = await monitor._zombie_lease_reaper()
    assert reaped == ["token_reaped_1"]


@pytest.mark.asyncio
async def test_zombie_reaper_renews_live_processing_job_lease_thread_safely() -> None:
    sm = SystemManager.get_instance()
    control = JobControl(sm)
    permit = await control.acquire_resource_permit("io", "live_long_job")
    assert permit is not None
    assert permit.lease is not None
    orig_expires = permit.lease.expires_at
    try:
        control._active_tokens["live_long_job"] = time.time() - 350.0
        job = JobRecord("live_long_job", "video_download", "127.0.0.1")
        job.status = JobStatus.PROCESSING
        job.started_at = time.time() - 350.0
        monitor = LiveMonitor({"live_long_job": job}, control)

        reaped = await monitor._zombie_lease_reaper()
        assert "live_long_job" not in reaped
        assert "live_long_job" in control._active_tokens
        assert (time.time() - control._active_tokens["live_long_job"]) < 5.0
        assert permit.lease.expires_at >= orig_expires
    finally:
        await control.release_resource_token("live_long_job")

@pytest.mark.asyncio
async def test_live_monitor_start_and_shutdown() -> None:
    control = JobControl(SystemManager.get_instance())
    monitor = LiveMonitor({}, control)

    monitor.start()
    assert monitor._running
    assert len(monitor._tasks) == 3

    await monitor.shutdown()
    assert not monitor._running
    for task in monitor._tasks:
        assert task.cancelled()


@pytest.mark.asyncio
async def test_live_monitor_timeout_sweep_kills_pids_and_cancels_running_task() -> None:
    from src.config import Settings

    sm = SystemManager.get_instance()
    control = JobControl(sm)
    permit = await control.acquire_resource_permit("io", "timed_out_job")
    assert permit is not None

    job = JobRecord("timed_out_job", "batch", "127.0.0.1")
    job.status = JobStatus.PROCESSING
    job.started_at = time.time() - (Settings.JOB_MAX_RUNTIME + 60.0)

    started = asyncio.Event()
    cancelled_inside = asyncio.Event()

    async def stuck_task() -> None:
        try:
            started.set()
            await asyncio.sleep(30.0)
        except asyncio.CancelledError:
            cancelled_inside.set()
            raise

    task = asyncio.create_task(stuck_task())
    await asyncio.wait_for(started.wait(), timeout=2.0)
    control.register_task(job.job_id, task)
    control.register_pid(job.job_id, 987654, ["ffmpeg", "-i", "in.mp4"])

    monitor = LiveMonitor({job.job_id: job}, control)
    with patch("src.apps.jobs.helpers.monitor.kill_stale_tree_async", new_callable=AsyncMock) as mock_kill:
        count = await monitor._sweep_timed_out_jobs()

    await asyncio.wait_for(cancelled_inside.wait(), timeout=2.0)
    assert count == 1
    assert job.status == JobStatus.TIMEOUT
    assert job.cancel_event.is_set()
    assert control.active_tokens == 0
    mock_kill.assert_awaited_once_with(987654, ["ffmpeg", "-i", "in.mp4"])


@pytest.mark.asyncio
async def test_live_monitor_cancel_listener_reconnects_after_transient_error() -> None:
    from src.schema import JobCancelSignal

    received_signals: list[JobCancelSignal] = []

    class _FlakyCancelRedis:
        connected = True

        def __init__(self) -> None:
            self.attempts = 0

        async def subscribe(self, channel: str):
            self.attempts += 1
            if self.attempts == 1:
                raise ConnectionError("Transient Redis cancel drop")
            sig = JobCancelSignal(
                job_id="job_rec_cancel",
                reason="retry_ok",
                requested_at="2026-12-04T00:00:00+00:00",
            )
            yield sig.model_dump_json()
            await asyncio.sleep(5.0)

    redis_mock = _FlakyCancelRedis()
    control = JobControl(SystemManager.get_instance())
    monitor = LiveMonitor({}, control)
    handled = asyncio.Event()

    async def _on_cancel(sig: JobCancelSignal) -> None:
        received_signals.append(sig)
        handled.set()

    monitor.set_cancel_handler(_on_cancel)
    with patch("src.apps.jobs.helpers.monitor.get_redis_manager", return_value=redis_mock):
        monitor.start()
        try:
            await asyncio.wait_for(handled.wait(), timeout=2.0)
        finally:
            await monitor.shutdown()

    assert redis_mock.attempts >= 2
    assert len(received_signals) == 1
    assert received_signals[0].job_id == "job_rec_cancel"
