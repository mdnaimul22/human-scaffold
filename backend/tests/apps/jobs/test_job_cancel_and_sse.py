from __future__ import annotations
import asyncio
from typing import AsyncGenerator, Optional
from unittest.mock import AsyncMock, patch
import pytest
from src.apps.jobs import JobManager
from src.apps.sse import SseManager
from src.apps.system import SystemManager
from src.config import Settings, delete, ensure_dir, exists, write_text
from src.helpers import NotFoundError, PermissionDeniedError, ValidationError
from src.schema import JobCancelResult, JobCancelSignal, JobStatus


class _InMemoryRedisHub:
    def __init__(self) -> None:
        self.connected = True
        self.kv: dict[str, str] = {}
        self._channels: dict[str, set[asyncio.Queue[str]]] = {}

    async def get(self, key: str) -> Optional[str]:
        return self.kv.get(key)

    async def set_val(self, key: str, value: str, ex: Optional[int] = None, nx: bool = False) -> bool:
        if nx and key in self.kv:
            return False
        self.kv[key] = value
        return True

    async def delete(self, key: str) -> bool:
        return self.kv.pop(key, None) is not None

    async def exists_key(self, key: str) -> bool:
        return key in self.kv

    async def acquire_dedup(self, key: str, value: str, ex: int = 600) -> tuple[bool, Optional[str]]:
        if key in self.kv:
            return False, self.kv[key]
        self.kv[key] = value
        return True, value

    async def release_dedup(self, key: str, expected_value: str) -> bool:
        if self.kv.get(key) == expected_value:
            self.kv.pop(key, None)
            return True
        return False

    async def publish(self, channel: str, message: str) -> int:
        queues = tuple(self._channels.get(channel, ()))
        for q in queues:
            await q.put(message)
        return len(queues)

    async def subscribe(self, channel: str) -> AsyncGenerator[str, None]:
        q: asyncio.Queue[str] = asyncio.Queue()
        self._channels.setdefault(channel, set()).add(q)
        try:
            while True:
                yield await q.get()
        except asyncio.CancelledError:
            return
        finally:
            subs = self._channels.get(channel)
            if subs is not None:
                subs.discard(q)
                if not subs:
                    self._channels.pop(channel, None)


@pytest.fixture
def redis_hub():
    SystemManager.reset_instance()
    JobManager.reset_instance()
    SseManager.reset_instance()
    delete("data/jobs_journal.json")
    hub = _InMemoryRedisHub()
    sse = SseManager(redis_client=hub)
    with patch("src.apps.jobs.manager.get_redis_manager", return_value=hub), \
         patch("src.apps.jobs.helpers.control.get_redis_manager", return_value=hub), \
         patch("src.apps.jobs.helpers.journal.get_redis_manager", return_value=hub), \
         patch("src.apps.jobs.helpers.submission.get_redis_manager", return_value=hub), \
         patch("src.apps.jobs.helpers.jobworker.get_redis_manager", return_value=hub), \
         patch("src.apps.jobs.helpers.monitor.get_redis_manager", return_value=hub), \
         patch("src.apps.jobs.manager.get_sse_manager", return_value=sse), \
         patch("src.apps.jobs.helpers.journal.get_sse_manager", return_value=sse):
        yield hub, sse
    SystemManager.reset_instance()
    JobManager.reset_instance()
    SseManager.reset_instance()
    delete("data/jobs_journal.json")


@pytest.mark.asyncio
async def test_cancel_running_job_releases_resources_dedup_and_emits_sse(redis_hub) -> None:
    hub, sse = redis_hub
    await sse.start()
    mgr = JobManager()
    await mgr.start()

    sub = sse._broker.subscribe("jobs", scope="cancel_e2e_1")
    await asyncio.sleep(0.02)

    started = asyncio.Event()
    pid_registered = asyncio.Event()
    partial_dir = f"{Settings.JOB_ARTIFACTS_DIR}/cancel_e2e_1"
    ensure_dir(partial_dir)
    write_text(f"{partial_dir}/chunk.part", "partial-bytes")

    async def long_executor(on_progress=None, cancel_event=None, register_pid=None) -> str:
        assert cancel_event is not None
        assert register_pid is not None
        register_pid(424242, ["worker_bin", "--run"])
        pid_registered.set()
        if on_progress:
            on_progress(25, "Working hard")
        started.set()
        await asyncio.sleep(30.0)
        return f"{partial_dir}/done.bin"

    try:
        with patch("src.apps.jobs.manager.kill_stale_tree_async", new_callable=AsyncMock) as mock_kill_mgr, \
             patch("src.apps.jobs.helpers.jobworker.kill_stale_tree_async", new_callable=AsyncMock) as mock_kill_wrk:
            job = await mgr.submit(
                job_id="cancel_e2e_1",
                service_type="compute_task",
                client_ip="127.0.0.1",
                executor=long_executor,
                user_id="usr_1",
                content_hash="hash_cancel_1",
            )
            await asyncio.wait_for(started.wait(), timeout=5.0)
            await asyncio.wait_for(pid_registered.wait(), timeout=5.0)
            assert mgr.control.active_tokens == 1
            assert "job:dedup:hash_cancel_1" in hub.kv

            res = await mgr.cancel_job("cancel_e2e_1", reason="user_pressed_stop", requester_id="usr_1")
            assert isinstance(res, JobCancelResult)
            assert res.canceled is True
            assert res.already_terminal is False
            assert res.status == JobStatus.CANCELED
            assert res.reason == "user_pressed_stop"

            await asyncio.sleep(0.1)
            assert job.status == JobStatus.CANCELED
            assert job.cancel_event.is_set()
            assert mgr.control.active_tokens == 0
            assert "job:dedup:hash_cancel_1" not in hub.kv
            assert "job:cancel:cancel_e2e_1" in hub.kv
            assert not exists(partial_dir)
            assert (mock_kill_mgr.await_count + mock_kill_wrk.await_count) >= 1

            events: list[str] = []
            while not sub.queue.empty():
                env = sub.queue.get_nowait()
                if env is not None:
                    events.append(f"{env.source}.{env.event_type}")
            assert "lifecycle.canceled" in events

            res_again = await mgr.cancel_job("cancel_e2e_1", requester_id="usr_1")
            assert res_again.canceled is False
            assert res_again.already_terminal is True
            assert res_again.status == JobStatus.CANCELED
    finally:
        await sse._broker.unsubscribe(sub)
        await mgr.shutdown()
        await sse.stop()


@pytest.mark.asyncio
async def test_cancel_job_cross_worker_redis_pubsub_abort(redis_hub) -> None:
    hub, sse = redis_hub
    await sse.start()
    mgr = JobManager()
    await mgr.start()
    await asyncio.sleep(0.02)

    started = asyncio.Event()

    async def blocked_executor(cancel_event=None) -> str:
        started.set()
        await asyncio.sleep(30.0)
        return "never"

    try:
        job = await mgr.submit(
            job_id="remote_cancel_job",
            service_type="batch",
            client_ip="127.0.0.1",
            executor=blocked_executor,
            user_id="usr_remote",
        )
        await asyncio.wait_for(started.wait(), timeout=5.0)

        sig = JobCancelSignal(
            job_id="remote_cancel_job",
            reason="canceled_from_worker_b",
            requester_id="usr_remote",
            requested_at="2026-12-03T15:00:00+00:00",
        )
        await hub.publish("jobs:cancel", sig.model_dump_json())

        for _ in range(50):
            if job.status == JobStatus.CANCELED and mgr.control.active_tokens == 0:
                break
            await asyncio.sleep(0.02)

        assert job.status == JobStatus.CANCELED
        assert "canceled_from_worker_b" in job.message
        assert mgr.control.active_tokens == 0
    finally:
        await mgr.shutdown()
        await sse.stop()


@pytest.mark.asyncio
async def test_cancel_job_validation_not_found_and_permission_guards(redis_hub) -> None:
    _, sse = redis_hub
    await sse.start()
    mgr = JobManager()
    await mgr.start()

    started = asyncio.Event()

    async def slow_exec() -> str:
        started.set()
        await asyncio.sleep(10.0)
        return "out"

    try:
        with pytest.raises(ValidationError):
            await mgr.cancel_job("   ")

        with pytest.raises(NotFoundError):
            await mgr.cancel_job("does_not_exist")

        await mgr.submit(
            job_id="owned_job",
            service_type="batch",
            client_ip="127.0.0.1",
            executor=slow_exec,
            user_id="owner_1",
        )
        await asyncio.wait_for(started.wait(), timeout=5.0)

        with pytest.raises(PermissionDeniedError):
            await mgr.cancel_job("owned_job", requester_id="other_user")

        ok = await mgr.cancel_job("owned_job", requester_id="owner_1")
        assert ok.canceled is True
    finally:
        await mgr.shutdown()
        await sse.stop()
