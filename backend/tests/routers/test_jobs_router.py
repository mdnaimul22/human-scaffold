from __future__ import annotations
import asyncio
import json
from typing import AsyncGenerator
import httpx
import pytest
from fastapi import FastAPI
from sse_starlette.sse import AppStatus
from src.apps.auth import create_token
from src.apps.jobs import JobManager, JobRecord
from src.apps.sse import SseManager, SseSourceSpec
from src.apps.system import SystemManager
from src.config import Settings, delete, setup_logger
from src.helpers import register_error_handlers
from src.routers import jobs_router
from src.schema import JobStatus
from src.services.apps.jobs import JobService, get_job_service
from src.services.apps.sse import EventStreamService, clear_sse_guards


class _InMemoryBus:
    def __init__(self) -> None:
        self._channels: dict[str, set[asyncio.Queue[str]]] = {}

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


class _DummyLease:
    def __init__(self, job_id: str) -> None:
        self.job_id = job_id
        self.released = False
        self.expires_at = 9999999999.0


class _DummyPermit:
    def __init__(self, job_id: str) -> None:
        self.lease = _DummyLease(job_id)
        self.gpu_enabled = False
        self.breaker_device_key = "gpu"


class _FakeSystemManager:
    def __init__(self) -> None:
        self.permits: list[_DummyPermit] = []

    def has_workload_profile(self, workload_type: str) -> bool:
        return False

    def get_capacity(self, workload_type: str, load_level: object = None) -> int:
        return 4

    def renew_leases(self, job_ids: set[str], ttl: float = 300.0) -> int:
        return len(job_ids)

    def reap_expired_leases(self) -> int:
        return 0

    async def acquire_resource_permit(
        self,
        workload_type: str,
        job_id: str,
        user_tier: object = None,
        timeout: float = 30.0,
    ) -> _DummyPermit:
        p = _DummyPermit(job_id)
        self.permits.append(p)
        return p

    def release_permit(self, lease: _DummyLease) -> None:
        lease.released = True


def _parse_sse(raw_lines: list[str]) -> list[dict[str, str]]:
    events: list[dict[str, str]] = []
    current: dict[str, str] = {}
    for line in raw_lines:
        clean = line.rstrip("\r\n")
        if not clean:
            if current:
                events.append(current)
                current = {}
            continue
        if clean.startswith(":"):
            continue
        if ":" in clean:
            k, v = clean.split(":", 1)
            current[k.strip()] = v.lstrip()
    if current:
        events.append(current)
    return events


@pytest.fixture(autouse=True)
def _reset_state() -> None:
    AppStatus.should_exit = False
    SseManager.reset_instance()
    JobManager.reset_instance()
    SystemManager.reset_instance()
    clear_sse_guards()
    for p in (
        "tmp/test_tmp/jobs_router_journal.json",
        "tmp/test_tmp/jobs_cancel_router_journal.json",
        "tmp/test_tmp/jobs_sse_router_journal.json",
    ):
        delete(p)
    yield
    AppStatus.should_exit = False
    SseManager.reset_instance()
    JobManager.reset_instance()
    SystemManager.reset_instance()
    clear_sse_guards()
    for p in (
        "tmp/test_tmp/jobs_router_journal.json",
        "tmp/test_tmp/jobs_cancel_router_journal.json",
        "tmp/test_tmp/jobs_sse_router_journal.json",
    ):
        delete(p)


def _build_test_app(jm: JobManager, sse_mgr: SseManager) -> FastAPI:
    app = FastAPI()
    register_error_handlers(app, setup_logger(Settings.LOG_DIR / "router.log", name="test.jobs.router"))
    sse_svc = EventStreamService(sse=sse_mgr)
    job_svc = JobService(job_manager=jm, sse_service=sse_svc)
    app.dependency_overrides[get_job_service] = lambda: job_svc
    app.include_router(jobs_router)
    return app


def test_main_app_mounts_jobs_router() -> None:
    from main import app
    paths = {route.path for route in app.routes}
    assert "/api/v1/jobs/{job_id}/status" in paths
    assert "/api/v1/jobs/{job_id}/cancel" in paths
    assert "/api/v1/jobs/{job_id}/events" in paths


@pytest.mark.asyncio
async def test_jobs_router_auth_ownership_and_not_found() -> None:
    bus = _InMemoryBus()
    sse_mgr = SseManager(redis_client=bus)
    await sse_mgr.start()
    jm = JobManager(system_manager=_FakeSystemManager())
    rec = JobRecord("job_alice", "transcode", "127.0.0.1", user_id="usr_alice")
    rec.status = JobStatus.PROCESSING
    rec.progress = 42
    rec.message = "Encoding frames"
    jm._jobs["job_alice"] = rec

    app = _build_test_app(jm, sse_mgr)
    alice_token = create_token("usr_alice", tier="registered")
    bob_token = create_token("usr_bob", tier="registered")
    admin_token = create_token("usr_admin", tier="admin", scopes=("admin",))
    transport = httpx.ASGITransport(app=app)

    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            assert (await client.get("/api/v1/jobs/job_alice/status")).status_code == 401
            assert (await client.post("/api/v1/jobs/job_alice/cancel")).status_code == 401
            assert (await client.get("/api/v1/jobs/job_alice/events")).status_code == 401

            assert (
                await client.get(
                    "/api/v1/jobs/does_not_exist/status",
                    headers={"Authorization": f"Bearer {alice_token}"},
                )
            ).status_code == 404
            assert (
                await client.post(
                    "/api/v1/jobs/does_not_exist/cancel",
                    headers={"Authorization": f"Bearer {alice_token}"},
                )
            ).status_code == 404

            assert (
                await client.get(
                    "/api/v1/jobs/job_alice/status",
                    headers={"Authorization": f"Bearer {bob_token}"},
                )
            ).status_code == 403
            assert (
                await client.post(
                    "/api/v1/jobs/job_alice/cancel",
                    headers={"Authorization": f"Bearer {bob_token}"},
                )
            ).status_code == 403
            assert (
                await client.get(
                    "/api/v1/jobs/job_alice/events",
                    headers={"Authorization": f"Bearer {bob_token}"},
                )
            ).status_code == 403

            owner_resp = await client.get(
                "/api/v1/jobs/job_alice/status",
                headers={"Authorization": f"Bearer {alice_token}"},
            )
            assert owner_resp.status_code == 200
            assert owner_resp.headers.get("cache-control") == "no-store"
            body = owner_resp.json()
            assert body["job_id"] == "job_alice"
            assert body["status"] == "processing"
            assert body["progress"] == 42

            admin_status = await client.get(
                "/api/v1/jobs/job_alice/status",
                headers={"Authorization": f"Bearer {admin_token}"},
            )
            assert admin_status.status_code == 200

            admin_cancel = await client.post(
                "/api/v1/jobs/job_alice/cancel",
                headers={"Authorization": f"Bearer {admin_token}"},
                json={"reason": "admin_abort"},
            )
            assert admin_cancel.status_code == 200
            assert admin_cancel.json()["canceled"] is True
            assert admin_cancel.json()["status"] == "canceled"
            assert admin_cancel.json()["reason"] == "admin_abort"
    finally:
        await sse_mgr.stop()


@pytest.mark.asyncio
async def test_jobs_router_cancel_active_job_releases_resources_and_is_idempotent() -> None:
    bus = _InMemoryBus()
    sse_mgr = SseManager(redis_client=bus)
    await sse_mgr.start()
    fake_sys = _FakeSystemManager()
    jm = JobManager(system_manager=fake_sys)
    started = asyncio.Event()

    async def _long_executor(cancel_event: asyncio.Event) -> str:
        started.set()
        await cancel_event.wait()
        return ""

    job_run = JobRecord("job_run_1", "render", "127.0.0.1", user_id="usr_alice")
    jm._jobs["job_run_1"] = job_run
    exec_task = asyncio.create_task(jm.worker.execute_job(job_run, _long_executor))
    jm.control.register_task("job_run_1", exec_task)
    await asyncio.wait_for(started.wait(), timeout=3.0)

    app = _build_test_app(jm, sse_mgr)
    alice_token = create_token("usr_alice", tier="registered")
    transport = httpx.ASGITransport(app=app)

    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            first = await client.post(
                "/api/v1/jobs/job_run_1/cancel",
                headers={"Authorization": f"Bearer {alice_token}"},
                json={"reason": "user_clicked_stop"},
            )
            assert first.status_code == 200
            assert first.headers.get("cache-control") == "no-store"
            data1 = first.json()
            assert data1["canceled"] is True
            assert data1["already_terminal"] is False
            assert data1["status"] == "canceled"
            assert data1["reason"] == "user_clicked_stop"

            await asyncio.wait_for(exec_task, timeout=3.0)
            assert fake_sys.permits and fake_sys.permits[0].lease.released is True

            second = await client.post(
                "/api/v1/jobs/job_run_1/cancel",
                headers={"Authorization": f"Bearer {alice_token}"},
            )
            assert second.status_code == 200
            data2 = second.json()
            assert data2["canceled"] is False
            assert data2["already_terminal"] is True
            assert data2["status"] == "canceled"
    finally:
        if not exec_task.done():
            exec_task.cancel()
        await asyncio.gather(exec_task, return_exceptions=True)
        await sse_mgr.stop()


@pytest.mark.asyncio
async def test_jobs_router_events_streams_scoped_sse() -> None:
    bus = _InMemoryBus()
    sse_mgr = SseManager(redis_client=bus)
    await sse_mgr.start()
    sse_mgr.register_source(
        "jobs",
        SseSourceSpec(name="progress", description="Job progress", event_types=["updated"]),
    )
    jm = JobManager(system_manager=_FakeSystemManager())
    jm._jobs["job_alice"] = JobRecord("job_alice", "transcode", "127.0.0.1", user_id="usr_alice")
    jm._jobs["job_bob"] = JobRecord("job_bob", "transcode", "127.0.0.1", user_id="usr_bob")
    done_job = JobRecord("job_done", "transcode", "127.0.0.1", user_id="usr_alice")
    done_job.complete("tmp/done.bin")
    jm._jobs["job_done"] = done_job

    app = _build_test_app(jm, sse_mgr)
    alice_token = create_token("usr_alice", tier="registered")
    transport = httpx.ASGITransport(app=app)
    lines: list[str] = []

    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # Late-connecting to an already completed job yields snapshot and closes cleanly without hanging!
        done_lines: list[str] = []
        async with client.stream("GET", f"/api/v1/jobs/job_done/events?token={alice_token}") as resp:
            assert resp.status_code == 200
            async for line in resp.aiter_lines():
                done_lines.append(line)
        done_events = _parse_sse(done_lines)
        assert [ev.get("event") for ev in done_events] == ["connected", "snapshot"]
        assert json.loads(done_events[1]["data"])["status"] == "complete"

        async def _consume() -> None:
            async with client.stream("GET", f"/api/v1/jobs/job_alice/events?token={alice_token}") as resp:
                assert resp.status_code == 200
                assert "text/event-stream" in resp.headers.get("content-type", "")
                async for line in resp.aiter_lines():
                    lines.append(line)
                    if "server_shutdown" in line:
                        break

        consumer = asyncio.create_task(_consume())
        for _ in range(50):
            if sse_mgr.stats().active_connections == 1:
                break
            await asyncio.sleep(0.02)

        await sse_mgr.publish("jobs", "progress", "updated", entity_id="job_bob", scope="job_bob", meta={"pct": 33})
        await sse_mgr.publish("jobs", "progress", "updated", entity_id="job_alice", scope="job_alice", meta={"pct": 75})
        await asyncio.sleep(0.05)
        await sse_mgr.stop()
        await asyncio.wait_for(consumer, timeout=5.0)

    events = _parse_sse(lines)
    assert [ev.get("event") for ev in events] == ["connected", "snapshot", "progress.updated", "shutdown"]
    payload = json.loads(events[2]["data"])
    assert payload["entity_id"] == "job_alice"
    assert payload["meta"] == {"pct": 75}


@pytest.mark.asyncio
async def test_jobs_router_redis_state_prevents_idor_and_rejects_missing_events_stream() -> None:
    from unittest.mock import patch

    bus = _InMemoryBus()
    sse_mgr = SseManager(redis_client=bus)
    await sse_mgr.start()
    jm = JobManager(system_manager=_FakeSystemManager())

    # Job exists only in Redis (e.g. evicted from local memory or running on another worker)
    alice_rec = JobRecord("job_redis_alice", "transcode", "127.0.0.1", user_id="usr_alice")
    alice_rec.status = JobStatus.PROCESSING
    alice_rec.progress = 55
    redis_kv = {f"job:state:job_redis_alice": alice_rec.to_progress().model_dump_json()}

    guest_rec = JobRecord("job_guest", "transcode", "127.0.0.1", user_id=None)
    jm._jobs["job_guest"] = guest_rec

    class _MockRedis:
        connected = True

        async def get(self, key: str):
            return redis_kv.get(key)

    app = _build_test_app(jm, sse_mgr)
    alice_token = create_token("usr_alice", tier="registered")
    bob_token = create_token("usr_bob", tier="registered")
    transport = httpx.ASGITransport(app=app)

    try:
        with patch("src.apps.jobs.manager.get_redis_manager", return_value=_MockRedis()):
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                # Bob cannot access Alice's job stored only in Redis (IDOR blocked)
                assert (
                    await client.get(
                        "/api/v1/jobs/job_redis_alice/status",
                        headers={"Authorization": f"Bearer {bob_token}"},
                    )
                ).status_code == 403
                assert (
                    await client.post(
                        "/api/v1/jobs/job_redis_alice/cancel",
                        headers={"Authorization": f"Bearer {bob_token}"},
                    )
                ).status_code == 403
                assert (
                    await client.get(
                        "/api/v1/jobs/job_redis_alice/events",
                        headers={"Authorization": f"Bearer {bob_token}"},
                    )
                ).status_code == 403

                # Alice can read her own job from Redis
                ok_resp = await client.get(
                    "/api/v1/jobs/job_redis_alice/status",
                    headers={"Authorization": f"Bearer {alice_token}"},
                )
                assert ok_resp.status_code == 200
                assert ok_resp.json()["progress"] == 55

                # Bob cannot hijack an unowned/guest job
                assert (
                    await client.get(
                        "/api/v1/jobs/job_guest/status",
                        headers={"Authorization": f"Bearer {bob_token}"},
                    )
                ).status_code == 403

                # Nonexistent job events returns 404 instead of opening a ghost stream
                assert (
                    await client.get(
                        "/api/v1/jobs/nonexistent_job/events",
                        headers={"Authorization": f"Bearer {alice_token}"},
                    )
                ).status_code == 404
    finally:
        await sse_mgr.stop()
