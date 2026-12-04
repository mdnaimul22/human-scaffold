from __future__ import annotations
import asyncio
import json
from typing import AsyncGenerator
import httpx
import pytest
from fastapi import FastAPI, Request
from sse_starlette.sse import AppStatus
from src.apps.auth import create_token
from src.apps.sse import SseManager, SseSourceSpec
from src.config import Settings, setup_logger
from src.helpers import PermissionDeniedError, register_error_handlers
from src.routers import sse_router
from src.services.apps.sse import (
    ChannelEventStream,
    EventStreamService,
    clear_sse_guards,
    get_sse_service,
)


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
    clear_sse_guards()
    yield
    AppStatus.should_exit = False
    SseManager.reset_instance()
    clear_sse_guards()


def _build_test_app(sse_mgr: SseManager) -> FastAPI:
    app = FastAPI()
    register_error_handlers(app, setup_logger(Settings.LOG_DIR / "router.log", name="test.sse.router"))
    svc = EventStreamService(sse=sse_mgr)
    app.dependency_overrides[get_sse_service] = lambda: svc
    app.include_router(sse_router)
    return app


def test_main_app_mounts_sse_router() -> None:
    from main import app
    paths = {route.path for route in app.routes}
    assert "/api/v1/events/channels" in paths
    assert "/api/v1/events/stats" in paths
    assert "/api/v1/events/{channel}/sources" in paths
    assert "/api/v1/events/{channel}/stream" in paths


@pytest.mark.asyncio
async def test_sse_router_jwt_auth_and_end_to_end_stream() -> None:
    bus = _InMemoryBus()
    mgr = SseManager(redis_client=bus)
    await mgr.start()

    domain_stream = ChannelEventStream(
        "orders",
        (
            SseSourceSpec(name="created", description="New order created", event_types=["placed"]),
            SseSourceSpec(name="shipped", description="Order shipped", event_types=["dispatched"]),
        ),
        sse=mgr,
    )
    app = _build_test_app(mgr)
    token = create_token("usr_42", tier="registered")
    transport = httpx.ASGITransport(app=app)

    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        ch_resp = await client.get("/api/v1/events/channels")
        assert ch_resp.status_code == 200
        assert ch_resp.headers.get("cache-control") == "no-store"
        assert "orders" in ch_resp.json()

        unauth_resp = await client.get("/api/v1/events/orders/sources")
        assert unauth_resp.status_code == 401

        src_resp = await client.get(
            "/api/v1/events/orders/sources",
            headers={"Authorization": f"Bearer {token}"},
        )
        assert src_resp.status_code == 200
        assert [s["name"] for s in src_resp.json()] == ["created", "shipped"]

        empty_scope = await client.get(f"/api/v1/events/orders/stream?sources=created&token={token}")
        assert empty_scope.status_code == 403

        lines: list[str] = []

        async def _consume() -> None:
            async with client.stream("GET", f"/api/v1/events/orders/stream?sources=created&scope=usr_42&token={token}") as resp:
                assert resp.status_code == 200
                assert "text/event-stream" in resp.headers.get("content-type", "")
                async for line in resp.aiter_lines():
                    lines.append(line)
                    if "server_shutdown" in line:
                        break

        consumer = asyncio.create_task(_consume())
        for _ in range(50):
            if mgr.stats().active_connections == 1:
                break
            await asyncio.sleep(0.02)

        await domain_stream.emit("shipped", "dispatched", entity_id="ord_skip", scope="usr_42")
        await domain_stream.emit("created", "placed", entity_id="ord_other", scope="usr_other")
        await domain_stream.emit("created", "placed", entity_id="ord_101", scope="usr_42", meta={"total": 99})
        await asyncio.sleep(0.05)
        await mgr.stop()
        await asyncio.wait_for(consumer, timeout=5.0)

    events = _parse_sse(lines)
    assert [ev.get("event") for ev in events] == ["connected", "created.placed", "shutdown"]
    payload = json.loads(events[1]["data"])
    assert payload["entity_id"] == "ord_101"
    assert payload["meta"] == {"total": 99}


@pytest.mark.asyncio
async def test_sse_router_custom_channel_guard_enforces_scope_and_blocks_unauthorized() -> None:
    bus = _InMemoryBus()
    mgr = SseManager(redis_client=bus)
    await mgr.start()

    def _admin_scope_guard(request: Request, requested_scope: str) -> str:
        key = request.headers.get("x-channel-key", "")
        if key != "secret-key":
            raise PermissionDeniedError("Invalid channel key")
        return "locked-tenant"

    stream = ChannelEventStream(
        "audit",
        (SseSourceSpec(name="events", description="Audit events", event_types=["recorded"]),),
        sse=mgr,
        guard=_admin_scope_guard,
    )
    app = _build_test_app(mgr)
    transport = httpx.ASGITransport(app=app)

    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        denied = await client.get("/api/v1/events/audit/sources")
        assert denied.status_code == 403

        lines: list[str] = []

        async def _consume() -> None:
            async with client.stream(
                "GET",
                "/api/v1/events/audit/stream?scope=hijack-attempt",
                headers={"x-channel-key": "secret-key"},
            ) as resp:
                assert resp.status_code == 200
                async for line in resp.aiter_lines():
                    lines.append(line)
                    if "server_shutdown" in line:
                        break

        consumer = asyncio.create_task(_consume())
        for _ in range(50):
            if mgr.stats().active_connections == 1:
                break
            await asyncio.sleep(0.02)

        await stream.emit("events", "recorded", entity_id="e_other", scope="other-tenant")
        await stream.emit("events", "recorded", entity_id="e_mine", scope="locked-tenant")
        await asyncio.sleep(0.05)
        await mgr.stop()
        await asyncio.wait_for(consumer, timeout=5.0)

    events = _parse_sse(lines)
    assert [ev.get("event") for ev in events] == ["connected", "events.recorded", "shutdown"]
    assert json.loads(events[0]["data"])["scope"] == "locked-tenant"
    assert json.loads(events[1]["data"])["entity_id"] == "e_mine"


@pytest.mark.asyncio
async def test_declarative_channels_json_loading_and_public_flag() -> None:
    import uuid
    from src.config import delete, write_text
    from src.helpers import ValidationError

    rel_cfg = f"tmp/test_tmp/sse_channels_{uuid.uuid4().hex[:8]}.json"
    bad_cfg = f"tmp/test_tmp/sse_channels_bad_{uuid.uuid4().hex[:8]}.json"
    bus = _InMemoryBus()
    mgr = SseManager(redis_client=bus)
    try:
        write_text(
            rel_cfg,
            json.dumps({
                "channels": [
                    {
                        "channel": "status",
                        "public": True,
                        "sources": [
                            {"name": "health", "description": "Public status ticks", "event_types": ["tick"]}
                        ],
                    },
                    {
                        "channel": "media",
                        "public": False,
                        "sources": [
                            {"name": "player", "description": "Playback state", "event_types": ["playing", "paused"]}
                        ],
                    },
                ]
            }),
        )
        loaded = mgr.load_channels_file(rel_cfg)
        assert [c.channel for c in loaded] == ["status", "media"]
        assert mgr.is_public("status") is True
        assert mgr.is_public("media") is False

        app = _build_test_app(mgr)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            pub_resp = await client.get("/api/v1/events/status/sources")
            assert pub_resp.status_code == 200
            assert pub_resp.json()[0]["name"] == "health"

            priv_resp = await client.get("/api/v1/events/media/sources")
            assert priv_resp.status_code == 401

        write_text(bad_cfg, '{"channels": [{"channel": "BAD CHANNEL!"}]}')
        with pytest.raises(ValidationError):
            mgr.load_channels_file(bad_cfg)
    finally:
        delete(rel_cfg)
        delete(bad_cfg)


@pytest.mark.asyncio
async def test_jobs_channel_ownership_guard_enforces_user_and_admin_access() -> None:
    from src.apps.jobs import JobManager, JobRecord
    from src.apps.system import SystemManager

    SystemManager.reset_instance()
    JobManager.reset_instance()
    bus = _InMemoryBus()
    mgr = SseManager(redis_client=bus)
    await mgr.start()
    jm = JobManager()
    jm._jobs["job_alice"] = JobRecord("job_alice", "transcode", "127.0.0.1", user_id="usr_alice")
    jm._jobs["job_bob"] = JobRecord("job_bob", "transcode", "127.0.0.1", user_id="usr_bob")
    mgr.register_source("jobs", SseSourceSpec(name="progress", description="Job progress", event_types=["updated"]))

    app = _build_test_app(mgr)
    svc = EventStreamService(sse=mgr)
    svc.register_jobs_guard(jm)
    app.dependency_overrides[get_sse_service] = lambda: svc

    alice_token = create_token("usr_alice", tier="registered")
    admin_token = create_token("usr_admin", tier="admin", scopes=("admin",))
    transport = httpx.ASGITransport(app=app)

    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            assert (await client.get("/api/v1/events/jobs/stream?scope=job_alice")).status_code == 401
            assert (await client.get(f"/api/v1/events/jobs/stream?token={alice_token}")).status_code == 403
            assert (await client.get(f"/api/v1/events/jobs/stream?scope=job_bob&token={alice_token}")).status_code == 403

            lines_alice: list[str] = []
            lines_admin: list[str] = []

            async def _consume(url: str, sink: list[str]) -> None:
                async with client.stream("GET", url) as resp:
                    assert resp.status_code == 200
                    async for line in resp.aiter_lines():
                        sink.append(line)
                        if "server_shutdown" in line:
                            break

            t_alice = asyncio.create_task(
                _consume(f"/api/v1/events/jobs/stream?scope=job_alice&token={alice_token}", lines_alice)
            )
            t_admin = asyncio.create_task(
                _consume(f"/api/v1/events/jobs/stream?token={admin_token}", lines_admin)
            )
            for _ in range(50):
                if mgr.stats().active_connections == 2:
                    break
                await asyncio.sleep(0.02)

            await mgr.publish("jobs", "progress", "updated", entity_id="job_bob", scope="job_bob", meta={"pct": 50})
            await mgr.publish("jobs", "progress", "updated", entity_id="job_alice", scope="job_alice", meta={"pct": 80})
            await asyncio.sleep(0.05)
            await mgr.stop()
            await asyncio.wait_for(asyncio.gather(t_alice, t_admin), timeout=5.0)

        alice_events = _parse_sse(lines_alice)
        admin_events = _parse_sse(lines_admin)
        assert [ev.get("event") for ev in alice_events] == ["connected", "snapshot", "progress.updated", "shutdown"]
        assert json.loads(alice_events[2]["data"])["entity_id"] == "job_alice"

        assert [ev.get("event") for ev in admin_events] == [
            "connected", "progress.updated", "progress.updated", "shutdown"
        ]
    finally:
        JobManager.reset_instance()
        SystemManager.reset_instance()


@pytest.mark.asyncio
async def test_sse_router_rejects_unknown_channel_and_unguarded_cross_scope_access() -> None:
    bus = _InMemoryBus()
    mgr = SseManager(redis_client=bus)
    await mgr.start()
    ChannelEventStream(
        "orders",
        (SseSourceSpec(name="created", description="New order created", event_types=["placed"]),),
        sse=mgr,
    )
    app = _build_test_app(mgr)
    alice_token = create_token("usr_alice", tier="registered")
    transport = httpx.ASGITransport(app=app)

    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # Unregistered channel must fail with 404 instead of creating ghost Redis listeners
            missing_ch = await client.get(
                f"/api/v1/events/nonexistent_channel/stream?token={alice_token}"
            )
            assert missing_ch.status_code == 404

            # Private channel without a custom guard must deny cross-user scope hijacking
            cross_scope = await client.get(
                f"/api/v1/events/orders/stream?scope=other_tenant&token={alice_token}"
            )
            assert cross_scope.status_code == 403
    finally:
        await mgr.stop()


@pytest.mark.asyncio
async def test_default_channels_json_ssot_declares_domain_free_scaffold_channels() -> None:
    bus = _InMemoryBus()
    mgr = SseManager(redis_client=bus)
    loaded = mgr.load_channels_file()
    channel_names = [c.channel for c in loaded]
    assert channel_names == ["jobs", "system"]
    assert all(c.public is False for c in loaded)

    listed = mgr.list_sources()
    assert [s.name for s in listed["jobs"]] == ["lifecycle", "progress"]
    assert [s.name for s in listed["system"]] == ["breaker", "gpu", "heartbeat", "load"]


@pytest.mark.asyncio
async def test_system_channel_admin_guard_and_live_system_manager_events() -> None:
    from src.apps.system import SystemManager
    from src.apps.system.helpers import HardwareCircuitBreaker

    SystemManager.reset_instance()
    bus = _InMemoryBus()
    mgr = SseManager(redis_client=bus)
    await mgr.start()

    breaker = HardwareCircuitBreaker(failure_threshold=1, cooldown_period=60.0)
    sm = SystemManager(circuit_breaker=breaker)

    app = _build_test_app(mgr)
    svc = EventStreamService(sse=mgr)
    svc.bind_system_events(sm)
    app.dependency_overrides[get_sse_service] = lambda: svc

    user_token = create_token("usr_alice", tier="registered")
    admin_token = create_token("usr_admin", tier="admin", scopes=("admin",))
    transport = httpx.ASGITransport(app=app)

    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            assert (await client.get("/api/v1/events/system/sources")).status_code == 401
            assert (
                await client.get(
                    "/api/v1/events/system/sources",
                    headers={"Authorization": f"Bearer {user_token}"},
                )
            ).status_code == 403
            assert (
                await client.get(f"/api/v1/events/system/stream?token={user_token}")
            ).status_code == 403

            lines_admin: list[str] = []

            async def _consume() -> None:
                async with client.stream("GET", f"/api/v1/events/system/stream?token={admin_token}") as resp:
                    assert resp.status_code == 200
                    async for line in resp.aiter_lines():
                        lines_admin.append(line)
                        if "server_shutdown" in line:
                            break

            consumer = asyncio.create_task(_consume())
            for _ in range(50):
                if mgr.stats().active_connections == 1:
                    break
                await asyncio.sleep(0.02)

            sm.notify_hardware_anomaly("gpu", "cuda_oom_test")
            sm.reset_device_circuit("gpu")
            await asyncio.sleep(0.05)
            await mgr.stop()
            await asyncio.wait_for(consumer, timeout=5.0)

        events = _parse_sse(lines_admin)
        event_names = [ev.get("event") for ev in events]
        assert event_names == [
            "connected",
            "gpu.anomaly",
            "breaker.opened",
            "breaker.closed",
            "shutdown",
        ]
        anomaly_data = json.loads(events[1]["data"])
        assert anomaly_data["entity_id"] == "gpu"
        assert anomaly_data["meta"]["reason"] == "cuda_oom_test"
    finally:
        sm.set_event_hook(None)
        SystemManager.reset_instance()

