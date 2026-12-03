from __future__ import annotations
import asyncio
import json
from typing import AsyncGenerator
import httpx
import pytest
from fastapi import FastAPI, Request
from sse_starlette.sse import AppStatus
from src.apps.sse import SseEnvelope, SseManager, SseSourceSpec, SseStats, get_sse_manager
from src.config import Settings
from src.helpers import RateLimitError, ValidationError


class _InMemoryRedisBus:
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
                msg = await q.get()
                yield msg
        except asyncio.CancelledError:
            return
        finally:
            subs = self._channels.get(channel)
            if subs is not None:
                subs.discard(q)
                if not subs:
                    self._channels.pop(channel, None)

    def listener_count(self, channel: str) -> int:
        return len(self._channels.get(channel, ()))


@pytest.fixture(autouse=True)
def _reset_sse_state() -> None:
    AppStatus.should_exit = False
    SseManager.reset_instance()
    yield
    AppStatus.should_exit = False
    SseManager.reset_instance()


def _parse_sse_chunks(raw_lines: list[str]) -> list[dict[str, str]]:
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
            key, val = clean.split(":", 1)
            current[key.strip()] = val.lstrip()
    if current:
        events.append(current)
    return events


def test_sse_settings_and_singleton() -> None:
    assert Settings.SSE_PING_INTERVAL_SEC >= 1
    assert Settings.SSE_SEND_TIMEOUT_SEC >= 1.0
    assert Settings.SSE_MAX_CONNECTIONS >= 1
    assert Settings.SSE_QUEUE_MAXSIZE >= 8
    assert Settings.SSE_SHUTDOWN_GRACE_SEC >= 0.1
    assert Settings.SSE_REDIS_PREFIX == "sse"

    m1 = get_sse_manager()
    m2 = SseManager.get_instance()
    assert m1 is m2
    assert isinstance(m1.stats(), SseStats)


@pytest.mark.asyncio
async def test_source_registry_validation_and_discovery() -> None:
    bus = _InMemoryRedisBus()
    mgr = SseManager(redis_client=bus)
    await mgr.start()
    try:
        mgr.register_source("governance", SseSourceSpec(name="audit", description="Audit logs", event_types=["recorded"]))
        mgr.register_source("governance", SseSourceSpec(name="tasks", description="Task updates", event_types=["updated"]))

        listed = mgr.list_sources("governance")
        assert [s.name for s in listed["governance"]] == ["audit", "tasks"]

        with pytest.raises(ValidationError):
            mgr.register_source("BAD CHANNEL!", SseSourceSpec(name="audit", description="Bad"))

        with pytest.raises(ValidationError):
            await mgr.publish("governance", "unknown_source", "recorded")

        assert mgr.unregister_source("governance", "tasks") is True
        assert mgr.unregister_source("governance", "tasks") is False
        assert [s.name for s in mgr.list_sources("governance")["governance"]] == ["audit"]
    finally:
        await mgr.stop()


@pytest.mark.asyncio
async def test_backpressure_scope_filter_and_connection_cap() -> None:
    bus = _InMemoryRedisBus()
    mgr = SseManager(redis_client=bus, max_connections=2, queue_maxsize=2, redis_prefix="sse")
    await mgr.start()
    try:
        mgr.register_source("gov", SseSourceSpec(name="audit", description="Audit", event_types=["created"]))
        mgr.register_source("gov", SseSourceSpec(name="tasks", description="Tasks", event_types=["updated"]))

        sub_audit = mgr._broker.subscribe("gov", sources=frozenset({"audit"}), scope="proj-a")
        sub_all = mgr._broker.subscribe("gov")
        await asyncio.sleep(0.02)
        assert mgr.stats().active_connections == 2
        assert bus.listener_count("sse:gov") == 1

        with pytest.raises(RateLimitError):
            mgr._broker.subscribe("gov")

        await mgr.publish("gov", "tasks", "updated", entity_id="t1", scope="proj-a")
        await mgr.publish("gov", "audit", "created", entity_id="a1", scope="proj-b")
        await mgr.publish("gov", "audit", "created", entity_id="a2", scope="proj-a")
        await mgr.publish("gov", "audit", "created", entity_id="a3", scope="proj-a")
        await mgr.publish("gov", "audit", "created", entity_id="a4", scope="proj-a")
        await asyncio.sleep(0.03)

        items_audit: list[SseEnvelope] = []
        while not sub_audit.queue.empty():
            env = sub_audit.queue.get_nowait()
            assert env is not None
            items_audit.append(env)
        assert [e.entity_id for e in items_audit] == ["a3", "a4"]

        await mgr._broker.unsubscribe(sub_audit)
        await mgr._broker.unsubscribe(sub_all)
        assert mgr.stats().active_connections == 0
        assert bus.listener_count("sse:gov") == 0
    finally:
        await mgr.stop()


@pytest.mark.asyncio
async def test_multi_worker_pubsub_fanout_and_malformed_frame_resilience() -> None:
    bus = _InMemoryRedisBus()
    worker_a = SseManager(redis_client=bus, redis_prefix="sse")
    worker_b = SseManager(redis_client=bus, redis_prefix="sse")
    spec = SseSourceSpec(name="lifecycle", description="Job lifecycle", event_types=["canceled"])
    worker_a.register_source("jobs", spec)
    worker_b.register_source("jobs", spec)
    await worker_a.start()
    await worker_b.start()
    try:
        sub_b = worker_b._broker.subscribe("jobs", sources=frozenset({"lifecycle"}), scope="job-9")
        await asyncio.sleep(0.02)

        await bus.publish("sse:jobs", "not-valid-json")
        await worker_a.publish("jobs", "lifecycle", "canceled", entity_id="job-9", scope="job-9", meta={"reason": "user"})

        received = await asyncio.wait_for(sub_b.queue.get(), timeout=2.0)
        assert received is not None
        assert received.channel == "jobs"
        assert received.source == "lifecycle"
        assert received.event_type == "canceled"
        assert received.entity_id == "job-9"
        assert received.meta == {"reason": "user"}

        await worker_b._broker.unsubscribe(sub_b)
        assert bus.listener_count("sse:jobs") == 0
    finally:
        await worker_a.stop()
        await worker_b.stop()


@pytest.mark.asyncio
async def test_event_source_response_stream_headers_and_graceful_shutdown() -> None:
    bus = _InMemoryRedisBus()
    mgr = SseManager(redis_client=bus)
    mgr.register_source("gov", SseSourceSpec(name="audit", description="Audit", event_types=["created"]))
    mgr.register_source("gov", SseSourceSpec(name="tasks", description="Tasks", event_types=["updated"]))
    await mgr.start()

    app = FastAPI()

    @app.get("/events")
    async def stream(request: Request, sources: str = ""):
        src_list = [s for s in sources.split(",") if s] if sources else None
        return mgr.create_response(request, "gov", sources=src_list)

    received_lines: list[str] = []
    headers_seen: dict[str, str] = {}

    async def _consumer() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            async with client.stream("GET", "/events?sources=audit") as resp:
                assert resp.status_code == 200
                headers_seen.update(dict(resp.headers))
                async for line in resp.aiter_lines():
                    received_lines.append(line)
                    if "server_shutdown" in line:
                        break

    consumer_task = asyncio.create_task(_consumer())
    for _ in range(50):
        if mgr.stats().active_connections == 1 and bus.listener_count("sse:gov") == 1:
            break
        await asyncio.sleep(0.02)
    assert mgr.stats().active_connections == 1

    await mgr.publish("gov", "tasks", "updated", entity_id="ignored-task")
    await mgr.publish("gov", "audit", "created", entity_id="aud-42", scope="gpt-gov", meta={"latency_ms": 12})
    await asyncio.sleep(0.05)
    await mgr.stop()
    await asyncio.wait_for(consumer_task, timeout=5.0)

    assert "text/event-stream" in headers_seen.get("content-type", "")
    assert headers_seen.get("x-accel-buffering") == "no"
    assert mgr.stats().active_connections == 0
    assert bus.listener_count("sse:gov") == 0

    events = _parse_sse_chunks(received_lines)
    event_names = [ev.get("event", "") for ev in events]
    assert event_names == ["connected", "audit.created", "shutdown"]

    audit_payload = json.loads(events[1]["data"])
    assert audit_payload["entity_id"] == "aud-42"
    assert audit_payload["scope"] == "gpt-gov"
    assert audit_payload["meta"] == {"latency_ms": 12}
    assert events[1]["id"] == audit_payload["id"]
