from __future__ import annotations
import asyncio
from collections.abc import Awaitable, Callable
import inspect
import json
import re
import threading
import time
import uuid
from typing import AsyncGenerator, Optional
import anyio
from pydantic import JsonValue, ValidationError as PydanticValidationError
from sse_starlette import EventSourceResponse, JSONServerSentEvent
from starlette.requests import Request
from src.config import Settings, exists, read_json, setup_logger
from src.helpers import NotFoundError, ValidationError, get_now_iso
from src.apps.sse.helpers import SseChannelBroker, SseRedisClient, SseSubscriber
from src.apps.sse.schema import (
    SseChannelSpec,
    SseChannelsConfig,
    SseEnvelope,
    SseSnapshot,
    SseSourceSpec,
    SseStats,
)

logger = setup_logger(Settings.LOG_DIR / "sse.log", name="apps.sse.manager")
_CHANNEL_RE = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")
_SSE_HEADERS: dict[str, str] = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
SnapshotLoader = Callable[[str, str], Awaitable[Optional[SseSnapshot]] | Optional[SseSnapshot]]


class SseManager:
    _instance: Optional[SseManager] = None
    _instance_lock: threading.Lock = threading.Lock()

    def __init__(
        self,
        redis_client: Optional[SseRedisClient] = None,
        max_connections: Optional[int] = None,
        queue_maxsize: Optional[int] = None,
        redis_prefix: Optional[str] = None,
        scoped_pubsub: Optional[bool] = None,
        sharded_pubsub: Optional[bool] = None,
    ) -> None:
        self._broker = SseChannelBroker(
            redis_client=redis_client,
            max_connections=max_connections,
            queue_maxsize=queue_maxsize,
            redis_prefix=redis_prefix,
            scoped_pubsub=scoped_pubsub,
            sharded_pubsub=sharded_pubsub,
        )
        self._sources: dict[str, dict[str, SseSourceSpec]] = {}
        self._public_channels: set[str] = set()
        self._snapshot_loaders: dict[str, SnapshotLoader] = {}
        self._shutdown_events: set[anyio.Event] = set()
        self._running: bool = False

    @classmethod
    def get_instance(cls) -> SseManager:
        if cls._instance is None:
            with cls._instance_lock:
                if cls._instance is None:
                    cls._instance = cls()
        return cls._instance

    @classmethod
    def reset_instance(cls) -> None:
        with cls._instance_lock:
            cls._instance = None

    def _validate_channel(self, channel: str) -> str:
        clean = channel.strip().lower()
        if not _CHANNEL_RE.match(clean):
            raise ValidationError(f"Invalid SSE channel: '{channel}'")
        return clean

    def has_channel(self, channel: str) -> bool:
        clean = channel.strip().lower()
        return clean in self._sources or clean in self._public_channels

    def set_public(self, channel: str, public: bool = True) -> None:
        ch = self._validate_channel(channel)
        if public:
            self._public_channels.add(ch)
        else:
            self._public_channels.discard(ch)

    def is_public(self, channel: str) -> bool:
        ch = self._validate_channel(channel)
        return ch in self._public_channels

    def register_snapshot(self, channel: str, loader: SnapshotLoader) -> None:
        ch = self._validate_channel(channel)
        self._snapshot_loaders[ch] = loader

    def load_channels_file(self, config_path: Optional[str] = None) -> list[SseChannelSpec]:
        target = config_path if config_path is not None else Settings.SSE_CHANNELS_FILE
        if not target or not exists(target):
            return []
        try:
            raw = read_json(target)
            parsed = SseChannelsConfig.model_validate(raw)
        except (OSError, json.JSONDecodeError, PydanticValidationError) as exc:
            logger.error(f"Invalid SSE channels config '{target}': {exc}")
            raise ValidationError(f"Invalid SSE channels config '{target}': {exc}") from exc
        for spec in parsed.channels:
            ch = self._validate_channel(spec.channel)
            if spec.public:
                self._public_channels.add(ch)
            for src in spec.sources:
                self.register_source(ch, src)
        if parsed.channels:
            logger.info(f"Loaded {len(parsed.channels)} declarative SSE channel(s) from {target}")
        return list(parsed.channels)

    async def start(self) -> None:
        self._broker.reset_for_start()
        self.load_channels_file()
        self._running = True
        logger.info(f"SseManager started (max_connections={self._broker.max_connections})")

    async def stop(self) -> None:
        self._running = False
        for ev in list(self._shutdown_events):
            ev.set()
        await self._broker.stop()
        self._shutdown_events.clear()
        logger.info("SseManager stopped cleanly")

    def register_source(self, channel: str, spec: SseSourceSpec) -> SseSourceSpec:
        ch = self._validate_channel(channel)
        self._sources.setdefault(ch, {})[spec.name] = spec
        return spec

    def unregister_source(self, channel: str, source_name: str) -> bool:
        ch = self._validate_channel(channel)
        channel_sources = self._sources.get(ch)
        if channel_sources is None:
            return False
        removed = channel_sources.pop(source_name, None) is not None
        if not channel_sources:
            self._sources.pop(ch, None)
        return removed

    def list_sources(self, channel: Optional[str] = None) -> dict[str, list[SseSourceSpec]]:
        if channel is not None:
            ch = self._validate_channel(channel)
            specs = self._sources.get(ch, {})
            return {ch: [specs[name] for name in sorted(specs)]}
        return {ch: [specs[name] for name in sorted(specs)] for ch, specs in sorted(self._sources.items())}

    def _resolve_filter_sources(self, channel: str, sources: Optional[list[str]]) -> frozenset[str]:
        if not sources:
            return frozenset()
        cleaned = {s.strip().lower() for s in sources if s.strip()}
        registered = self._sources.get(channel)
        if registered:
            unknown = sorted(cleaned - set(registered.keys()))
            if unknown:
                raise ValidationError(f"Unknown SSE source(s) for channel '{channel}': {', '.join(unknown)}")
        return frozenset(cleaned)

    async def publish(
        self,
        channel: str,
        source: str,
        event_type: str,
        entity_id: str = "",
        scope: str = "",
        meta: Optional[dict[str, str | int | float | bool]] = None,
        payload: Optional[dict[str, JsonValue]] = None,
    ) -> SseEnvelope:
        ch = self._validate_channel(channel)
        src = source.strip().lower()
        clean_event = event_type.strip()
        registered = self._sources.get(ch)
        if registered:
            spec = registered.get(src)
            if spec is None:
                raise ValidationError(f"Unregistered SSE source '{src}' for channel '{ch}'")
            if spec.event_types and clean_event not in spec.event_types:
                raise ValidationError(f"Unregistered SSE event_type '{clean_event}' for '{ch}:{src}'")
        try:
            envelope = SseEnvelope(
                id=f"{int(time.time() * 1000)}-{uuid.uuid4().hex[:8]}",
                channel=ch,
                source=src,
                event_type=clean_event,
                entity_id=entity_id.strip(),
                scope=scope.strip(),
                ts=get_now_iso(),
                meta=meta or {},
                payload=payload or {},
            )
        except PydanticValidationError as exc:
            raise ValidationError(f"Invalid SSE envelope payload: {exc}") from exc
        await self._broker.publish(envelope)
        return envelope

    async def _next_item(self, sub: SseSubscriber, shutdown_ev: anyio.Event) -> Optional[SseEnvelope]:
        queue_task = asyncio.create_task(sub.queue.get())
        shutdown_task = asyncio.create_task(shutdown_ev.wait())
        try:
            done, pending = await asyncio.wait((queue_task, shutdown_task), return_when=asyncio.FIRST_COMPLETED)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            if shutdown_task in done:
                return None
            return queue_task.result()
        except asyncio.CancelledError:
            queue_task.cancel()
            shutdown_task.cancel()
            await asyncio.gather(queue_task, shutdown_task, return_exceptions=True)
            raise

    async def _resolve_snapshot(
        self,
        ch: str,
        scope: str,
        initial_snapshot: Optional[SseSnapshot],
    ) -> Optional[SseSnapshot]:
        if initial_snapshot is not None:
            return initial_snapshot
        loader = self._snapshot_loaders.get(ch)
        if loader is None:
            return None
        result = loader(ch, scope)
        return await result if inspect.isawaitable(result) else result

    def create_response(
        self,
        request: Request,
        channel: str,
        sources: Optional[list[str]] = None,
        scope: str = "",
        initial_snapshot: Optional[SseSnapshot] = None,
    ) -> EventSourceResponse:
        ch = self._validate_channel(channel)
        if ch not in self._sources and ch not in self._public_channels:
            raise NotFoundError("SSE channel", ch)
        filter_sources = self._resolve_filter_sources(ch, sources)
        self._broker.check_capacity()
        shutdown_ev = anyio.Event()
        clean_scope = scope.strip()
        last_event_id = request.headers.get("last-event-id", "").strip()

        async def _stream() -> AsyncGenerator[JSONServerSentEvent, None]:
            sub = await self._broker.subscribe_ready(ch, sources=filter_sources, scope=clean_scope)
            self._shutdown_events.add(shutdown_ev)
            sent_ids: set[str] = set()
            try:
                yield JSONServerSentEvent(
                    event="connected",
                    data={"channel": ch, "sources": sorted(filter_sources), "scope": clean_scope, "ts": get_now_iso()},
                )
                if last_event_id:
                    missed = await self._broker.get_replay_after(
                        ch, clean_scope, last_event_id, sources=filter_sources
                    )
                    for env in missed:
                        sent_ids.add(env.id)
                        yield JSONServerSentEvent(
                            id=env.id,
                            event=f"{env.source}.{env.event_type}",
                            data=env.model_dump(),
                        )
                    snap = await self._resolve_snapshot(ch, clean_scope, initial_snapshot)
                    if snap is not None and snap.terminal and not missed:
                        yield JSONServerSentEvent(event=snap.event, data=snap.data)
                        return
                else:
                    snap = await self._resolve_snapshot(ch, clean_scope, initial_snapshot)
                    if snap is not None:
                        yield JSONServerSentEvent(event=snap.event, data=snap.data)
                        if snap.terminal:
                            return

                while not shutdown_ev.is_set():
                    if await request.is_disconnected():
                        break
                    envelope = await self._next_item(sub, shutdown_ev)
                    if envelope is None:
                        yield JSONServerSentEvent(
                            event="shutdown",
                            data={"channel": ch, "reason": "server_shutdown", "ts": get_now_iso()},
                        )
                        break
                    if envelope.id in sent_ids:
                        continue
                    yield JSONServerSentEvent(
                        id=envelope.id,
                        event=f"{envelope.source}.{envelope.event_type}",
                        data=envelope.model_dump(),
                    )
            except asyncio.CancelledError:
                raise
            finally:
                self._shutdown_events.discard(shutdown_ev)
                await self._broker.unsubscribe(sub)

        return EventSourceResponse(
            _stream(),
            ping=Settings.SSE_PING_INTERVAL_SEC,
            send_timeout=Settings.SSE_SEND_TIMEOUT_SEC,
            headers=_SSE_HEADERS,
            shutdown_event=shutdown_ev,
            shutdown_grace_period=Settings.SSE_SHUTDOWN_GRACE_SEC,
        )

    def stats(self) -> SseStats:
        return SseStats(
            running=self._running,
            active_connections=self._broker.active_connections,
            max_connections=self._broker.max_connections,
            channels=self._broker.channel_counts(),
            sources={ch: sorted(specs.keys()) for ch, specs in sorted(self._sources.items())},
        )


def get_sse_manager() -> SseManager:
    return SseManager.get_instance()
