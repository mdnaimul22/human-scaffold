from __future__ import annotations
import asyncio
from dataclasses import dataclass, field
from typing import AsyncGenerator, Optional, Protocol
from pydantic import ValidationError as PydanticValidationError
from src.config import Settings, setup_logger
from src.helpers import RateLimitError
from src.apps.redis import get_redis_manager
from src.apps.sse.schema import SseEnvelope

logger = setup_logger(Settings.LOG_DIR / "sse.log", name="apps.sse.broker")


class SseRedisClient(Protocol):
    async def publish(self, channel: str, message: str) -> int: ...

    def subscribe(self, channel: str) -> AsyncGenerator[str, None]: ...


@dataclass(eq=False)
class SseSubscriber:
    channel: str
    sources: frozenset[str] = field(default_factory=frozenset)
    scope: str = ""
    queue: asyncio.Queue[Optional[SseEnvelope]] = field(default_factory=lambda: asyncio.Queue(maxsize=128))

    def matches(self, envelope: SseEnvelope) -> bool:
        if self.sources and envelope.source not in self.sources:
            return False
        if self.scope and envelope.scope and envelope.scope != self.scope:
            return False
        return True


class SseChannelBroker:
    def __init__(
        self,
        redis_client: Optional[SseRedisClient] = None,
        max_connections: Optional[int] = None,
        queue_maxsize: Optional[int] = None,
        redis_prefix: Optional[str] = None,
    ) -> None:
        self._redis_override = redis_client
        self._max_connections = max_connections if max_connections is not None else Settings.SSE_MAX_CONNECTIONS
        self._queue_maxsize = queue_maxsize if queue_maxsize is not None else Settings.SSE_QUEUE_MAXSIZE
        self._redis_prefix = redis_prefix if redis_prefix is not None else Settings.SSE_REDIS_PREFIX
        self._channels: dict[str, set[SseSubscriber]] = {}
        self._listeners: dict[str, asyncio.Task[None]] = {}
        self._stopping: bool = False

    def _redis(self) -> SseRedisClient:
        return self._redis_override if self._redis_override is not None else get_redis_manager()

    @property
    def max_connections(self) -> int:
        return self._max_connections

    @property
    def active_connections(self) -> int:
        return sum(len(subs) for subs in self._channels.values())

    def channel_counts(self) -> dict[str, int]:
        return {ch: len(subs) for ch, subs in self._channels.items() if subs}

    def _redis_channel(self, channel: str) -> str:
        return f"{self._redis_prefix}:{channel}"

    def _enqueue(self, sub: SseSubscriber, item: Optional[SseEnvelope]) -> None:
        if sub.queue.full():
            try:
                sub.queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
        try:
            sub.queue.put_nowait(item)
        except asyncio.QueueFull:
            pass

    def _dispatch_local(self, envelope: SseEnvelope) -> int:
        subs = tuple(self._channels.get(envelope.channel, ()))
        delivered = 0
        for sub in subs:
            if sub.matches(envelope):
                self._enqueue(sub, envelope)
                delivered += 1
        return delivered

    async def _redis_listener(self, channel: str) -> None:
        redis_key = self._redis_channel(channel)
        try:
            async for raw in self._redis().subscribe(redis_key):
                if self._stopping:
                    break
                try:
                    envelope = SseEnvelope.model_validate_json(raw)
                except PydanticValidationError as exc:
                    logger.warning(f"Dropped malformed SSE payload on '{redis_key}': {exc}")
                    continue
                self._dispatch_local(envelope)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error(f"SSE Redis listener failed on '{redis_key}': {exc}")

    def _ensure_listener(self, channel: str) -> None:
        if self._stopping:
            return
        existing = self._listeners.get(channel)
        if existing is not None and not existing.done():
            return
        self._listeners[channel] = asyncio.create_task(self._redis_listener(channel))

    async def _cancel_listener(self, channel: str) -> None:
        task = self._listeners.pop(channel, None)
        if task is None or task.done():
            return
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    def check_capacity(self) -> None:
        if self.active_connections >= self._max_connections:
            raise RateLimitError(f"SSE connection limit reached ({self._max_connections})", retry_after=5)

    def subscribe(self, channel: str, sources: frozenset[str] = frozenset(), scope: str = "") -> SseSubscriber:
        self.check_capacity()
        sub = SseSubscriber(
            channel=channel,
            sources=sources,
            scope=scope,
            queue=asyncio.Queue(maxsize=self._queue_maxsize),
        )
        self._channels.setdefault(channel, set()).add(sub)
        self._ensure_listener(channel)
        return sub

    async def unsubscribe(self, sub: SseSubscriber) -> None:
        subs = self._channels.get(sub.channel)
        if subs is not None:
            subs.discard(sub)
            if not subs:
                self._channels.pop(sub.channel, None)
                await self._cancel_listener(sub.channel)

    async def publish(self, envelope: SseEnvelope) -> int:
        return await self._redis().publish(self._redis_channel(envelope.channel), envelope.model_dump_json())

    def reset_for_start(self) -> None:
        self._stopping = False

    async def stop(self) -> None:
        self._stopping = True
        for subs in list(self._channels.values()):
            for sub in list(subs):
                self._enqueue(sub, None)
        for channel in list(self._listeners.keys()):
            await self._cancel_listener(channel)
