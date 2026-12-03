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
        if self.scope and envelope.scope != self.scope:
            return False
        return True


class SseChannelBroker:
    def __init__(
        self,
        redis_client: Optional[SseRedisClient] = None,
        max_connections: Optional[int] = None,
        queue_maxsize: Optional[int] = None,
        redis_prefix: Optional[str] = None,
        scoped_pubsub: Optional[bool] = None,
        sharded_pubsub: Optional[bool] = None,
    ) -> None:
        self._redis_override = redis_client
        self._max_connections = max_connections if max_connections is not None else Settings.SSE_MAX_CONNECTIONS
        self._queue_maxsize = queue_maxsize if queue_maxsize is not None else Settings.SSE_QUEUE_MAXSIZE
        self._redis_prefix = redis_prefix if redis_prefix is not None else Settings.SSE_REDIS_PREFIX
        self._scoped_override = scoped_pubsub
        self._sharded_override = sharded_pubsub
        self._channels: dict[str, set[SseSubscriber]] = {}
        self._scoped_subs: dict[tuple[str, str], set[SseSubscriber]] = {}
        self._listeners: dict[tuple[str, str], asyncio.Task[None]] = {}
        self._stopping: bool = False

    def _redis(self) -> SseRedisClient:
        return self._redis_override if self._redis_override is not None else get_redis_manager()

    @property
    def scoped_pubsub(self) -> bool:
        if self._scoped_override is not None:
            return self._scoped_override
        return bool(getattr(Settings, "SSE_SCOPED_PUBSUB", True) and hasattr(self._redis(), "psubscribe"))

    @property
    def sharded_pubsub(self) -> bool:
        if self._sharded_override is not None:
            return self._sharded_override
        redis = self._redis()
        return bool(
            getattr(Settings, "SSE_SHARDED_PUBSUB", False)
            and hasattr(redis, "spublish")
            and hasattr(redis, "ssubscribe")
        )

    @property
    def max_connections(self) -> int:
        return self._max_connections

    @property
    def active_connections(self) -> int:
        return sum(len(subs) for subs in self._channels.values())

    @property
    def active_listener_count(self) -> int:
        return sum(1 for task in self._listeners.values() if not task.done())

    def channel_counts(self) -> dict[str, int]:
        return {ch: len(subs) for ch, subs in self._channels.items() if subs}

    def _redis_channel(self, channel: str, scope: str = "") -> str:
        if self.scoped_pubsub and scope:
            return f"{self._redis_prefix}:{channel}:scope:{scope}"
        return f"{self._redis_prefix}:{channel}"

    def _route_key(self, channel: str, scope: str) -> tuple[str, str]:
        return (channel, scope if self.scoped_pubsub else "")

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

    def _dispatch_route(self, route_key: tuple[str, str], envelope: SseEnvelope) -> int:
        subs = tuple(self._scoped_subs.get(route_key, ()))
        delivered = 0
        for sub in subs:
            if sub.matches(envelope):
                self._enqueue(sub, envelope)
                delivered += 1
        return delivered

    def _dispatch_local(self, envelope: SseEnvelope) -> int:
        if not self.scoped_pubsub or not envelope.scope:
            return self._dispatch_route((envelope.channel, ""), envelope)
        delivered = self._dispatch_route((envelope.channel, envelope.scope), envelope)
        delivered += self._dispatch_route((envelope.channel, ""), envelope)
        return delivered

    async def _consume_stream(self, channel: str, route_key: tuple[str, str]) -> None:
        _, scope = route_key
        redis = self._redis()
        redis_key = self._redis_channel(channel, scope)

        if self.scoped_pubsub and not scope and hasattr(redis, "psubscribe"):
            pattern = f"{self._redis_prefix}:{channel}*"
            async for _msg_ch, raw in redis.psubscribe(pattern):
                if self._stopping:
                    return
                try:
                    envelope = SseEnvelope.model_validate_json(raw)
                except PydanticValidationError as exc:
                    logger.warning(f"Dropped malformed SSE payload on '{pattern}': {exc}")
                    continue
                if envelope.channel != channel:
                    continue
                self._dispatch_route(route_key, envelope)
            return

        if self.scoped_pubsub and self.sharded_pubsub and scope and hasattr(redis, "ssubscribe"):
            stream = redis.ssubscribe(redis_key)
        else:
            stream = redis.subscribe(redis_key)

        async for raw in stream:
            if self._stopping:
                return
            try:
                envelope = SseEnvelope.model_validate_json(raw)
            except PydanticValidationError as exc:
                logger.warning(f"Dropped malformed SSE payload on '{redis_key}': {exc}")
                continue
            self._dispatch_route(route_key, envelope)

    async def _redis_listener(self, route_key: tuple[str, str]) -> None:
        channel, scope = route_key
        redis_key = self._redis_channel(channel, scope)
        backoff = 0.05
        while not self._stopping and self._scoped_subs.get(route_key):
            try:
                await self._consume_stream(channel, route_key)
                if self._stopping:
                    return
                backoff = 0.05
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if self._stopping or not self._scoped_subs.get(route_key):
                    break
                logger.error(f"SSE Redis listener failed on '{redis_key}'; reconnecting in {backoff:.2f}s: {exc}")
            if not self._stopping and self._scoped_subs.get(route_key):
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 5.0)

    def _ensure_listener(self, route_key: tuple[str, str]) -> None:
        if self._stopping:
            return
        existing = self._listeners.get(route_key)
        if existing is not None and not existing.done():
            return
        self._listeners[route_key] = asyncio.create_task(self._redis_listener(route_key))

    async def _cancel_listener(self, route_key: tuple[str, str]) -> None:
        task = self._listeners.pop(route_key, None)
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
        clean_scope = scope.strip()
        sub = SseSubscriber(
            channel=channel,
            sources=sources,
            scope=clean_scope,
            queue=asyncio.Queue(maxsize=self._queue_maxsize),
        )
        route_key = self._route_key(channel, clean_scope)
        self._channels.setdefault(channel, set()).add(sub)
        self._scoped_subs.setdefault(route_key, set()).add(sub)
        self._ensure_listener(route_key)
        return sub

    async def unsubscribe(self, sub: SseSubscriber) -> None:
        subs = self._channels.get(sub.channel)
        if subs is not None:
            subs.discard(sub)
            if not subs:
                self._channels.pop(sub.channel, None)
        route_key = self._route_key(sub.channel, sub.scope)
        scoped = self._scoped_subs.get(route_key)
        if scoped is not None:
            scoped.discard(sub)
            if not scoped:
                self._scoped_subs.pop(route_key, None)
                await self._cancel_listener(route_key)

    async def publish(self, envelope: SseEnvelope) -> int:
        redis = self._redis()
        target_key = self._redis_channel(envelope.channel, envelope.scope)
        payload = envelope.model_dump_json()
        if self.scoped_pubsub and self.sharded_pubsub and envelope.scope and hasattr(redis, "spublish"):
            return await redis.spublish(target_key, payload)
        return await redis.publish(target_key, payload)

    def reset_for_start(self) -> None:
        self._stopping = False

    async def stop(self) -> None:
        self._stopping = True
        for subs in list(self._channels.values()):
            for sub in list(subs):
                self._enqueue(sub, None)
        for route_key in list(self._listeners.keys()):
            await self._cancel_listener(route_key)
