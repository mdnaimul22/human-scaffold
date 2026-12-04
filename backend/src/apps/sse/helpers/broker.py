from __future__ import annotations
import asyncio
from collections import deque
from dataclasses import dataclass, field
import inspect
from typing import AsyncGenerator, Callable, Optional, Protocol
from pydantic import ValidationError as PydanticValidationError
from src.config import Settings, setup_logger
from src.helpers import RateLimitError
from src.apps.redis import get_redis_manager
from src.apps.sse.schema import SseEnvelope

logger = setup_logger(Settings.LOG_DIR / "sse.log", name="apps.sse.broker")
_REPLAY_MAX_ITEMS = 50
_REPLAY_TTL_SEC = 300


class SseRedisClient(Protocol):
    async def publish(self, channel: str, message: str) -> int: ...

    def subscribe(self, channel: str) -> AsyncGenerator[str, None]: ...


def _supports_psub(client: SseRedisClient) -> bool:
    try:
        return client.psubscribe is not None  # type: ignore[attr-defined]
    except AttributeError:
        return False


def _supports_shard(client: SseRedisClient) -> bool:
    try:
        return client.spublish is not None and client.ssubscribe is not None  # type: ignore[attr-defined]
    except AttributeError:
        return False


def _supports_replay(client: SseRedisClient) -> bool:
    try:
        return client.rpush_trim is not None and client.lrange is not None  # type: ignore[attr-defined]
    except AttributeError:
        return False


def _is_connected(client: SseRedisClient) -> bool:
    try:
        return bool(client.connected)  # type: ignore[attr-defined]
    except AttributeError:
        return True


def _has_ready_arg(fn: Callable[..., AsyncGenerator[str, None] | AsyncGenerator[tuple[str, str], None]]) -> bool:
    try:
        return "ready_event" in inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False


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
        self._listener_ready: dict[tuple[str, str], asyncio.Event] = {}
        self._local_replays: dict[tuple[str, str], deque[str]] = {}
        self._stopping: bool = False

    def _redis(self) -> SseRedisClient:
        return self._redis_override if self._redis_override is not None else get_redis_manager()

    @property
    def scoped_pubsub(self) -> bool:
        if self._scoped_override is not None:
            return self._scoped_override
        return bool(Settings.SSE_SCOPED_PUBSUB and _supports_psub(self._redis()))

    @property
    def sharded_pubsub(self) -> bool:
        if self._sharded_override is not None:
            return self._sharded_override
        return bool(Settings.SSE_SHARDED_PUBSUB and _supports_shard(self._redis()))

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

    def _replay_key(self, channel: str, scope: str = "") -> str:
        return f"{self._redis_prefix}:replay:{channel}:{scope or '__all__'}"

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

    def _handle_raw(self, route_key: tuple[str, str], label: str, raw: str) -> None:
        try:
            envelope = SseEnvelope.model_validate_json(raw)
        except PydanticValidationError as exc:
            logger.warning(f"Dropped malformed SSE payload on '{label}': {exc}")
            return
        self._dispatch_route(route_key, envelope)

    async def _consume_plain(
        self,
        stream_fn: Callable[..., AsyncGenerator[str, None]],
        redis_key: str,
        route_key: tuple[str, str],
        ready_event: asyncio.Event,
    ) -> None:
        if _has_ready_arg(stream_fn):
            stream = stream_fn(redis_key, ready_event=ready_event)
            try:
                async for raw in stream:
                    if self._stopping:
                        return
                    self._handle_raw(route_key, redis_key, raw)
            finally:
                await stream.aclose()
            return

        stream = stream_fn(redis_key)
        first_task = asyncio.create_task(stream.__anext__())
        try:
            await asyncio.sleep(0)
            if first_task.done():
                exc = first_task.exception()
                if exc is not None:
                    if type(exc) is StopAsyncIteration:
                        ready_event.set()
                        return
                    raise exc
                first_raw = first_task.result()
                ready_event.set()
                if self._stopping:
                    return
                self._handle_raw(route_key, redis_key, first_raw)
            else:
                ready_event.set()
                try:
                    first_raw = await first_task
                except StopAsyncIteration:
                    return
                if self._stopping:
                    return
                self._handle_raw(route_key, redis_key, first_raw)
            async for raw in stream:
                if self._stopping:
                    return
                self._handle_raw(route_key, redis_key, raw)
        finally:
            if not first_task.done():
                first_task.cancel()
                await asyncio.gather(first_task, return_exceptions=True)
            await stream.aclose()

    async def _consume_pattern(
        self,
        psub_fn: Callable[..., AsyncGenerator[tuple[str, str], None]],
        pattern: str,
        channel: str,
        route_key: tuple[str, str],
        ready_event: asyncio.Event,
    ) -> None:
        if _has_ready_arg(psub_fn):
            stream = psub_fn(pattern, ready_event=ready_event)
            try:
                async for _msg_ch, raw in stream:
                    if self._stopping:
                        return
                    self._dispatch_pattern(route_key, channel, pattern, raw)
            finally:
                await stream.aclose()
            return

        stream = psub_fn(pattern)
        first_task = asyncio.create_task(stream.__anext__())
        try:
            await asyncio.sleep(0)
            if first_task.done():
                exc = first_task.exception()
                if exc is not None:
                    if type(exc) is StopAsyncIteration:
                        ready_event.set()
                        return
                    raise exc
                _, first_raw = first_task.result()
                ready_event.set()
                if self._stopping:
                    return
                self._dispatch_pattern(route_key, channel, pattern, first_raw)
            else:
                ready_event.set()
                try:
                    _, first_raw = await first_task
                except StopAsyncIteration:
                    return
                if self._stopping:
                    return
                self._dispatch_pattern(route_key, channel, pattern, first_raw)
            async for _msg_ch, raw in stream:
                if self._stopping:
                    return
                self._dispatch_pattern(route_key, channel, pattern, raw)
        finally:
            if not first_task.done():
                first_task.cancel()
                await asyncio.gather(first_task, return_exceptions=True)
            await stream.aclose()

    def _dispatch_pattern(
        self,
        route_key: tuple[str, str],
        channel: str,
        pattern: str,
        raw: str,
    ) -> None:
        try:
            envelope = SseEnvelope.model_validate_json(raw)
        except PydanticValidationError as exc:
            logger.warning(f"Dropped malformed SSE payload on '{pattern}': {exc}")
            return
        if envelope.channel != channel:
            return
        self._dispatch_route(route_key, envelope)

    async def _consume_stream(
        self,
        channel: str,
        route_key: tuple[str, str],
        ready_event: asyncio.Event,
    ) -> None:
        _, scope = route_key
        redis = self._redis()
        redis_key = self._redis_channel(channel, scope)

        if self.scoped_pubsub and not scope and _supports_psub(redis):
            pattern = f"{self._redis_prefix}:{channel}*"
            await self._consume_pattern(
                redis.psubscribe,  # type: ignore[attr-defined]
                pattern,
                channel,
                route_key,
                ready_event,
            )
            return

        if self.scoped_pubsub and self.sharded_pubsub and scope and _supports_shard(redis):
            stream_fn = redis.ssubscribe  # type: ignore[attr-defined]
        else:
            stream_fn = redis.subscribe
        await self._consume_plain(stream_fn, redis_key, route_key, ready_event)

    async def _redis_listener(self, route_key: tuple[str, str], ready_event: asyncio.Event) -> None:
        channel, scope = route_key
        redis_key = self._redis_channel(channel, scope)
        backoff = 0.05
        while not self._stopping and self._scoped_subs.get(route_key):
            try:
                await self._consume_stream(channel, route_key, ready_event)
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

    def _ensure_listener(self, route_key: tuple[str, str]) -> asyncio.Event:
        existing = self._listeners.get(route_key)
        if existing is not None and not existing.done():
            return self._listener_ready.setdefault(route_key, asyncio.Event())
        ready_event = asyncio.Event()
        self._listener_ready[route_key] = ready_event
        if not self._stopping:
            self._listeners[route_key] = asyncio.create_task(self._redis_listener(route_key, ready_event))
        return ready_event

    async def _cancel_listener(self, route_key: tuple[str, str]) -> None:
        self._listener_ready.pop(route_key, None)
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

    async def subscribe_ready(
        self,
        channel: str,
        sources: frozenset[str] = frozenset(),
        scope: str = "",
        timeout: float = 1.0,
    ) -> SseSubscriber:
        sub = self.subscribe(channel, sources=sources, scope=scope)
        route_key = self._route_key(channel, scope.strip())
        ready_event = self._listener_ready.get(route_key)
        if ready_event is not None and not ready_event.is_set():
            try:
                await asyncio.wait_for(ready_event.wait(), timeout=timeout)
            except asyncio.TimeoutError:
                pass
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

    async def _record_replay(self, envelope: SseEnvelope, payload: str) -> None:
        redis = self._redis()
        if _supports_replay(redis) and _is_connected(redis):
            replay_key = self._replay_key(envelope.channel, envelope.scope)
            try:
                await redis.rpush_trim(  # type: ignore[attr-defined]
                    replay_key,
                    payload,
                    max_len=_REPLAY_MAX_ITEMS,
                    ex=_REPLAY_TTL_SEC,
                )
                return
            except Exception as exc:
                logger.debug(f"Redis replay write skipped for '{replay_key}': {exc}")
        ring = self._local_replays.get((envelope.channel, envelope.scope))
        if ring is None:
            ring = deque(maxlen=_REPLAY_MAX_ITEMS)
            self._local_replays[(envelope.channel, envelope.scope)] = ring
        ring.append(payload)

    async def _load_replay_raw(self, channel: str, scope: str) -> list[str]:
        redis = self._redis()
        if _supports_replay(redis) and _is_connected(redis):
            replay_key = self._replay_key(channel, scope)
            try:
                rows = await redis.lrange(replay_key, 0, -1)  # type: ignore[attr-defined]
                if rows:
                    return rows
            except Exception as exc:
                logger.debug(f"Redis replay read skipped for '{replay_key}': {exc}")
        ring = self._local_replays.get((channel, scope))
        return list(ring) if ring else []

    def _select_after_id(self, envelopes: list[SseEnvelope], clean_id: str) -> list[SseEnvelope]:
        for idx, env in enumerate(envelopes):
            if env.id == clean_id:
                return envelopes[idx + 1 :]
        if "-" not in clean_id:
            return []
        prefix = clean_id.split("-", 1)[0]
        if not prefix.isdigit():
            return []
        last_ms = int(prefix)
        return [
            env for env in envelopes
            if "-" in env.id and env.id.split("-", 1)[0].isdigit() and int(env.id.split("-", 1)[0]) > last_ms
        ]

    async def get_replay_after(
        self,
        channel: str,
        scope: str,
        last_event_id: str,
        sources: frozenset[str] = frozenset(),
    ) -> list[SseEnvelope]:
        clean_id = last_event_id.strip()
        if not clean_id:
            return []
        raw_items = await self._load_replay_raw(channel, scope)
        if not raw_items:
            return []
        envelopes: list[SseEnvelope] = []
        for raw in raw_items:
            try:
                envelopes.append(SseEnvelope.model_validate_json(raw))
            except PydanticValidationError:
                continue
        after = self._select_after_id(envelopes, clean_id)
        return [
            env for env in after
            if (not sources or env.source in sources) and (not scope or env.scope == scope)
        ]

    async def publish(self, envelope: SseEnvelope) -> int:
        redis = self._redis()
        target_key = self._redis_channel(envelope.channel, envelope.scope)
        payload = envelope.model_dump_json()
        await self._record_replay(envelope, payload)
        if self.scoped_pubsub and self.sharded_pubsub and envelope.scope and _supports_shard(redis):
            return await redis.spublish(target_key, payload)  # type: ignore[attr-defined]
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
