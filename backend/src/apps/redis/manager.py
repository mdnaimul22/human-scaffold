from __future__ import annotations
import asyncio
import json
import threading
from typing import AsyncGenerator, Optional
from pydantic import JsonValue
from src.config import Settings, setup_logger
from src.helpers import ExternalServiceError, ValidationError
from src.apps.redis.helpers import RedisPool, RedisPubSub, RedisScripts
from src.apps.redis.schema import RedisHealth, RedisStats

logger = setup_logger(Settings.LOG_DIR / "redis.log", name="apps.redis.manager")


class RedisManager:
    _instance: Optional[RedisManager] = None
    _instance_lock: threading.Lock = threading.Lock()

    def __init__(
        self,
        url: Optional[str] = None,
        max_connections: Optional[int] = None,
        key_prefix: Optional[str] = None,
    ) -> None:
        self._pool = RedisPool(url=url, max_connections=max_connections, key_prefix=key_prefix)
        self._scripts = RedisScripts(self._pool)
        self._pubsub = RedisPubSub(self._pool)

    @classmethod
    def get_instance(cls) -> RedisManager:
        if cls._instance is None:
            with cls._instance_lock:
                if cls._instance is None:
                    cls._instance = cls()
        return cls._instance

    @classmethod
    def reset_instance(cls) -> None:
        with cls._instance_lock:
            cls._instance = None

    @property
    def connected(self) -> bool:
        return self._pool.connected

    @property
    def endpoint(self) -> str:
        return self._pool.endpoint

    def qualify_key(self, key: str) -> str:
        return self._pool.qualify(key)

    async def start(self) -> None:
        await self._pool.start()

    async def stop(self) -> None:
        await self._pool.stop()

    async def ping(self) -> bool:
        return await self._pool.ping()

    async def health(self) -> RedisHealth:
        return await self._pool.health()

    def stats(self) -> RedisStats:
        return RedisStats(
            connected=self._pool.connected,
            endpoint=self._pool.endpoint,
            max_connections=self._pool.max_connections,
            key_prefix=self._pool.key_prefix,
            cached_scripts=self._scripts.cached_count,
        )

    async def get(self, key: str) -> Optional[str]:
        client = self._pool.require_client()
        try:
            return await client.get(self._pool.qualify(key))
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis get failed for '{key}': {exc}") from exc

    async def set_val(
        self,
        key: str,
        value: str,
        ex: Optional[int] = None,
        nx: bool = False,
    ) -> bool:
        client = self._pool.require_client()
        try:
            return bool(await client.set(self._pool.qualify(key), value, ex=ex, nx=nx))
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis set failed for '{key}': {exc}") from exc

    async def get_json(self, key: str) -> Optional[dict[str, JsonValue] | list[JsonValue]]:
        raw = await self.get(key)
        if raw is None:
            return None
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValidationError(f"Corrupted JSON stored at Redis key '{key}': {exc}") from exc
        match parsed:
            case dict() | list():
                return parsed
            case _:
                raise ValidationError(f"Expected JSON object or list at Redis key '{key}'")

    async def set_json(
        self,
        key: str,
        value: dict[str, JsonValue] | list[JsonValue],
        ex: Optional[int] = None,
        nx: bool = False,
    ) -> bool:
        raw = json.dumps(value, ensure_ascii=False)
        return await self.set_val(key, raw, ex=ex, nx=nx)

    async def delete(self, key: str) -> bool:
        client = self._pool.require_client()
        try:
            return bool(await client.delete(self._pool.qualify(key)))
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis delete failed for '{key}': {exc}") from exc

    async def delete_pattern(self, pattern: str) -> int:
        client = self._pool.require_client()
        qualified = self._pool.qualify(pattern)
        deleted = 0
        cursor = 0
        try:
            while True:
                cursor, keys = await client.scan(cursor=cursor, match=qualified, count=200)
                if keys:
                    deleted += int(await client.delete(*keys))
                if cursor == 0:
                    break
            return deleted
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis delete_pattern failed for '{pattern}': {exc}") from exc

    async def incr(self, key: str) -> int:
        client = self._pool.require_client()
        try:
            return int(await client.incr(self._pool.qualify(key)))
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis incr failed for '{key}': {exc}") from exc

    async def expire(self, key: str, seconds: int) -> bool:
        client = self._pool.require_client()
        try:
            return bool(await client.expire(self._pool.qualify(key), seconds))
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis expire failed for '{key}': {exc}") from exc

    async def exists_key(self, key: str) -> bool:
        client = self._pool.require_client()
        try:
            return bool(await client.exists(self._pool.qualify(key)))
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis exists failed for '{key}': {exc}") from exc

    async def lpush(self, key: str, *values: str) -> int:
        if not values:
            return 0
        client = self._pool.require_client()
        try:
            return int(await client.lpush(self._pool.qualify(key), *values))
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis lpush failed for '{key}': {exc}") from exc

    async def rpop(self, key: str) -> Optional[str]:
        client = self._pool.require_client()
        try:
            val = await client.rpop(self._pool.qualify(key))
            return str(val) if val is not None else None
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis rpop failed for '{key}': {exc}") from exc

    async def llen(self, key: str) -> int:
        client = self._pool.require_client()
        try:
            return int(await client.llen(self._pool.qualify(key)))
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis llen failed for '{key}': {exc}") from exc

    async def rpush_trim(
        self,
        key: str,
        value: str,
        max_len: int = 50,
        ex: Optional[int] = 300,
    ) -> int:
        client = self._pool.require_client()
        qualified = self._pool.qualify(key)
        try:
            async with client.pipeline(transaction=True) as pipe:
                pipe.rpush(qualified, value)
                if max_len > 0:
                    pipe.ltrim(qualified, -max_len, -1)
                if ex is not None and ex > 0:
                    pipe.expire(qualified, ex)
                results = await pipe.execute()
            return int(results[0])
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis rpush_trim failed for '{key}': {exc}") from exc

    async def lrange(self, key: str, start: int = 0, stop: int = -1) -> list[str]:
        client = self._pool.require_client()
        try:
            rows = await client.lrange(self._pool.qualify(key), start, stop)
            return [str(item) for item in rows]
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis lrange failed for '{key}': {exc}") from exc

    async def xadd(
        self,
        stream: str,
        fields: dict[str, str],
        maxlen: Optional[int] = 10000,
    ) -> str:
        client = self._pool.require_client()
        qualified = self._pool.qualify(stream)
        try:
            if maxlen is not None and maxlen > 0:
                msg_id = await client.xadd(qualified, fields, maxlen=maxlen, approximate=True)  # type: ignore[arg-type]
            else:
                msg_id = await client.xadd(qualified, fields)  # type: ignore[arg-type]
            return str(msg_id)
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis xadd failed for '{stream}': {exc}") from exc

    async def xgroup_create(self, stream: str, group: str, mkstream: bool = True) -> bool:
        client = self._pool.require_client()
        qualified = self._pool.qualify(stream)
        try:
            await client.xgroup_create(qualified, group, id="0", mkstream=mkstream)
            return True
        except Exception as exc:
            if "BUSYGROUP" in str(exc):
                return False
            raise ExternalServiceError("Redis", f"Redis xgroup_create failed for '{stream}': {exc}") from exc

    async def xreadgroup(
        self,
        group: str,
        consumer: str,
        streams: dict[str, str],
        count: int = 1,
        block_ms: Optional[int] = 500,
    ) -> list[tuple[str, list[tuple[str, dict[str, str]]]]]:
        if not streams:
            return []
        client = self._pool.require_client()
        qual_to_raw = {self._pool.qualify(k): k for k in streams}
        qualified_streams = {self._pool.qualify(k): v for k, v in streams.items()}
        try:
            raw_res = await client.xreadgroup(
                group,
                consumer,
                qualified_streams,
                count=count,
                block=block_ms,
            )
            results: list[tuple[str, list[tuple[str, dict[str, str]]]]] = []
            for q_stream, entries in raw_res or ():
                unqualified = qual_to_raw.get(str(q_stream), str(q_stream))
                parsed_entries = [(str(eid), {str(fk): str(fv) for fk, fv in fdict.items()}) for eid, fdict in entries]
                results.append((unqualified, parsed_entries))
            return results
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis xreadgroup failed: {exc}") from exc

    async def xack(self, stream: str, group: str, *entry_ids: str) -> int:
        if not entry_ids:
            return 0
        client = self._pool.require_client()
        try:
            return int(await client.xack(self._pool.qualify(stream), group, *entry_ids))
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis xack failed for '{stream}': {exc}") from exc

    async def xack_del(self, stream: str, group: str, *entry_ids: str) -> int:
        """ACK and delete in one round-trip so XLEN reflects the real backlog (single consumer group)."""
        if not entry_ids:
            return 0
        client = self._pool.require_client()
        qualified = self._pool.qualify(stream)
        try:
            async with client.pipeline(transaction=True) as pipe:
                pipe.xack(qualified, group, *entry_ids)
                pipe.xdel(qualified, *entry_ids)
                acked, _ = await pipe.execute()
            return int(acked)
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis xack_del failed for '{stream}': {exc}") from exc

    async def xautoclaim(
        self,
        stream: str,
        group: str,
        consumer: str,
        min_idle_time_ms: int,
        start_id: str = "0-0",
        count: int = 10,
    ) -> list[tuple[str, dict[str, str]]]:
        client = self._pool.require_client()
        try:
            res = await client.xautoclaim(
                self._pool.qualify(stream),
                group,
                consumer,
                min_idle_time=min_idle_time_ms,
                start_id=start_id,
                count=count,
            )
            match res:
                case list() | tuple() if len(res) >= 2:
                    entries = res[1]
                case _:
                    entries = ()
            return [(str(eid), {str(fk): str(fv) for fk, fv in fdict.items()}) for eid, fdict in entries]
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis xautoclaim failed for '{stream}': {exc}") from exc

    async def xlen(self, stream: str) -> int:
        client = self._pool.require_client()
        try:
            return int(await client.xlen(self._pool.qualify(stream)))
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis xlen failed for '{stream}': {exc}") from exc

    async def xclaim_renew(
        self,
        stream: str,
        group: str,
        consumer: str,
        *entry_ids: str,
    ) -> int:
        if not entry_ids:
            return 0
        client = self._pool.require_client()
        try:
            res = await client.xclaim(
                self._pool.qualify(stream),
                group,
                consumer,
                min_idle_time=0,
                message_ids=list(entry_ids),
                justid=True,
            )
            return len(res) if res else 0
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis xclaim_renew failed for '{stream}': {exc}") from exc

    async def xpending_count(self, stream: str, group: str, entry_id: str) -> int:
        client = self._pool.require_client()
        try:
            rows = await client.xpending_range(
                self._pool.qualify(stream),
                group,
                min=entry_id,
                max=entry_id,
                count=1,
            )
            if not rows:
                return 0
            first = rows[0]
            if type(first) is dict:
                return int(first.get("times_delivered", 0) or 0)
            return 0
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis xpending_count failed for '{stream}': {exc}") from exc

    async def mget(self, *keys: str) -> list[Optional[str]]:
        if not keys:
            return []
        client = self._pool.require_client()
        qualified = [self._pool.qualify(k) for k in keys]
        try:
            rows = await client.mget(qualified)
            return [str(v) if v is not None else None for v in rows]
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis mget failed: {exc}") from exc

    async def zadd(self, key: str, mapping: dict[str, float], xx: bool = False) -> int:
        if not mapping:
            return 0
        client = self._pool.require_client()
        try:
            return int(await client.zadd(self._pool.qualify(key), mapping, xx=xx))
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis zadd failed for '{key}': {exc}") from exc

    async def zrem(self, key: str, *members: str) -> int:
        if not members:
            return 0
        client = self._pool.require_client()
        try:
            return int(await client.zrem(self._pool.qualify(key), *members))
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis zrem failed for '{key}': {exc}") from exc

    async def zrangebyscore(
        self,
        key: str,
        min_score: float | str,
        max_score: float | str,
    ) -> list[str]:
        client = self._pool.require_client()
        try:
            rows = await client.zrangebyscore(self._pool.qualify(key), min_score, max_score)
            return [str(item) for item in rows]
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis zrangebyscore failed for '{key}': {exc}") from exc

    async def zremrangebyscore(
        self,
        key: str,
        min_score: float | str,
        max_score: float | str,
    ) -> int:
        client = self._pool.require_client()
        try:
            return int(await client.zremrangebyscore(self._pool.qualify(key), min_score, max_score))
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis zremrangebyscore failed for '{key}': {exc}") from exc

    async def eval_int_list(
        self,
        script: str,
        keys: tuple[str, ...],
        args: tuple[str, ...],
    ) -> list[int]:
        return await self._scripts.eval_int_list(script, keys, args)

    async def acquire_dedup(self, key: str, value: str, ex: int = 600) -> tuple[bool, Optional[str]]:
        return await self._scripts.acquire_dedup(key, value, ex=ex)

    async def release_dedup(self, key: str, expected_value: str) -> bool:
        return await self._scripts.release_dedup(key, expected_value)

    async def acquire_concurrency_quota(
        self,
        keys: tuple[str, ...],
        limits: tuple[int, ...],
        ttl: int = 1860,
        member: str = "",
    ) -> tuple[bool, int]:
        return await self._scripts.acquire_concurrency_quota(keys, limits, ttl=ttl, member=member)

    async def renew_concurrency_quota(
        self,
        keys: tuple[str, ...],
        member: str,
        ttl: int = 1860,
    ) -> None:
        await self._scripts.renew_concurrency_quota(keys, member=member, ttl=ttl)

    async def release_concurrency_quota(self, keys: tuple[str, ...], member: str = "") -> None:
        await self._scripts.release_concurrency_quota(keys, member=member)

    async def publish(self, channel: str, message: str) -> int:
        return await self._pubsub.publish(channel, message)

    def subscribe(
        self,
        channel: str,
        *,
        ready_event: Optional[asyncio.Event] = None,
    ) -> AsyncGenerator[str, None]:
        return self._pubsub.subscribe(channel, ready_event=ready_event)

    def psubscribe(
        self,
        pattern: str,
        *,
        ready_event: Optional[asyncio.Event] = None,
    ) -> AsyncGenerator[tuple[str, str], None]:
        return self._pubsub.psubscribe(pattern, ready_event=ready_event)

    async def spublish(self, channel: str, message: str) -> int:
        return await self._pubsub.spublish(channel, message)

    def ssubscribe(
        self,
        channel: str,
        *,
        ready_event: Optional[asyncio.Event] = None,
    ) -> AsyncGenerator[str, None]:
        return self._pubsub.ssubscribe(channel, ready_event=ready_event)


def get_redis_manager() -> RedisManager:
    return RedisManager.get_instance()
