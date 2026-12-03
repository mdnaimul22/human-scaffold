from __future__ import annotations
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

    async def publish(self, channel: str, message: str) -> int:
        return await self._pubsub.publish(channel, message)

    def subscribe(self, channel: str) -> AsyncGenerator[str, None]:
        return self._pubsub.subscribe(channel)

    def psubscribe(self, pattern: str) -> AsyncGenerator[tuple[str, str], None]:
        return self._pubsub.psubscribe(pattern)


def get_redis_manager() -> RedisManager:
    return RedisManager.get_instance()
