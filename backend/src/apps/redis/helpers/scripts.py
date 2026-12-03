from __future__ import annotations
from typing import Optional
import redis.asyncio as aioredis
from pydantic import TypeAdapter, ValidationError as PydanticValidationError
from src.helpers import ExternalServiceError, ValidationError
from .pool import RedisPool

_INT_LIST_ADAPTER = TypeAdapter(list[int])

_DEDUP_ACQUIRE_LUA = (
    "local current = redis.call('GET', KEYS[1])\n"
    "if current then\n"
    "    return {0, current}\n"
    "else\n"
    "    redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])\n"
    "    return {1, ARGV[1]}\n"
    "end"
)

_DEDUP_RELEASE_LUA = (
    "if redis.call('GET', KEYS[1]) == ARGV[1] then\n"
    "    return redis.call('DEL', KEYS[1])\n"
    "else\n"
    "    return 0\n"
    "end"
)

_QUOTA_ACQUIRE_LUA = (
    "local n = #KEYS\n"
    "for i = 1, n do\n"
    "    local cur = tonumber(redis.call('GET', KEYS[i]) or '0')\n"
    "    local lim = tonumber(ARGV[i])\n"
    "    if cur >= lim then\n"
    "        return {0, i}\n"
    "    end\n"
    "end\n"
    "local ttl = tonumber(ARGV[n + 1])\n"
    "for i = 1, n do\n"
    "    redis.call('INCR', KEYS[i])\n"
    "    if ttl and ttl > 0 then\n"
    "        redis.call('EXPIRE', KEYS[i], ttl)\n"
    "    end\n"
    "end\n"
    "return {1, 0}"
)

_QUOTA_RELEASE_LUA = (
    "for i = 1, #KEYS do\n"
    "    local cur = tonumber(redis.call('GET', KEYS[i]) or '0')\n"
    "    if cur > 1 then\n"
    "        redis.call('DECR', KEYS[i])\n"
    "    else\n"
    "        redis.call('DEL', KEYS[i])\n"
    "    end\n"
    "end\n"
    "return 1"
)


class RedisScripts:
    def __init__(self, pool: RedisPool) -> None:
        self._pool = pool
        self._cache: dict[str, aioredis.commands.core.AsyncScript] = {}
        self._pool.on_rebind(self.clear)

    @property
    def cached_count(self) -> int:
        return len(self._cache)

    def clear(self) -> None:
        self._cache.clear()

    def _compile(self, client: aioredis.Redis, script: str) -> aioredis.commands.core.AsyncScript:
        compiled = self._cache.get(script)
        if compiled is None:
            compiled = client.register_script(script)
            self._cache[script] = compiled
        return compiled

    async def eval_int_list(
        self,
        script: str,
        keys: tuple[str, ...],
        args: tuple[str, ...],
    ) -> list[int]:
        client = self._pool.require_client()
        qualified_keys = [self._pool.qualify(k) for k in keys]
        try:
            compiled = self._compile(client, script)
            raw = await compiled(keys=qualified_keys, args=list(args))
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis script execution failed: {exc}") from exc
        try:
            return _INT_LIST_ADAPTER.validate_python(raw)
        except PydanticValidationError as exc:
            raise ValidationError(f"Invalid Redis Lua int-list return: {exc}") from exc

    async def acquire_dedup(self, key: str, value: str, ex: int = 600) -> tuple[bool, Optional[str]]:
        client = self._pool.require_client()
        qualified = self._pool.qualify(key)
        try:
            compiled = self._compile(client, _DEDUP_ACQUIRE_LUA)
            raw = await compiled(keys=[qualified], args=[value, str(ex)])
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis acquire_dedup failed for '{key}': {exc}") from exc
        match raw:
            case [success_val, owner_val]:
                owner = str(owner_val) if owner_val is not None else None
                return bool(success_val), owner
            case _:
                raise ValidationError(f"Unexpected acquire_dedup payload for '{key}'")

    async def release_dedup(self, key: str, expected_value: str) -> bool:
        client = self._pool.require_client()
        qualified = self._pool.qualify(key)
        try:
            compiled = self._compile(client, _DEDUP_RELEASE_LUA)
            raw = await compiled(keys=[qualified], args=[expected_value])
            return bool(raw)
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis release_dedup failed for '{key}': {exc}") from exc

    async def acquire_concurrency_quota(
        self,
        keys: tuple[str, ...],
        limits: tuple[int, ...],
        ttl: int = 1860,
    ) -> tuple[bool, int]:
        if not keys or len(keys) != len(limits):
            raise ValidationError("keys and limits must be non-empty and equal length")
        client = self._pool.require_client()
        qualified = [self._pool.qualify(k) for k in keys]
        args = [str(lim) for lim in limits] + [str(ttl)]
        try:
            compiled = self._compile(client, _QUOTA_ACQUIRE_LUA)
            raw = await compiled(keys=qualified, args=args)
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis acquire_concurrency_quota failed: {exc}") from exc
        match raw:
            case [allowed, rejected_idx]:
                return bool(allowed), int(rejected_idx)
            case _:
                raise ValidationError("Unexpected acquire_concurrency_quota payload")

    async def release_concurrency_quota(self, keys: tuple[str, ...]) -> None:
        if not keys:
            return
        client = self._pool.require_client()
        qualified = [self._pool.qualify(k) for k in keys]
        try:
            compiled = self._compile(client, _QUOTA_RELEASE_LUA)
            await compiled(keys=qualified, args=[])
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis release_concurrency_quota failed: {exc}") from exc
