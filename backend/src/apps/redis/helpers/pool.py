from __future__ import annotations
import asyncio
import time
from typing import Callable, Optional
import redis.asyncio as aioredis
from src.config import Settings, setup_logger
from src.helpers import ExternalServiceError, retry_async_on_failure
from src.apps.redis.schema import RedisHealth

logger = setup_logger(Settings.LOG_DIR / "redis.log", name="apps.redis.pool")


@retry_async_on_failure(max_attempts=3, initial_wait=0.5, max_wait=2.0, retryable=(Exception,))
async def _ping_with_retry(client: aioredis.Redis) -> None:
    await client.ping()


def sanitize_redis_url(raw_url: str) -> str:
    clean = raw_url.strip()
    if "://" in clean:
        clean = clean.split("://", 1)[1]
    if "@" in clean:
        clean = clean.rsplit("@", 1)[1]
    return clean


def qualify_key(key: str, prefix: str) -> str:
    clean_prefix = prefix.strip()
    if not clean_prefix:
        return key
    tagged = f"{clean_prefix}:"
    if key.startswith(tagged):
        return key
    return f"{tagged}{key}"


def _running_loop() -> Optional[asyncio.AbstractEventLoop]:
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


class RedisPool:
    def __init__(
        self,
        url: Optional[str] = None,
        max_connections: Optional[int] = None,
        key_prefix: Optional[str] = None,
    ) -> None:
        self._url_override = url
        self._max_conn_override = max_connections
        self._prefix_override = key_prefix
        self._pool: Optional[aioredis.BlockingConnectionPool] = None
        self._client: Optional[aioredis.Redis] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._connected: bool = False
        self._rebind_hooks: list[Callable[[], None]] = []

    @property
    def url(self) -> str:
        return self._url_override if self._url_override is not None else Settings.REDIS_URL

    @property
    def max_connections(self) -> int:
        return self._max_conn_override if self._max_conn_override is not None else Settings.REDIS_MAX_CONNECTIONS

    @property
    def key_prefix(self) -> str:
        return self._prefix_override if self._prefix_override is not None else Settings.REDIS_KEY_PREFIX

    @property
    def endpoint(self) -> str:
        return sanitize_redis_url(self.url)

    @property
    def connected(self) -> bool:
        return self._connected and self._client is not None

    def qualify(self, key: str) -> str:
        return qualify_key(key, self.key_prefix)

    def on_rebind(self, hook: Callable[[], None]) -> None:
        if hook not in self._rebind_hooks:
            self._rebind_hooks.append(hook)

    def _notify_rebind(self) -> None:
        for hook in self._rebind_hooks:
            hook()

    def require_client(self) -> aioredis.Redis:
        current_loop = _running_loop()
        if self._client is not None and self._loop is current_loop:
            return self._client
        self._loop = current_loop
        self._notify_rebind()
        self._pool = aioredis.BlockingConnectionPool.from_url(
            self.url,
            max_connections=self.max_connections,
            timeout=Settings.REDIS_POOL_TIMEOUT,
            decode_responses=True,
            socket_timeout=Settings.REDIS_SOCKET_TIMEOUT,
            socket_connect_timeout=Settings.REDIS_CONNECT_TIMEOUT,
            lib_name=None,
            lib_version=None,
        )
        self._client = aioredis.Redis(connection_pool=self._pool)
        return self._client

    async def start(self) -> None:
        client = self.require_client()
        try:
            await _ping_with_retry(client)
            self._connected = True
            logger.info(f"Connected to Redis: {self.endpoint}")
        except Exception as exc:
            logger.error(f"Redis initialization failed on {self.endpoint}: {exc}")
            await self.stop()
            raise ExternalServiceError("Redis", f"Redis connection failed: {exc}") from exc

    async def stop(self) -> None:
        self._connected = False
        self._notify_rebind()
        if self._client is not None:
            try:
                await self._client.aclose()
            except Exception as exc:
                logger.debug(f"Error closing Redis client: {exc}")
            self._client = None
        if self._pool is not None:
            try:
                await self._pool.disconnect()
            except Exception as exc:
                logger.debug(f"Error disconnecting Redis pool: {exc}")
            self._pool = None
        self._loop = None
        logger.info("Redis shutdown complete")

    async def ping(self) -> bool:
        try:
            client = self.require_client()
            ok = bool(await client.ping())
            self._connected = ok
            return ok
        except Exception as exc:
            self._connected = False
            raise ExternalServiceError("Redis", f"Redis ping failed: {exc}") from exc

    async def health(self) -> RedisHealth:
        started = time.perf_counter()
        try:
            client = self.require_client()
            ok = bool(await client.ping())
            elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
            self._connected = ok
            return RedisHealth(healthy=ok, endpoint=self.endpoint, latency_ms=elapsed_ms)
        except Exception as exc:
            self._connected = False
            return RedisHealth(healthy=False, endpoint=self.endpoint, latency_ms=None, error=str(exc))
