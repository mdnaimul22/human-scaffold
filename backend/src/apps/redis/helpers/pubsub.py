from __future__ import annotations
import asyncio
from typing import AsyncGenerator, Optional
from src.config import Settings, setup_logger
from src.helpers import ExternalServiceError
from .pool import RedisPool

logger = setup_logger(Settings.LOG_DIR / "redis.log", name="apps.redis.pubsub")


class RedisPubSub:
    def __init__(self, pool: RedisPool) -> None:
        self._pool = pool

    async def publish(self, channel: str, message: str) -> int:
        client = self._pool.require_client()
        qualified = self._pool.qualify(channel)
        try:
            return int(await client.publish(qualified, message))
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis publish failed on '{channel}': {exc}") from exc

    async def subscribe(
        self,
        channel: str,
        *,
        ready_event: Optional[asyncio.Event] = None,
    ) -> AsyncGenerator[str, None]:
        client = self._pool.require_client()
        qualified = self._pool.qualify(channel)
        pubsub = client.pubsub()
        try:
            await pubsub.subscribe(qualified)
            if ready_event is not None:
                ready_event.set()
            while True:
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg and msg.get("type") == "message":
                    data = msg.get("data")
                    if data is not None:
                        yield str(data)
        except asyncio.CancelledError:
            return
        except Exception as exc:
            logger.error(f"Redis subscribe error on '{channel}': {exc}")
            raise ExternalServiceError("Redis", f"Redis subscribe failed on '{channel}': {exc}") from exc
        finally:
            try:
                await pubsub.unsubscribe(qualified)
                await pubsub.aclose()
            except Exception as close_err:
                logger.debug(f"PubSub close error on '{channel}': {close_err}")

    async def psubscribe(
        self,
        pattern: str,
        *,
        ready_event: Optional[asyncio.Event] = None,
    ) -> AsyncGenerator[tuple[str, str], None]:
        client = self._pool.require_client()
        qualified = self._pool.qualify(pattern)
        pubsub = client.pubsub()
        try:
            await pubsub.psubscribe(qualified)
            if ready_event is not None:
                ready_event.set()
            while True:
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg and msg.get("type") == "pmessage":
                    msg_ch = msg.get("channel")
                    data = msg.get("data")
                    if msg_ch is not None and data is not None:
                        yield str(msg_ch), str(data)
        except asyncio.CancelledError:
            return
        except Exception as exc:
            logger.error(f"Redis psubscribe error on '{pattern}': {exc}")
            raise ExternalServiceError("Redis", f"Redis psubscribe failed on '{pattern}': {exc}") from exc
        finally:
            try:
                await pubsub.punsubscribe(qualified)
                await pubsub.aclose()
            except Exception as close_err:
                logger.debug(f"PubSub pclose error on '{pattern}': {close_err}")

    async def spublish(self, channel: str, message: str) -> int:
        client = self._pool.require_client()
        qualified = self._pool.qualify(channel)
        try:
            return int(await client.spublish(qualified, message))
        except Exception as exc:
            raise ExternalServiceError("Redis", f"Redis spublish failed on '{channel}': {exc}") from exc

    async def ssubscribe(
        self,
        channel: str,
        *,
        ready_event: Optional[asyncio.Event] = None,
    ) -> AsyncGenerator[str, None]:
        client = self._pool.require_client()
        qualified = self._pool.qualify(channel)
        pubsub = client.pubsub()
        try:
            await pubsub.ssubscribe(qualified)
            if ready_event is not None:
                ready_event.set()
            while True:
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg and msg.get("type") == "smessage":
                    data = msg.get("data")
                    if data is not None:
                        yield str(data)
        except asyncio.CancelledError:
            return
        except Exception as exc:
            logger.error(f"Redis ssubscribe error on '{channel}': {exc}")
            raise ExternalServiceError("Redis", f"Redis ssubscribe failed on '{channel}': {exc}") from exc
        finally:
            try:
                await pubsub.sunsubscribe(qualified)
                await pubsub.aclose()
            except Exception as close_err:
                logger.debug(f"PubSub sclose error on '{channel}': {close_err}")
