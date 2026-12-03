from __future__ import annotations
from pydantic import Field
from pydantic_settings import BaseSettings


class SseSettings(BaseSettings):
    SSE_PING_INTERVAL_SEC: int = Field(default=15, ge=1, le=300, validation_alias="SSE_PING_INTERVAL_SEC")
    SSE_SEND_TIMEOUT_SEC: float = Field(default=30.0, ge=1.0, le=300.0, validation_alias="SSE_SEND_TIMEOUT_SEC")
    SSE_MAX_CONNECTIONS: int = Field(default=200, ge=1, le=10000, validation_alias="SSE_MAX_CONNECTIONS")
    SSE_QUEUE_MAXSIZE: int = Field(default=128, ge=8, le=4096, validation_alias="SSE_QUEUE_MAXSIZE")
    SSE_SHUTDOWN_GRACE_SEC: float = Field(default=3.0, ge=0.1, le=30.0, validation_alias="SSE_SHUTDOWN_GRACE_SEC")
    SSE_REDIS_PREFIX: str = Field(
        default="sse",
        pattern=r"^[a-z][a-z0-9_-]{0,31}$",
        validation_alias="SSE_REDIS_PREFIX",
    )
    SSE_CHANNELS_FILE: str = Field(
        default="data/apps/sse/channels.json",
        validation_alias="SSE_CHANNELS_FILE",
    )
    SSE_SCOPED_PUBSUB: bool = Field(default=True, validation_alias="SSE_SCOPED_PUBSUB")
    SSE_SHARDED_PUBSUB: bool = Field(default=False, validation_alias="SSE_SHARDED_PUBSUB")
