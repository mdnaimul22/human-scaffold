from __future__ import annotations
from pydantic import Field
from pydantic_settings import BaseSettings


class RedisSettings(BaseSettings):
    REDIS_URL: str = Field(default="redis://127.0.0.1:6379/0", validation_alias="REDIS_URL")
    REDIS_MAX_CONNECTIONS: int = Field(default=128, ge=4, le=2048, validation_alias="REDIS_MAX_CONNECTIONS")
    REDIS_SOCKET_TIMEOUT: float = Field(default=5.0, ge=0.5, le=60.0, validation_alias="REDIS_SOCKET_TIMEOUT")
    REDIS_CONNECT_TIMEOUT: float = Field(default=5.0, ge=0.5, le=60.0, validation_alias="REDIS_CONNECT_TIMEOUT")
    REDIS_POOL_TIMEOUT: float = Field(default=5.0, ge=0.5, le=60.0, validation_alias="REDIS_POOL_TIMEOUT")
    REDIS_KEY_PREFIX: str = Field(default="", pattern=r"^[a-zA-Z0-9_-]{0,32}$", validation_alias="REDIS_KEY_PREFIX")
