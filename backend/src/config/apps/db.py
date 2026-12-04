from __future__ import annotations
from pydantic import Field
from pydantic_settings import BaseSettings


class DatabaseSettings(BaseSettings):
    DATABASE_URL: str = Field(
        default="postgresql+asyncpg://app:app@127.0.0.1:5432/app",
        validation_alias="DATABASE_URL",
    )
    DATABASE_READ_URLS: str = Field(default="", validation_alias="DATABASE_READ_URLS")
    DATABASE_SHARD_URLS: str = Field(default="", validation_alias="DATABASE_SHARD_URLS")
    DATABASE_POOL_SIZE: int = Field(default=10, ge=1, le=200, validation_alias="DATABASE_POOL_SIZE")
    DATABASE_MAX_OVERFLOW: int = Field(default=20, ge=0, le=400, validation_alias="DATABASE_MAX_OVERFLOW")
    DATABASE_POOL_TIMEOUT_SEC: float = Field(default=30.0, ge=1.0, le=300.0, validation_alias="DATABASE_POOL_TIMEOUT_SEC")
    DATABASE_POOL_RECYCLE_SEC: int = Field(default=1800, ge=60, le=86400, validation_alias="DATABASE_POOL_RECYCLE_SEC")
    DATABASE_STATEMENT_TIMEOUT_MS: int = Field(default=15000, ge=0, le=300000, validation_alias="DATABASE_STATEMENT_TIMEOUT_MS")
    DATABASE_USE_PGBOUNCER: bool = Field(default=False, validation_alias="DATABASE_USE_PGBOUNCER")

    DOCKER_NETWORK: str = Field(default="app-net", validation_alias="DOCKER_NETWORK")
    DOCKER_BIND_IP: str = Field(default="127.0.0.1", validation_alias="DOCKER_BIND_IP")
    DOCKER_POSTGRES_PORT: int = Field(default=5432, ge=1, le=65535, validation_alias="DOCKER_POSTGRES_PORT")
    DOCKER_REDIS_PORT: int = Field(default=6379, ge=1, le=65535, validation_alias="DOCKER_REDIS_PORT")
    DOCKER_DBX_ENABLED: bool = Field(default=False, validation_alias="DOCKER_DBX_ENABLED")
    DOCKER_DBX_PORT: int = Field(default=4224, ge=1, le=65535, validation_alias="DOCKER_DBX_PORT")
    DBX_PASSWORD: str = Field(default="changeme", validation_alias="DBX_PASSWORD")
