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
