from __future__ import annotations
from pydantic import BaseModel, ConfigDict, Field


class RedisStats(BaseModel):
    connected: bool
    endpoint: str
    max_connections: int = Field(ge=4, le=2048)
    key_prefix: str = Field(default="")
    cached_scripts: int = Field(default=0, ge=0)

    model_config = ConfigDict(extra="forbid")


class RedisHealth(BaseModel):
    healthy: bool
    endpoint: str
    latency_ms: float | None = Field(default=None, ge=0.0)
    error: str | None = Field(default=None)

    model_config = ConfigDict(extra="forbid")
