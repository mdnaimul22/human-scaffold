from __future__ import annotations
from pydantic import BaseModel, ConfigDict, Field

_NAME_PATTERN = r"^[a-z][a-z0-9_-]{0,63}$"


class SseSourceSpec(BaseModel):
    name: str = Field(..., pattern=_NAME_PATTERN)
    description: str = Field(..., min_length=1, max_length=256)
    event_types: list[str] = Field(default_factory=list)

    model_config = ConfigDict(extra="forbid")


class SseChannelSpec(BaseModel):
    channel: str = Field(..., pattern=_NAME_PATTERN)
    public: bool = Field(default=False)
    sources: list[SseSourceSpec] = Field(default_factory=list)

    model_config = ConfigDict(extra="forbid")


class SseChannelsConfig(BaseModel):
    channels: list[SseChannelSpec] = Field(default_factory=list)

    model_config = ConfigDict(extra="forbid")


class SseEnvelope(BaseModel):
    id: str = Field(..., min_length=1, max_length=64)
    channel: str = Field(..., pattern=_NAME_PATTERN)
    source: str = Field(..., pattern=_NAME_PATTERN)
    event_type: str = Field(..., min_length=1, max_length=64)
    entity_id: str = Field(default="")
    scope: str = Field(default="")
    ts: str = Field(..., min_length=1)
    meta: dict[str, str | int | float | bool] = Field(default_factory=dict)

    model_config = ConfigDict(extra="forbid")


class SseStats(BaseModel):
    running: bool
    active_connections: int = Field(ge=0)
    max_connections: int = Field(ge=1)
    channels: dict[str, int]
    sources: dict[str, list[str]]

    model_config = ConfigDict(extra="forbid")
