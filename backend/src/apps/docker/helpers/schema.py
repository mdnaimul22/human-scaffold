from __future__ import annotations
from enum import Enum
from typing import Optional
from pydantic import BaseModel, Field, TypeAdapter, field_validator

class ContainerStatus(str, Enum):
    RUNNING = "running"
    STOPPED = "stopped"
    MISSING = "missing"
    FAILED = "failed"
    UNKNOWN = "unknown"

class ContainerSpec(BaseModel):
    name: str = Field(..., min_length=1)
    image: str = Field(..., min_length=1)
    port: Optional[int] = None
    host_port: Optional[int] = None
    bind_ip: str = Field(..., min_length=1)
    network_mode: str = Field(..., min_length=1)
    restart_policy: str = Field(..., min_length=1)
    command: Optional[str] = None
    environment: dict[str, str] = Field(default_factory=dict)
    volumes: dict[str, str] = Field(default_factory=dict)
    extra_hosts: list[str] = Field(default_factory=list)
    stop_grace_period: Optional[int] = Field(default=None, ge=1, le=300)
    enabled: bool
    background_pull: bool

    @field_validator("name", "image", "bind_ip", "network_mode", "restart_policy")
    @classmethod
    def _strip_required_str(cls, val: str) -> str:
        clean = val.strip()
        if not clean:
            raise ValueError("must not be empty or whitespace")
        return clean

class ContainerState(BaseModel):
    name: str
    status: ContainerStatus
    port_open: bool
    is_running: bool
    details: str = ""

CONTAINER_SPECS_ADAPTER: TypeAdapter[list[ContainerSpec]] = TypeAdapter(list[ContainerSpec])
CONTAINER_SPEC_ADAPTER: TypeAdapter[ContainerSpec] = TypeAdapter(ContainerSpec)
