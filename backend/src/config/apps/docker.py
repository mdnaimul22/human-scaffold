from __future__ import annotations
from pydantic import Field
from pydantic_settings import BaseSettings


class DockerSettings(BaseSettings):
    CONFIG_FILE: str = Field(
        default="data/apps/docker/containers.json",
        validation_alias="CONFIG_FILE",
    )
    AUTO_INSTALL: bool = Field(default=False, validation_alias="AUTO_INSTALL")

    DEFAULT_NETWORK: str = Field(default="app-net", validation_alias="DEFAULT_NETWORK")
    DEFAULT_BIND_IP: str = Field(default="127.0.0.1", validation_alias="DEFAULT_BIND_IP")
    EXTRA_HOSTS: str = Field(
        default="host.docker.internal:host-gateway",
        validation_alias="EXTRA_HOSTS",
    )

    STOP_ON_SHUTDOWN: bool = Field(default=False, validation_alias="STOP_ON_SHUTDOWN")
    STOP_TIMEOUT_SEC: int = Field(default=10, ge=1, le=300, validation_alias="STOP_TIMEOUT_SEC")
    PROBE_TIMEOUT_SEC: float = Field(default=0.5, ge=0.1, le=10.0, validation_alias="PROBE_TIMEOUT_SEC")
