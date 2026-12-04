from __future__ import annotations
from pydantic import Field
from pydantic_settings import BaseSettings


class DockerSettings(BaseSettings):
    DOCKER_CONFIG_FILE: str = Field(
        default="data/apps/docker/containers.json",
        validation_alias="DOCKER_CONFIG_FILE",
    )
    DOCKER_AUTO_INSTALL: bool = Field(default=False, validation_alias="DOCKER_AUTO_INSTALL")

    DOCKER_DEFAULT_NETWORK: str = Field(default="app-net", validation_alias="DOCKER_DEFAULT_NETWORK")
    DOCKER_DEFAULT_BIND_IP: str = Field(default="127.0.0.1", validation_alias="DOCKER_DEFAULT_BIND_IP")
    DOCKER_EXTRA_HOSTS: str = Field(
        default="host.docker.internal:host-gateway",
        validation_alias="DOCKER_EXTRA_HOSTS",
    )

    DOCKER_STOP_ON_SHUTDOWN: bool = Field(default=False, validation_alias="DOCKER_STOP_ON_SHUTDOWN")
    DOCKER_STOP_TIMEOUT_SEC: int = Field(default=10, ge=1, le=300, validation_alias="DOCKER_STOP_TIMEOUT_SEC")
    DOCKER_PROBE_TIMEOUT_SEC: float = Field(default=0.5, ge=0.1, le=10.0, validation_alias="DOCKER_PROBE_TIMEOUT_SEC")
