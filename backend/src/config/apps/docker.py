from __future__ import annotations
from pydantic import Field
from pydantic_settings import BaseSettings


class DockerSettings(BaseSettings):
    CONFIG_FILE: str = Field(..., validation_alias="CONFIG_FILE")
    AUTO_INSTALL: bool = Field(..., validation_alias="AUTO_INSTALL")
    EXTRA_HOSTS: str = Field(..., validation_alias="EXTRA_HOSTS")
    STOP_ON_SHUTDOWN: bool = Field(..., validation_alias="STOP_ON_SHUTDOWN")
    STOP_TIMEOUT_SEC: int = Field(..., ge=1, le=300, validation_alias="STOP_TIMEOUT_SEC")
    PROBE_TIMEOUT_SEC: float = Field(..., ge=0.1, le=10.0, validation_alias="PROBE_TIMEOUT_SEC")
