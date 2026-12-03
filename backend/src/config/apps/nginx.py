from __future__ import annotations
from pydantic import Field
from pydantic_settings import BaseSettings


class NginxSettings(BaseSettings):
    NGINX_RATE_LIMIT_ZONE_SIZE: str = Field(default="10m", validation_alias="NGINX_RATE_LIMIT_ZONE_SIZE")
    NGINX_RATE_LIMIT_RATE: str = Field(default="10r/s", validation_alias="NGINX_RATE_LIMIT_RATE")
    NGINX_RATE_LIMIT_BURST: int = Field(default=20, validation_alias="NGINX_RATE_LIMIT_BURST")
    NGINX_ENABLE_HTTP2: bool = Field(default=True, validation_alias="NGINX_ENABLE_HTTP2")
