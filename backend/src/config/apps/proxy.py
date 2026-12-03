from __future__ import annotations
from pydantic import Field
from pydantic_settings import BaseSettings


class ProxySettings(BaseSettings):
    PROXY_CONFIG_FILE: str = Field(default="env/.proxy", validation_alias="PROXY_CONFIG_FILE")
    PROXY_MANAGER: bool = Field(default=False, validation_alias="PROXY_MANAGER")
    PROXY: bool = Field(default=False, validation_alias="PROXY")
    PROXY_PROVIDER: str = Field(default="webshare", validation_alias="PROXY_PROVIDER")
    PROXY_CACHE_PATH: str = Field(default="data/providers/proxy/proxies.json", validation_alias="PROXY_CACHE_PATH")
    PROXY_STATE_PATH: str = Field(default="data/providers/proxy/state.json", validation_alias="PROXY_STATE_PATH")

    PROXY_REFRESH_INTERVAL_SEC: float = Field(default=3600.0, ge=10.0, le=86400.0, validation_alias="PROXY_REFRESH_INTERVAL_SEC")
    PROXY_POLL_INTERVAL_SEC: float = Field(default=30.0, ge=0.5, le=300.0, validation_alias="PROXY_POLL_INTERVAL_SEC")
    PROXY_REQUEST_TIMEOUT_SEC: float = Field(default=30.0, ge=1.0, le=120.0, validation_alias="PROXY_REQUEST_TIMEOUT_SEC")
    PROXY_COOLDOWN_SEC: float = Field(default=120.0, ge=1.0, le=3600.0, validation_alias="PROXY_COOLDOWN_SEC")
    PROXY_MAX_FAILURES: int = Field(default=3, ge=1, le=20, validation_alias="PROXY_MAX_FAILURES")
    PROXY_STATIC_URLS: str = Field(default="", validation_alias="PROXY_STATIC_URLS")
    WEBSHARE_TOKEN: str = Field(default="", validation_alias="WEBSHARE_TOKEN")
    WEBSHARE_API_URL: str = Field(default="", validation_alias="WEBSHARE_API_URL")
