from __future__ import annotations
from pydantic import Field
from pydantic_settings import BaseSettings


class TunnelSettings(BaseSettings):
    TUNNEL_CONFIG_FILE: str = Field(default="env/.tunnel", validation_alias="TUNNEL_CONFIG_FILE")
    TUNNEL_MANAGER: bool = Field(default=False, validation_alias="TUNNEL_MANAGER")
    TUNNEL: bool = Field(default=False, validation_alias="TUNNEL")
    TUNNEL_PROVIDER: str = Field(default="cloudflared", validation_alias="TUNNEL_PROVIDER")
    TUNNEL_TARGET_HOST: str = Field(default="127.0.0.1", validation_alias="TUNNEL_TARGET_HOST")
    TUNNEL_TARGET_PORT: int = Field(default=0, ge=0, le=65535, validation_alias="TUNNEL_TARGET_PORT")

    TUNNEL_AUTO_INSTALL: bool = Field(default=True, validation_alias="TUNNEL_AUTO_INSTALL")
    TUNNEL_AUTO_RESTART: bool = Field(default=True, validation_alias="TUNNEL_AUTO_RESTART")
    TUNNEL_POLL_INTERVAL_SEC: float = Field(default=5.0, ge=0.5, le=300.0, validation_alias="TUNNEL_POLL_INTERVAL_SEC")
    TUNNEL_START_TIMEOUT_SEC: float = Field(default=45.0, ge=5.0, le=600.0, validation_alias="TUNNEL_START_TIMEOUT_SEC")
    TUNNEL_MAX_RESTARTS: int = Field(default=5, ge=0, le=50, validation_alias="TUNNEL_MAX_RESTARTS")

    TUNNEL_CLOUDFLARE_TOKEN: str = Field(default="", validation_alias="TUNNEL_CLOUDFLARE_TOKEN")
    TUNNEL_CLOUDFLARE_HOSTNAME: str = Field(default="", validation_alias="TUNNEL_CLOUDFLARE_HOSTNAME")
    TUNNEL_TAILSCALE_AUTHKEY: str = Field(default="", validation_alias="TUNNEL_TAILSCALE_AUTHKEY")
    TUNNEL_TAILSCALE_HTTPS_PORT: int = Field(default=443, ge=1, le=65535, validation_alias="TUNNEL_TAILSCALE_HTTPS_PORT")
