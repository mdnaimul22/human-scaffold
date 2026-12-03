from __future__ import annotations
from pathlib import Path
from typing import Optional
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from .apps import discover_app_settings
from .domain import discover_domain_settings
from .dotenv import discover_env_files, load_dotenv
from .paths import PROJECT_ROOT

load_dotenv()


class BaseAppSettings(BaseSettings):
    # Project
    PROJECT_NAME: str = Field(default="App", validation_alias="PROJECT_NAME")
    VERSION: str = Field(default="1.0.0", validation_alias="APP_VERSION")
    ENV: str = Field(default="development", validation_alias="APP_ENV")

    # Directories
    RAW_LOG_DIR: str = Field(default="logs", validation_alias="LOG_DIR")
    RAW_DATA_DIR: str = Field(default="data", validation_alias="DATA_DIR")
    RAW_TEMP_DIR: str = Field(default="tmp", validation_alias="TEMP_DIR")

    # Server & Domains
    API_HOST: str = Field(default="127.0.0.1", validation_alias="API_HOST")
    API_PORT: int = Field(default=8000, validation_alias="API_PORT")
    APP_RELOAD: bool = Field(default=False, validation_alias="APP_RELOAD")
    FRONTEND_URL: str = Field(default="http://localhost:3000", validation_alias="FRONTEND_URL")
    FRONTEND_PORT: int = Field(default=3000, validation_alias="FRONTEND_PORT")
    BACKEND_DOMAIN: str = Field(default="127.0.0.1", validation_alias="BACKEND_DOMAIN")
    FRONTEND_DOMAIN: str = Field(default="localhost", validation_alias="FRONTEND_DOMAIN")

    # CORS & Verification
    EXTRA_CORS_ORIGINS: str = Field(default="", validation_alias="EXTRA_CORS_ORIGINS")
    ALLOWED_REDIRECT_HOSTS: str = Field(default="", validation_alias="ALLOWED_REDIRECT_HOSTS")
    PUBLIC_URL: Optional[str] = Field(default=None, validation_alias="PUBLIC_URL")
    SSL_EMAIL: str = Field(default="", validation_alias="SSL_EMAIL")
    GOOGLE_VERIFICATION_CODE: str = Field(default="", validation_alias="GOOGLE_VERIFICATION_CODE")

    @property
    def resolved_tunnel_port(self) -> int:
        port = self.__dict__.get("TUNNEL_TARGET_PORT", 0)
        return int(port) if port and int(port) > 0 else self.API_PORT

    @property
    def LOG_DIR(self) -> Path:
        return PROJECT_ROOT.safe_resolve(self.RAW_LOG_DIR)

    @property
    def DATA_DIR(self) -> Path:
        return PROJECT_ROOT.safe_resolve(self.RAW_DATA_DIR)

    @property
    def TEMP_DIR(self) -> Path:
        return PROJECT_ROOT.safe_resolve(self.RAW_TEMP_DIR)

    @property
    def is_production(self) -> bool:
        return self.ENV.lower() == "production"

    @property
    def is_development(self) -> bool:
        return self.ENV.lower() == "development"

    @property
    def is_testing(self) -> bool:
        return self.ENV.lower() == "testing"

    model_config = SettingsConfigDict(
        env_file=discover_env_files(),
        env_file_encoding="utf-8",
        extra="allow",
        case_sensitive=True,
        populate_by_name=True,
    )


def build_settings_class(
    apps_root: str = "src/config/apps",
    domain_root: str = "src/config/domain",
) -> type[BaseAppSettings]:
    app_classes = discover_app_settings(apps_root)
    domain_classes = discover_domain_settings(domain_root)
    if not app_classes and not domain_classes:
        return BaseAppSettings
    bases: tuple[type[BaseSettings], ...] = (*domain_classes, *app_classes, BaseAppSettings)
    return type("ComposedAppSettings", bases, {"model_config": BaseAppSettings.model_config})


AppSettings = build_settings_class()
Settings = AppSettings()
