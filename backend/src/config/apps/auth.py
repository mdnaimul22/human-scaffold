from __future__ import annotations
from typing import Optional
from pydantic import Field
from pydantic_settings import BaseSettings


class AuthSettings(BaseSettings):
    JWT_SECRET: str = Field(default="super-secret-key-change-me", validation_alias="JWT_SECRET")
    JWT_EXPIRY_HOURS: int = Field(default=24, validation_alias="JWT_EXPIRY_HOURS")
    ACCESS_TOKEN_EXPIRY_MINUTES: int = Field(default=15, validation_alias="ACCESS_TOKEN_EXPIRY_MINUTES")
    REFRESH_TOKEN_EXPIRY_HOURS: int = Field(default=168, validation_alias="REFRESH_TOKEN_EXPIRY_HOURS")
    VERIFY_TOKEN_EXPIRY_HOURS: int = Field(default=24, validation_alias="VERIFY_TOKEN_EXPIRY_HOURS")
    RESET_TOKEN_EXPIRY_HOURS: int = Field(default=1, validation_alias="RESET_TOKEN_EXPIRY_HOURS")

    GOOGLE_CLIENT_ID: Optional[str] = Field(default=None, validation_alias="GOOGLE_CLIENT_ID")
    GOOGLE_CLIENT_SECRET: Optional[str] = Field(default=None, validation_alias="GOOGLE_CLIENT_SECRET")
    GOOGLE_REDIRECT_URI: str = Field(default="http://localhost:8000/api/v1/auth/callback", validation_alias="GOOGLE_REDIRECT_URI")

    FRONTEND_VERIFY_URL: str = Field(default="http://localhost:3000/verify-email", validation_alias="FRONTEND_VERIFY_URL")
    FRONTEND_RESET_URL: str = Field(default="http://localhost:3000/reset-password", validation_alias="FRONTEND_RESET_URL")

    SMTP_HOST: Optional[str] = Field(default=None, validation_alias="SMTP_HOST")
    SMTP_PORT: int = Field(default=587, validation_alias="SMTP_PORT")
    SMTP_USER: Optional[str] = Field(default=None, validation_alias="SMTP_USER")
    SMTP_PASSWORD: Optional[str] = Field(default=None, validation_alias="SMTP_PASSWORD")
    SMTP_FROM_EMAIL: Optional[str] = Field(default=None, validation_alias="SMTP_FROM_EMAIL")
