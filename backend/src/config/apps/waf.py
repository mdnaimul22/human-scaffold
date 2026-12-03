from __future__ import annotations
from pydantic import Field
from pydantic_settings import BaseSettings


class WafSettings(BaseSettings):
    WAF_ALLOWED_PREFIXES: str = Field(
        default="/api/v1/,/health,/docs,/openapi.json,/_next/,/favicon,/static/",
        validation_alias="WAF_ALLOWED_PREFIXES",
    )
    WAF_HIGH_CAPACITY_PREFIXES: str = Field(
        default="/_next/,/static/,/favicon.ico",
        validation_alias="WAF_HIGH_CAPACITY_PREFIXES",
    )
