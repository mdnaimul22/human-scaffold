from __future__ import annotations
from typing import TypeVar
from src.apps.auth import get_current_user, get_optional_user
from .apps import auth_router, jobs_router, sse_router, system_router
from .domain import domain_routers, resolve_domain_symbol

T = TypeVar("T")

__all__ = [
    "auth_router",
    "jobs_router",
    "sse_router",
    "system_router",
    "domain_routers",
    "get_current_user",
    "get_optional_user",
]


def __getattr__(name: str) -> T:
    try:
        return resolve_domain_symbol(name)
    except AttributeError as exc:
        raise AttributeError(f"module '{__name__}' has no attribute '{name}'") from exc
