from __future__ import annotations
import importlib
from typing import TypeVar
from .domain import resolve_domain_symbol

T = TypeVar("T")

_LAZY_MODULES: dict[str, str] = {
    # apps
    "apps": ".apps",
    # apps/auth.py
    "auth_service": ".apps.auth",
    "auth": ".apps.auth",
    # apps/system.py
    "system_service": ".apps.system",
    "system": ".apps.system",
    # apps/sse.py
    "sse_service": ".apps.sse",
    "sse": ".apps.sse",
    # apps/jobs.py
    "jobs_service": ".apps.jobs",
    "jobs": ".apps.jobs",
}

__all__ = list(_LAZY_MODULES.keys())


def __getattr__(name: str) -> T:
    target = _LAZY_MODULES.get(name)
    if target is not None:
        mod: T = importlib.import_module(target, __name__)
        globals()[name] = mod
        return mod
    try:
        return resolve_domain_symbol(name)
    except AttributeError as exc:
        raise AttributeError(f"module '{__name__}' has no attribute '{name}'") from exc
