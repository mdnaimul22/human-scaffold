from __future__ import annotations
from .auth import router as auth_router
from .jobs import router as jobs_router
from .sse import router as sse_router
from .system import router as system_router

__all__ = ["auth_router", "jobs_router", "sse_router", "system_router"]
