from __future__ import annotations
import inspect
import json
from collections.abc import Awaitable, Callable, Sequence
from typing import Optional
from sse_starlette import EventSourceResponse
from starlette.requests import Request
from src.apps.auth import decode_token_claims
from src.apps.jobs import JobManager, get_job_manager
from src.apps.redis import get_redis_manager
from src.apps.sse import SseEnvelope, SseManager, SseSourceSpec, SseStats, get_sse_manager
from src.apps.system import SystemManager, get_system_manager
from src.config import Settings, setup_logger
from src.helpers import AuthenticationError, NotFoundError, PermissionDeniedError

logger = setup_logger(Settings.LOG_DIR / "service.log", name="services.apps.sse")

ChannelGuard = Callable[[Request, str], Awaitable[Optional[str]] | Optional[str]]

_ACCESS_GUARDS: dict[str, ChannelGuard] = {}
_PUBLIC_CHANNELS: set[str] = set()
_SYSTEM_SSE_SOURCES: tuple[SseSourceSpec, ...] = (
    SseSourceSpec(
        name="load",
        description="Host CPU/RAM load level transitions (normal, elevated, critical, emergency)",
        event_types=["transition"],
    ),
    SseSourceSpec(
        name="gpu",
        description="GPU health state transitions and hardware anomalies",
        event_types=["transition", "anomaly"],
    ),
    SseSourceSpec(
        name="breaker",
        description="Hardware device circuit breaker state transitions",
        event_types=["opened", "half_open", "closed"],
    ),
    SseSourceSpec(
        name="heartbeat",
        description="Periodic system telemetry and lease commitment snapshots",
        event_types=["snapshot"],
    ),
)


def _extract_bearer_token(request: Request) -> Optional[str]:
    auth_header = request.headers.get("authorization", "").strip()
    if auth_header.lower().startswith("bearer "):
        tok = auth_header[7:].strip()
        if tok:
            return tok
    cookie_tok = request.cookies.get("access_token", "").strip()
    if cookie_tok:
        return cookie_tok[7:].strip() if cookie_tok.lower().startswith("bearer ") else cookie_tok
    query_tok = request.query_params.get("token", "").strip()
    if query_tok:
        return query_tok[7:].strip() if query_tok.lower().startswith("bearer ") else query_tok
    return None


def clear_sse_guards() -> None:
    _ACCESS_GUARDS.clear()
    _PUBLIC_CHANNELS.clear()


class EventStreamService:
    def __init__(self, sse: Optional[SseManager] = None) -> None:
        self._sse_override = sse

    def _manager(self) -> SseManager:
        return self._sse_override if self._sse_override is not None else get_sse_manager()

    def register_channel(
        self,
        channel: str,
        sources: Sequence[SseSourceSpec],
        *,
        public: bool = False,
        guard: Optional[ChannelGuard] = None,
    ) -> list[SseSourceSpec]:
        manager = self._manager()
        registered: list[SseSourceSpec] = []
        for spec in sources:
            registered.append(manager.register_source(channel, spec))
        clean = channel.strip().lower()
        if public:
            _PUBLIC_CHANNELS.add(clean)
        if guard is not None:
            _ACCESS_GUARDS[clean] = guard
        return registered

    def register_access_guard(self, channel: str, guard: ChannelGuard) -> None:
        _ACCESS_GUARDS[channel.strip().lower()] = guard

    def clear_access_guard(self, channel: str) -> None:
        clean = channel.strip().lower()
        _ACCESS_GUARDS.pop(clean, None)
        _PUBLIC_CHANNELS.discard(clean)

    def mark_public_channel(self, channel: str, public: bool = True) -> None:
        clean = channel.strip().lower()
        if public:
            _PUBLIC_CHANNELS.add(clean)
        else:
            _PUBLIC_CHANNELS.discard(clean)

    def is_public_channel(self, channel: str) -> bool:
        clean = channel.strip().lower()
        return clean in _PUBLIC_CHANNELS or self._manager().is_public(clean)

    async def authorize_request(self, request: Request, channel: str, scope: str = "") -> str:
        clean = channel.strip().lower()
        clean_scope = scope.strip()
        guard = _ACCESS_GUARDS.get(clean)
        if guard is not None:
            outcome = guard(request, scope)
            enforced = await outcome if inspect.isawaitable(outcome) else outcome
            return enforced.strip() if enforced is not None else clean_scope
        if self.is_public_channel(clean):
            return clean_scope
        token = _extract_bearer_token(request)
        if not token:
            raise AuthenticationError("Authentication required for SSE channel")
        claims = decode_token_claims(token, expected_type="access")
        is_admin = claims.tier == "admin" or "admin" in claims.scopes or "*" in claims.scopes
        if clean_scope and not is_admin and clean_scope != claims.sub:
            raise PermissionDeniedError("Not authorized for requested SSE channel scope")
        return clean_scope

    def register_jobs_guard(self, job_manager: Optional[JobManager] = None) -> None:
        async def _guard(request: Request, scope: str) -> str:
            return await jobs_channel_guard(request, scope, job_manager=job_manager)

        self.register_access_guard("jobs", _guard)

    def register_system_guard(self) -> None:
        def _guard(request: Request, scope: str) -> str:
            return system_channel_guard(request, scope)

        self.register_access_guard("system", _guard)

    def bind_system_events(self, system_manager: Optional[SystemManager] = None) -> None:
        manager = self._manager()
        if not manager.list_sources("system").get("system"):
            for spec in _SYSTEM_SSE_SOURCES:
                manager.register_source("system", spec)
        self.register_system_guard()
        sm = system_manager if system_manager is not None else get_system_manager()

        async def _on_system_event(
            source: str,
            event_type: str,
            entity_id: str,
            meta: dict[str, str | int | float | bool],
        ) -> None:
            await self.emit(
                "system",
                source,
                event_type,
                entity_id=entity_id,
                scope=entity_id,
                meta=meta,
            )

        sm.set_event_hook(_on_system_event)

    def list_channels(self) -> dict[str, list[SseSourceSpec]]:
        return self._manager().list_sources()

    def list_sources(self, channel: str) -> list[SseSourceSpec]:
        clean = channel.strip().lower()
        return self._manager().list_sources(clean).get(clean, [])

    async def emit(
        self,
        channel: str,
        source: str,
        event_type: str,
        entity_id: str = "",
        scope: str = "",
        meta: Optional[dict[str, str | int | float | bool]] = None,
    ) -> Optional[SseEnvelope]:
        try:
            return await self._manager().publish(
                channel,
                source,
                event_type,
                entity_id=entity_id,
                scope=scope,
                meta=meta,
            )
        except Exception as exc:
            logger.warning(f"SSE emit skipped for '{channel}:{source}.{event_type}': {exc}")
            return None

    def create_stream(
        self,
        request: Request,
        channel: str,
        sources: Optional[list[str]] = None,
        scope: str = "",
    ) -> EventSourceResponse:
        return self._manager().create_response(request, channel, sources=sources, scope=scope.strip())

    def get_stats(self) -> SseStats:
        return self._manager().stats()


class ChannelEventStream:
    def __init__(
        self,
        channel: str,
        sources: Sequence[SseSourceSpec],
        *,
        sse: Optional[SseManager] = None,
        public: bool = False,
        guard: Optional[ChannelGuard] = None,
    ) -> None:
        self.channel = channel.strip().lower()
        self._service = EventStreamService(sse=sse)
        self._service.register_channel(self.channel, sources, public=public, guard=guard)

    def list_sources(self) -> list[SseSourceSpec]:
        return self._service.list_sources(self.channel)

    async def emit(
        self,
        source: str,
        event_type: str,
        entity_id: str = "",
        scope: str = "",
        meta: Optional[dict[str, str | int | float | bool]] = None,
    ) -> Optional[SseEnvelope]:
        return await self._service.emit(
            self.channel,
            source,
            event_type,
            entity_id=entity_id,
            scope=scope,
            meta=meta,
        )

    def create_stream(
        self,
        request: Request,
        sources: Optional[list[str]] = None,
        scope: str = "",
    ) -> EventSourceResponse:
        return self._service.create_stream(request, self.channel, sources=sources, scope=scope)


async def _lookup_job_owner(job_id: str, job_manager: Optional[JobManager] = None) -> tuple[bool, Optional[str]]:
    jm = job_manager if job_manager is not None else get_job_manager()
    job = jm.get(job_id)
    if job is not None:
        return True, job.user_id
    redis = get_redis_manager()
    if not redis.connected:
        return False, None
    raw = await redis.get(f"job:state:{job_id}")
    if raw is None:
        return False, None
    try:
        parsed = json.loads(raw)
    except (json.JSONDecodeError, ValueError):
        return True, None
    meta = parsed.get("metadata")
    owner_val = parsed.get("user_id") or (meta.get("user_id") if type(meta) is dict else None)
    return True, (str(owner_val) if owner_val else None)


async def jobs_channel_guard(
    request: Request,
    scope: str,
    *,
    job_manager: Optional[JobManager] = None,
) -> str:
    token = _extract_bearer_token(request)
    if not token:
        raise AuthenticationError("Authentication required for jobs SSE channel")
    claims = decode_token_claims(token, expected_type="access")
    is_admin = claims.tier == "admin" or "admin" in claims.scopes or "*" in claims.scopes
    job_id = scope.strip()
    if is_admin:
        return job_id
    if not job_id:
        raise PermissionDeniedError("Job scope (job_id) is required for non-admin users")
    found, owner_user_id = await _lookup_job_owner(job_id, job_manager=job_manager)
    if not found:
        raise NotFoundError("Job", job_id)
    if owner_user_id is None or owner_user_id != claims.sub:
        raise PermissionDeniedError("Not authorized to view this job stream")
    return job_id


def system_channel_guard(request: Request, scope: str = "") -> str:
    token = _extract_bearer_token(request)
    if not token:
        raise AuthenticationError("Authentication required for system SSE channel")
    claims = decode_token_claims(token, expected_type="access")
    is_admin = claims.tier == "admin" or "admin" in claims.scopes or "*" in claims.scopes
    if not is_admin:
        raise PermissionDeniedError("Admin privileges required for system SSE channel")
    return scope.strip()


def get_sse_service() -> EventStreamService:
    return EventStreamService()


__all__ = [
    "ChannelEventStream",
    "ChannelGuard",
    "EventStreamService",
    "SseEnvelope",
    "SseSourceSpec",
    "SseStats",
    "clear_sse_guards",
    "get_sse_service",
    "jobs_channel_guard",
    "system_channel_guard",
]
