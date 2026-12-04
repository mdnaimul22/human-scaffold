from __future__ import annotations
from fastapi import APIRouter, Depends, Request, Response
from sse_starlette import EventSourceResponse
from src.apps.auth import Principal
from src.config import Settings, setup_logger
from src.routers.apps.system import require_system_admin_access
from src.services.apps.sse import EventStreamService, SseSourceSpec, SseStats, get_sse_service

logger = setup_logger(Settings.LOG_DIR / "router.log", name="routers.apps.sse")
router = APIRouter(prefix="/api/v1/events", tags=["events"])


def _no_store(response: Response) -> None:
    response.headers["Cache-Control"] = "no-store"


@router.get("/channels", response_model=dict[str, list[SseSourceSpec]])
async def list_event_channels(
    response: Response,
    service: EventStreamService = Depends(get_sse_service),
) -> dict[str, list[SseSourceSpec]]:
    _no_store(response)
    return service.list_channels()


@router.get("/stats", response_model=SseStats)
async def get_sse_stats(
    response: Response,
    _: Principal = Depends(require_system_admin_access),
    service: EventStreamService = Depends(get_sse_service),
) -> SseStats:
    _no_store(response)
    return service.get_stats()


@router.get("/{channel}/sources", response_model=list[SseSourceSpec])
async def list_channel_sources(
    channel: str,
    request: Request,
    response: Response,
    service: EventStreamService = Depends(get_sse_service),
) -> list[SseSourceSpec]:
    await service.authorize_request(request, channel, require_scope=False)
    _no_store(response)
    return service.list_sources(channel)


@router.get("/{channel}/stream")
async def stream_channel_events(
    channel: str,
    request: Request,
    sources: str | None = None,
    scope: str | None = None,
    service: EventStreamService = Depends(get_sse_service),
) -> EventSourceResponse:
    enforced_scope = await service.authorize_request(request, channel, scope or "", require_scope=True)
    selected = [s.strip() for s in sources.split(",") if s.strip()] if sources else None
    return service.create_stream(request, channel, sources=selected, scope=enforced_scope)
