from __future__ import annotations
from typing import Optional
from fastapi import APIRouter, Depends, Request, Response
from sse_starlette import EventSourceResponse
from src.apps.auth import TokenClaims, decode_token_claims, is_jti_revoked_cached
from src.config import Settings, setup_logger
from src.helpers import AuthenticationError
from src.schema import JobCancelRequest, JobCancelResult, JobProgress
from src.services.apps.jobs import JobService, get_job_service

logger = setup_logger(Settings.LOG_DIR / "router.log", name="routers.apps.jobs")
router = APIRouter(prefix="/api/v1/jobs", tags=["jobs"])


def _no_store(response: Response) -> None:
    response.headers["Cache-Control"] = "no-store"


def _extract_job_token(request: Request) -> Optional[str]:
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


async def _require_job_caller(request: Request) -> TokenClaims:
    token = _extract_job_token(request)
    if not token:
        raise AuthenticationError("Authentication required for jobs API")
    claims = decode_token_claims(token, expected_type="access")
    if claims.jti and await is_jti_revoked_cached(claims.jti):
        raise AuthenticationError("Token has been revoked")
    return claims


def _is_admin_claims(claims: TokenClaims) -> bool:
    return claims.tier == "admin" or "admin" in claims.scopes or "*" in claims.scopes


@router.get("/{job_id}/status", response_model=JobProgress)
async def get_job_status(
    job_id: str,
    response: Response,
    claims: TokenClaims = Depends(_require_job_caller),
    service: JobService = Depends(get_job_service),
) -> JobProgress:
    _no_store(response)
    return await service.get_status(
        job_id,
        requester_id=claims.sub,
        is_admin=_is_admin_claims(claims),
    )


@router.post("/{job_id}/cancel", response_model=JobCancelResult)
async def cancel_job_endpoint(
    job_id: str,
    response: Response,
    payload: Optional[JobCancelRequest] = None,
    claims: TokenClaims = Depends(_require_job_caller),
    service: JobService = Depends(get_job_service),
) -> JobCancelResult:
    _no_store(response)
    reason = payload.reason if payload is not None else "user_requested"
    return await service.cancel_job(
        job_id,
        reason=reason,
        requester_id=claims.sub,
        is_admin=_is_admin_claims(claims),
    )


@router.get("/{job_id}/events")
async def stream_job_events(
    job_id: str,
    request: Request,
    sources: str | None = None,
    claims: TokenClaims = Depends(_require_job_caller),
    service: JobService = Depends(get_job_service),
) -> EventSourceResponse:
    selected = [s.strip() for s in sources.split(",") if s.strip()] if sources else None
    return await service.stream_events(
        request,
        job_id,
        sources=selected,
        requester_id=claims.sub,
        is_admin=_is_admin_claims(claims),
    )
