from __future__ import annotations
from typing import Callable, Coroutine
from fastapi import Depends, Header, Request
from sqlalchemy.ext.asyncio import AsyncSession
from src.apps.auth.helpers.cache import (
    CachedAuthUser, cache_jti_ok, cache_revoked_jti, cache_user_record, fetch_auth_cache,
)
from src.apps.auth.helpers.schema import Principal, TokenClaims
from src.apps.auth.helpers.tokens import decode_token_claims
from src.apps.auth.helpers.vault import decrypt_secret
from src.config import set_telemetry
from src.db import (
    IdentityRepository, RevokedTokenRepository, UserRepository, get_db_manager,
)
from src.helpers import AuthenticationError, PermissionDeniedError


def _noop_session() -> AsyncSession | None:
    return None


def _extract_bearer(authorization: str | None) -> str | None:
    if type(authorization) is not str or not authorization.startswith("Bearer "):
        return None
    token = authorization[7:].strip()
    return token if token else None


def _extract_fallback_token(request: Request | None, authorization: str | None) -> str | None:
    bearer = _extract_bearer(authorization)
    if bearer:
        return bearer
    if request is None:
        return None
    raw_token = request.query_params.get("token") or request.cookies.get("access_token")
    if not raw_token:
        return None
    cleaned = raw_token[7:].strip() if raw_token.startswith("Bearer ") else raw_token.strip()
    return cleaned if cleaned else None


def _build_principal(
    cached: CachedAuthUser, claims: TokenClaims, request: Request | None,
) -> Principal:
    if not cached.is_active:
        raise AuthenticationError("User not found")
    provider_token = decrypt_secret(cached.access_token_enc)
    if request is not None:
        request.state.user_id = cached.user_id
    set_telemetry(user_id=cached.user_id)
    return Principal(
        user_id=cached.user_id, id=cached.user_id, tier=cached.tier,
        scopes=frozenset(claims.scopes), jti=claims.jti, email=cached.email,
        name=cached.name, avatar_url=cached.avatar_url, access_token=provider_token,
    )


async def _load_from_db(
    claims: TokenClaims, jti_ok: bool, cached_user: CachedAuthUser | None,
    session: AsyncSession,
) -> CachedAuthUser:
    if claims.jti and not jti_ok:
        if await RevokedTokenRepository(session).is_revoked(claims.jti):
            await cache_revoked_jti(claims.jti, claims.exp)
            raise AuthenticationError("Token has been revoked")
        await cache_jti_ok(claims.jti, claims.exp)
    if cached_user is not None:
        return cached_user
    user = await UserRepository(session).get(claims.sub)
    if user is None or not user.is_active:
        raise AuthenticationError("User not found")
    uid_str = str(user.id)
    identity = await IdentityRepository(session).find_for_user(uid_str, "google")
    enc_tok = identity.access_token_enc if identity is not None else None
    loaded = CachedAuthUser(
        user_id=uid_str, tier=user.tier, is_active=user.is_active,
        email=user.email, name=user.name, avatar_url=user.avatar_url,
        access_token_enc=enc_tok,
    )
    await cache_user_record(loaded)
    return loaded


async def _resolve_principal(
    token: str, request: Request | None, session: AsyncSession | None,
) -> Principal:
    claims = decode_token_claims(token)
    is_revoked, jti_ok, cached_user = await fetch_auth_cache(claims.jti, claims.sub)
    if is_revoked:
        raise AuthenticationError("Token has been revoked")
    need_jti_db = bool(claims.jti) and not jti_ok
    if not need_jti_db and cached_user is not None:
        return _build_principal(cached_user, claims, request)
    if session is not None:
        resolved = await _load_from_db(claims, jti_ok, cached_user, session)
        await session.commit()
        return _build_principal(resolved, claims, request)
    async with get_db_manager().read_session_scope() as db_sess:
        resolved = await _load_from_db(claims, jti_ok, cached_user, db_sess)
    return _build_principal(resolved, claims, request)


async def require_principal(
    request: Request = None,
    authorization: str | None = Header(default=None),
    session: AsyncSession | None = Depends(_noop_session),
) -> Principal:
    token = _extract_bearer(authorization)
    if not token:
        raise AuthenticationError("Missing or invalid Authorization header")
    return await _resolve_principal(token, request, session)


async def optional_principal(
    request: Request = None,
    authorization: str | None = Header(default=None),
    session: AsyncSession | None = Depends(_noop_session),
) -> Principal | None:
    token = _extract_fallback_token(request, authorization)
    if not token:
        return None
    try:
        return await _resolve_principal(token, request, session)
    except Exception:
        return None


def require_scope(required_scope: str) -> Callable[..., Coroutine[None, None, Principal]]:
    async def _guard(principal: Principal = Depends(require_principal)) -> Principal:
        if required_scope not in principal.scopes and "*" not in principal.scopes:
            raise PermissionDeniedError(f"Missing required scope: {required_scope}")
        return principal
    return _guard


get_current_user = require_principal
get_optional_user = optional_principal
