from __future__ import annotations
import time
from pydantic import BaseModel, ConfigDict, ValidationError as PydanticValidationError
from src.apps.redis import get_redis_manager
from src.config import setup_logger

logger = setup_logger(
    boss_name="apps.auth.main.txt",
    his_name="apps.auth.cache.txt",
    telemetry=True,
    backup_count=5,
)
_USER_CACHE_TTL_SEC = 120
_JTI_OK_TTL_SEC = 60


class CachedAuthUser(BaseModel):
    model_config = ConfigDict(frozen=True)

    user_id: str
    tier: str = "registered"
    is_active: bool = True
    email: str = ""
    name: str = ""
    avatar_url: str | None = None
    access_token_enc: str | None = None


def _revoked_key(jti: str) -> str:
    return f"auth:revoked:{jti}"


def _jti_ok_key(jti: str) -> str:
    return f"auth:jti:ok:{jti}"


def _user_key(user_id: str) -> str:
    return f"auth:user:{user_id}"


async def fetch_auth_cache(jti: str, user_id: str) -> tuple[bool, bool, CachedAuthUser | None]:
    redis = get_redis_manager()
    if not redis.connected:
        return False, False, None
    keys: list[str] = [_user_key(user_id)]
    if jti:
        keys.extend((_revoked_key(jti), _jti_ok_key(jti)))
    try:
        rows = await redis.mget(*keys)
    except Exception as exc:
        logger.debug(f"Auth cache mget skipped for user={user_id}: {exc}")
        return False, False, None
    raw_user = rows[0] if rows else None
    is_revoked = bool(jti and len(rows) > 1 and rows[1] is not None)
    jti_ok = bool(jti and len(rows) > 2 and rows[2] is not None)
    cached_user: CachedAuthUser | None = None
    if raw_user is not None:
        try:
            cached_user = CachedAuthUser.model_validate_json(raw_user)
        except PydanticValidationError:
            cached_user = None
    return is_revoked, jti_ok, cached_user


async def is_jti_revoked_cached(jti: str) -> bool:
    if not jti:
        return False
    redis = get_redis_manager()
    if not redis.connected:
        return False
    try:
        return await redis.get(_revoked_key(jti)) is not None
    except Exception as exc:
        logger.debug(f"Auth revocation check skipped for jti={jti}: {exc}")
        return False


async def cache_jti_ok(jti: str, exp_epoch: int) -> None:
    if not jti:
        return
    redis = get_redis_manager()
    if not redis.connected:
        return
    ttl = _JTI_OK_TTL_SEC if exp_epoch <= 0 else min(_JTI_OK_TTL_SEC, max(1, exp_epoch - int(time.time())))
    try:
        await redis.set_val(_jti_ok_key(jti), "1", ex=ttl)
    except Exception as exc:
        logger.debug(f"Auth jti_ok cache write skipped: {exc}")


async def cache_revoked_jti(jti: str, exp_epoch: int) -> None:
    if not jti:
        return
    redis = get_redis_manager()
    if not redis.connected:
        return
    ttl = max(60, exp_epoch - int(time.time())) if exp_epoch > 0 else 3600
    try:
        await redis.set_val(_revoked_key(jti), "1", ex=ttl)
        await redis.delete(_jti_ok_key(jti))
    except Exception as exc:
        logger.debug(f"Auth revoked jti cache write skipped: {exc}")


async def cache_user_record(record: CachedAuthUser) -> None:
    redis = get_redis_manager()
    if not redis.connected:
        return
    try:
        await redis.set_val(_user_key(record.user_id), record.model_dump_json(), ex=_USER_CACHE_TTL_SEC)
    except Exception as exc:
        logger.debug(f"Auth user cache write skipped for user={record.user_id}: {exc}")


async def invalidate_user_cache(user_id: str) -> None:
    if not user_id:
        return
    redis = get_redis_manager()
    if not redis.connected:
        return
    try:
        await redis.delete(_user_key(user_id))
    except Exception as exc:
        logger.debug(f"Auth user cache invalidation skipped for user={user_id}: {exc}")
