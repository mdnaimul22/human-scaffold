from __future__ import annotations
import hashlib
import json
import time
import urllib.parse
from typing import Optional
from pydantic import BaseModel, ConfigDict, Field, JsonValue, ValidationError as PydanticValidationError
from src.apps.redis import get_redis_manager
from src.apps.sse import get_sse_manager
from src.config import Settings, setup_logger
from src.db import JobRepository, get_db_manager
from src.helpers import AppError, ExternalServiceError, RateLimitError, ValidationError
from src.schema import JobStatus, WorkerHeartbeat
from .control import JobControl
from .journal import JobRecord

logger = setup_logger(Settings.LOG_DIR / "jobs.log", name="jobs.submission")

_TERMINAL_STATUSES: frozenset[JobStatus] = frozenset({
    JobStatus.COMPLETE,
    JobStatus.CANCELED,
    JobStatus.FAILED,
    JobStatus.TIMEOUT,
    JobStatus.TOMBSTONE,
    JobStatus.PURGED,
})


class JobStreamSpec(BaseModel):
    job_id: str = Field(..., min_length=1, max_length=128)
    service_type: str = Field(..., min_length=1, max_length=64)
    client_ip: str = Field(..., min_length=1, max_length=64)
    workload_type: str = Field(default="io", min_length=1, max_length=64)
    user_id: Optional[str] = Field(default=None, max_length=128)
    content_hash: Optional[str] = Field(default=None, max_length=128)
    target: Optional[str] = Field(default=None)
    params: dict[str, JsonValue] = Field(default_factory=dict)
    tier: Optional[str] = Field(default=None, max_length=32)
    timeout: float = Field(default=30.0, gt=0.0)

    model_config = ConfigDict(extra="forbid")


def compute_canonical_job_hash(
    service_type: str,
    target: str,
    params: Optional[dict[str, JsonValue]] = None,
) -> str:
    cleaned = target.strip()
    parsed = urllib.parse.urlparse(cleaned)
    if parsed.scheme and parsed.netloc:
        netloc = parsed.netloc.lower()
        if netloc.startswith("www."):
            netloc = netloc[4:]
        path = parsed.path.rstrip("/")
        query = sorted(urllib.parse.parse_qsl(parsed.query))
        encoded_query = f"?{urllib.parse.urlencode(query)}" if query else ""
        canonical_target = f"{parsed.scheme.lower()}://{netloc}{path}{encoded_query}"
    else:
        canonical_target = cleaned

    sorted_params = json.dumps(params or {}, sort_keys=True)
    raw = f"{service_type}|{canonical_target}|{sorted_params}"
    return hashlib.sha256(raw.encode()).hexdigest()


def resolve_stream_lane(tier: Optional[str] = None, pool: Optional[str] = None) -> str:
    clean_tier = (tier or "").lower().strip()
    tier_seg = clean_tier if clean_tier in ("premium", "registered") else "guest"
    if pool:
        return f"jobs:stream:{pool.strip().lower()}:{tier_seg}"
    return f"jobs:stream:{tier_seg}"


class JobSubmission:
    def __init__(
        self,
        jobs_registry: dict[str, JobRecord],
        control: JobControl,
    ) -> None:
        self._jobs = jobs_registry
        self.control = control

    async def _check_cluster_pool(self, pool: str) -> None:
        redis = get_redis_manager()
        now = time.time()
        await redis.zremrangebyscore("workers:nodes", "-inf", now)
        node_ids = await redis.zrangebyscore("workers:nodes", now, "+inf")
        if not node_ids:
            return
        raw_nodes = await redis.mget(*(f"worker:node:{nid}" for nid in node_ids))
        for raw in raw_nodes:
            if raw is None:
                continue
            try:
                hb = WorkerHeartbeat.model_validate_json(raw)
                if pool in hb.enabled_pools:
                    return
            except PydanticValidationError:
                continue
        raise AppError(f"No active worker node serving pool '{pool}'", status_code=503)

    async def _read_owner_state(self, owner_id: str) -> Optional[dict]:
        redis = get_redis_manager()
        cached = await redis.get(f"job:state:{owner_id}")
        if cached:
            try:
                parsed = json.loads(cached)
                if type(parsed) is dict:
                    return parsed
            except (json.JSONDecodeError, ValueError):
                pass
        db = get_db_manager()
        if not db.is_initialized:
            return None
        try:
            async with db.read_session_scope() as session:
                row = await JobRepository(session).get_job(owner_id)
                if row is not None:
                    prog = JobRepository.to_progress(row)
                    return prog.model_dump()
        except Exception as exc:
            logger.debug(f"DB owner lookup skipped for '{owner_id}': {exc}")
        return None

    async def _resolve_owner_record(
        self,
        owner_id: str,
        service_type: str,
        client_ip: str,
        user_id: Optional[str],
        content_hash: str,
    ) -> Optional[JobRecord]:
        async with self.control.lock:
            existing_job = self._jobs.get(owner_id)
            if existing_job and not existing_job.is_terminal:
                logger.info(f"Redis dedup hit: {content_hash[:16]}... -> {owner_id}")
                return existing_job

        parsed = await self._read_owner_state(owner_id)
        owner_tier = "guest"
        owner_user_id = user_id
        status_val = JobStatus.PROCESSING
        progress_val = 1
        message_val = "Processing"
        if parsed is not None:
            meta = parsed.get("metadata")
            raw_tier = parsed.get("tier") or (meta.get("tier") if type(meta) is dict else None)
            if raw_tier:
                owner_tier = str(raw_tier)
            raw_owner = parsed.get("user_id") or (meta.get("user_id") if type(meta) is dict else None)
            if raw_owner:
                owner_user_id = str(raw_owner)
            try:
                status_val = JobStatus(str(parsed.get("status", "processing")))
            except ValueError:
                status_val = JobStatus.PROCESSING
            progress_val = int(parsed.get("progress", 0))
            if parsed.get("message"):
                message_val = str(parsed["message"])

        if status_val in _TERMINAL_STATUSES:
            return None

        proxy_job = JobRecord(owner_id, service_type, client_ip, user_id=owner_user_id, tier=owner_tier)
        proxy_job.status = status_val
        proxy_job.progress = progress_val
        proxy_job.message = message_val
        return proxy_job

    async def _reserve_dedup(
        self,
        spec: JobStreamSpec,
        effective_hash: Optional[str],
    ) -> tuple[bool, Optional[JobRecord]]:
        if not effective_hash:
            return False, None
        redis = get_redis_manager()
        dedup_key = f"job:dedup:{effective_hash}"
        acquired, owner_id = await redis.acquire_dedup(dedup_key, spec.job_id, ex=600)
        if acquired or not owner_id:
            return acquired, None
        existing = await self._resolve_owner_record(
            owner_id, spec.service_type, spec.client_ip, spec.user_id, effective_hash
        )
        if existing is not None:
            return False, existing
        await redis.release_dedup(dedup_key, owner_id)
        acquired, owner_id = await redis.acquire_dedup(dedup_key, spec.job_id, ex=600)
        if not acquired and owner_id:
            existing = await self._resolve_owner_record(
                owner_id, spec.service_type, spec.client_ip, spec.user_id, effective_hash
            )
            if existing is not None:
                return False, existing
        return acquired, None

    def _build_stream_fields(
        self,
        spec: JobStreamSpec,
        pool: str,
        effective_hash: Optional[str],
        quota_keys: tuple[str, ...],
    ) -> dict[str, str]:
        fields: dict[str, str] = {
            "job_id": spec.job_id,
            "service_type": spec.service_type,
            "client_ip": spec.client_ip,
            "workload_type": spec.workload_type,
            "timeout": str(spec.timeout),
            "pool": pool,
        }
        if spec.user_id:
            fields["user_id"] = spec.user_id
        if spec.tier:
            fields["tier"] = spec.tier
        if effective_hash:
            fields["content_hash"] = effective_hash
        if spec.target:
            fields["target"] = spec.target
        if spec.params:
            fields["params_json"] = json.dumps(spec.params, sort_keys=True)
        if quota_keys:
            fields["quota_keys_json"] = json.dumps(list(quota_keys))
        return fields

    async def _persist_and_enqueue(
        self,
        job: JobRecord,
        spec: JobStreamSpec,
        pool: str,
        lane: str,
        effective_hash: Optional[str],
        quota_keys: tuple[str, ...],
        dedup_acquired: bool,
    ) -> None:
        redis = get_redis_manager()
        fields = self._build_stream_fields(spec, pool, effective_hash, quota_keys)
        try:
            await redis.set_val(f"job:state:{spec.job_id}", job.to_progress().model_dump_json(), ex=3600)
            await job.sync_db()
            await redis.xadd(lane, fields, maxlen=Settings.JOB_STREAM_MAXLEN)
        except Exception:
            await self.control.release_distributed_quota(
                spec.job_id, client_ip=spec.client_ip, user_id=spec.user_id
            )
            if dedup_acquired and effective_hash:
                await redis.release_dedup(f"job:dedup:{effective_hash}", spec.job_id)
            raise

    async def submit(
        self,
        job_id: str,
        service_type: str,
        client_ip: str,
        *,
        workload_type: Optional[str] = None,
        user_id: Optional[str] = None,
        content_hash: Optional[str] = None,
        target: Optional[str] = None,
        params: Optional[dict[str, JsonValue]] = None,
        tier: Optional[str] = None,
        timeout: float = 30.0,
    ) -> JobRecord:
        try:
            spec = JobStreamSpec(
                job_id=job_id.strip(),
                service_type=service_type.strip(),
                client_ip=client_ip.strip() or "127.0.0.1",
                workload_type=(workload_type or "io").strip().lower(),
                user_id=user_id.strip() if user_id else None,
                content_hash=content_hash.strip() if content_hash else None,
                target=target,
                params=params or {},
                tier=tier.strip().lower() if tier else None,
                timeout=timeout,
            )
        except PydanticValidationError as exc:
            raise ValidationError(f"Invalid job submission payload: {exc}") from exc

        redis = get_redis_manager()
        if not redis.connected:
            raise ExternalServiceError("Redis", "Redis must be connected to submit jobs")

        self.control.check_capacity(spec.workload_type)
        pool = self.control.resolve_pool(spec.workload_type)
        await self._check_cluster_pool(pool)
        lane = resolve_stream_lane(spec.tier, pool=pool)
        if await redis.xlen(lane) >= Settings.MAX_QUEUE_DEPTH:
            raise RateLimitError(
                f"Stream queue '{lane}' full ({Settings.MAX_QUEUE_DEPTH} max). Try later."
            )

        effective_hash = spec.content_hash
        if not effective_hash and spec.target:
            effective_hash = compute_canonical_job_hash(spec.service_type, spec.target, spec.params)

        dedup_acquired, existing = await self._reserve_dedup(spec, effective_hash)
        if existing is not None:
            return existing

        try:
            await self.control.acquire_distributed_quota(
                spec.job_id, spec.client_ip, user_id=spec.user_id, tier=spec.tier
            )
        except Exception:
            if dedup_acquired and effective_hash:
                await redis.release_dedup(f"job:dedup:{effective_hash}", spec.job_id)
            raise

        quota_keys = self.control._redis_quota_keys.pop(spec.job_id, ())
        job = JobRecord(
            spec.job_id,
            spec.service_type,
            spec.client_ip,
            user_id=spec.user_id,
            tier=spec.tier,
            workload_type=spec.workload_type,
        )
        job.status = JobStatus.QUEUED
        job.progress = 0
        job.message = "Queued"
        job.metadata = {"worker_pool": pool}

        await self._persist_and_enqueue(job, spec, pool, lane, effective_hash, quota_keys, dedup_acquired)
        try:
            await get_sse_manager().publish(
                "jobs",
                "lifecycle",
                "queued",
                entity_id=spec.job_id,
                scope=spec.job_id,
                meta={"progress": 0, "status": JobStatus.QUEUED.value, "message": "Queued"},
            )
        except Exception as sse_exc:
            logger.debug(f"[{spec.job_id}] Queued SSE emit skipped: {sse_exc}")
        logger.info(f"[{spec.job_id}] Enqueued to Redis Stream: {spec.service_type} from {spec.client_ip} (pool: {pool}, lane: {lane})")
        return job
