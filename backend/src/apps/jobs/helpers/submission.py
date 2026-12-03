from __future__ import annotations
import asyncio
import hashlib
import json
import urllib.parse
from typing import Awaitable, Callable, Optional
from src.config import Settings, setup_logger
from src.apps.redis import get_redis_manager
from src.apps.sse import get_sse_manager
from src.helpers import ExternalServiceError, ValidationError
from src.schema import JobStatus
from .control import JobControl
from .journal import JobRecord
from .jobworker import JobWorker

logger = setup_logger(Settings.LOG_DIR / "jobs.log", name="jobs.submission")

def compute_canonical_job_hash(
    service_type: str,
    target: str,
    params: Optional[dict] = None,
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
        worker: JobWorker,
        handlers: Optional[dict[str, Callable[..., Awaitable[str]]]] = None,
    ) -> None:
        self._jobs = jobs_registry
        self.control = control
        self.worker = worker
        self._handlers: dict[str, Callable[..., Awaitable[str]]] = handlers if handlers is not None else {}

    def find_duplicate(self, content_hash: str) -> Optional[JobRecord]:
        existing_id = self.control.dedup_index.get(content_hash)
        if existing_id:
            job = self._jobs.get(existing_id)
            if job and not job.is_terminal:
                logger.info(f"Job dedup hit: {content_hash[:16]}... -> {existing_id}")
                return job
            self.control.dedup_index.pop(content_hash, None)
        return None

    async def _resolve_owner_record(
        self,
        owner_id: str,
        service_type: str,
        client_ip: str,
        user_id: Optional[str],
        content_hash: str,
    ) -> JobRecord:
        async with self.control.lock:
            existing_job = self._jobs.get(owner_id)
            if existing_job and not existing_job.is_terminal:
                logger.info(f"Redis dedup hit: {content_hash[:16]}... -> {owner_id}")
                return existing_job

        redis = get_redis_manager()
        cached = await redis.get(f"job:state:{owner_id}")
        owner_tier = "guest"
        owner_user_id = user_id
        status_val = JobStatus.PROCESSING
        progress_val = 1
        message_val = "Processing"
        if cached:
            try:
                parsed = json.loads(cached)
                if type(parsed) is dict:
                    meta = parsed.get("metadata")
                    raw_tier = parsed.get("tier") or (meta.get("tier") if type(meta) is dict else None)
                    if raw_tier:
                        owner_tier = str(raw_tier)
                    raw_owner = parsed.get("user_id") or (meta.get("user_id") if type(meta) is dict else None)
                    if raw_owner:
                        owner_user_id = str(raw_owner)
                    status_val = JobStatus(parsed.get("status", "processing"))
                    progress_val = int(parsed.get("progress", 0))
                    if parsed.get("message"):
                        message_val = str(parsed["message"])
            except (json.JSONDecodeError, ValueError, KeyError):
                pass

        proxy_job = JobRecord(owner_id, service_type, client_ip, user_id=owner_user_id, tier=owner_tier)
        proxy_job.status = status_val
        proxy_job.progress = progress_val
        proxy_job.message = message_val
        return proxy_job

    async def submit(
        self,
        job_id: str,
        service_type: str,
        client_ip: str,
        executor: Optional[Callable[..., Awaitable[str]]] = None,
        *args,
        workload_type: Optional[str] = None,
        user_id: Optional[str] = None,
        content_hash: Optional[str] = None,
        target: Optional[str] = None,
        params: Optional[dict] = None,
        tier: Optional[str] = None,
        timeout: float = 30.0,
        **kwargs,
    ) -> JobRecord:
        job = JobRecord(job_id, service_type, client_ip, user_id=user_id, tier=tier)
        exec_mode = str(getattr(Settings, "JOB_EXECUTION_MODE", "inline")).strip().lower()
        redis = get_redis_manager()
        use_stream = False
        if exec_mode == "redis_stream":
            if not redis.connected:
                raise ExternalServiceError("Redis", "Redis must be connected when JOB_EXECUTION_MODE='redis_stream'")
            use_stream = True
        elif exec_mode == "auto" and redis.connected and (executor is None or service_type in self._handlers):
            use_stream = True

        resolved_executor: Optional[Callable[..., Awaitable[str]]] = None
        if not use_stream:
            resolved_executor = executor if executor is not None else self._handlers.get(service_type)
            if resolved_executor is None:
                raise ValidationError(f"No executor or registered handler for job service '{service_type}'")

        effective_hash = content_hash
        if not effective_hash and target:
            effective_hash = compute_canonical_job_hash(service_type, target, params)

        redis_dedup_acquired = False
        if effective_hash:
            existing = self.find_duplicate(effective_hash)
            if existing:
                return existing
            if redis.connected:
                acquired, owner_id = await redis.acquire_dedup(
                    f"job:dedup:{effective_hash}", job_id, ex=600
                )
                if not acquired and owner_id:
                    return await self._resolve_owner_record(
                        owner_id, service_type, client_ip, user_id, effective_hash
                    )
                redis_dedup_acquired = acquired

        try:
            self.control.check_capacity(
                client_ip,
                user_id=user_id,
                tier=tier,
                workload_type=None if use_stream else workload_type,
            )
            await self.control.acquire_distributed_quota(
                job_id, client_ip, user_id=user_id, tier=tier
            )
        except Exception:
            if redis_dedup_acquired and effective_hash and redis.connected:
                await redis.release_dedup(f"job:dedup:{effective_hash}", job_id)
            raise

        pool = self.control.resolve_pool(workload_type)
        lane = resolve_stream_lane(tier, pool=pool)

        if use_stream:
            quota_keys = self.control._redis_quota_keys.pop(job_id, ())
            job.status = JobStatus.QUEUED
            job.progress = 0
            job.message = "Queued"
            if job.metadata is None:
                job.metadata = {}
            job.metadata["worker_pool"] = pool
            stream_fields: dict[str, str] = {
                "job_id": job_id,
                "service_type": service_type,
                "client_ip": client_ip,
                "workload_type": workload_type or "io",
                "timeout": str(timeout),
                "pool": pool,
            }
            if user_id:
                stream_fields["user_id"] = user_id
            if tier:
                stream_fields["tier"] = tier
            if effective_hash:
                stream_fields["content_hash"] = effective_hash
            if target:
                stream_fields["target"] = target
            if params:
                stream_fields["params_json"] = json.dumps(params, sort_keys=True)
            if quota_keys:
                stream_fields["quota_keys_json"] = json.dumps(list(quota_keys))
            try:
                await redis.set_val(f"job:state:{job_id}", job.to_progress().model_dump_json(), ex=3600)
                await redis.xadd(
                    lane,
                    stream_fields,
                    maxlen=int(getattr(Settings, "JOB_STREAM_MAXLEN", 10000)),
                )
            except Exception:
                if quota_keys:
                    self.control._redis_quota_keys[job_id] = quota_keys
                await self.control.release_distributed_quota(job_id)
                if redis_dedup_acquired and effective_hash:
                    await redis.release_dedup(f"job:dedup:{effective_hash}", job_id)
                raise
            try:
                await get_sse_manager().publish(
                    "jobs",
                    "lifecycle",
                    "queued",
                    entity_id=job_id,
                    scope=job_id,
                    meta={"progress": 0, "status": JobStatus.QUEUED.value, "message": "Queued"},
                )
            except Exception as sse_exc:
                logger.debug(f"[{job_id}] Queued SSE emit skipped: {sse_exc}")
            logger.info(f"[{job_id}] Enqueued to Redis Stream: {service_type} from {client_ip} (pool: {pool}, lane: {lane})")
            return job

        async with self.control.lock:
            if effective_hash and job_id not in self._jobs:
                existing = self.find_duplicate(effective_hash)
                if existing:
                    await self.control.release_distributed_quota(job_id)
                    return existing
            self._jobs[job_id] = job
            self.control.record_active_job(client_ip, effective_hash, job_id, user_id=user_id)

        job.update(0, "Queued", JobStatus.QUEUED, metadata={"worker_pool": pool})
        logger.info(f"[{job_id}] Queued: {service_type} from {client_ip} (pool: {pool}, lane: {lane})")

        assert resolved_executor is not None
        task = asyncio.create_task(
            self.worker.execute_job(
                job,
                resolved_executor,
                args,
                kwargs,
                content_hash=effective_hash,
                workload_type=workload_type,
                timeout=timeout,
            )
        )
        self.control.register_task(job_id, task)
        return job
