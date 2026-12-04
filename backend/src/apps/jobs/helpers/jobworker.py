from __future__ import annotations
import asyncio
from typing import Awaitable, Callable, Optional
from sqlalchemy.exc import SQLAlchemyError
from src.config import Settings, job_context, setup_logger, set_telemetry
from src.config.logger import request_id_ctx
from src.helpers import AppError, ExternalServiceError, sanitize_client_path
from src.schema import JobStatus
from src.apps.redis import get_redis_manager
from src.apps.system import ResourcePermit, SystemManager, UserTier
from .control import JobControl
from .journal import JobRecord
from .results import JobResults
from .runner import JobRunner, kill_stale_tree_async

logger = setup_logger(Settings.LOG_DIR / "jobs.log", name="jobs.worker")
PipelineStage = tuple[str, str, Callable[..., Awaitable[str]]]


def _append_log(job: JobRecord, text: str) -> None:
    clean_text = sanitize_client_path(text)
    meta = job.metadata or {}
    logs = meta.setdefault("logs", [])
    logs.append(clean_text)
    if len(logs) > 30:
        del logs[:-30]
    job.metadata = meta
    job._update_count += 1
    job._signal()


def _extract_active_paths(job: JobRecord, paths: set[str]) -> None:
    if not job.is_terminal:
        if job.metadata and "input_path" in job.metadata:
            paths.add(job.metadata["input_path"])
        if job.output_path:
            paths.add(job.output_path)


def active_input_paths(jobs: dict[str, JobRecord]) -> set[str]:
    paths: set[str] = set()
    for job in jobs.values():
        _extract_active_paths(job, paths)
    return paths


def _init_job_telemetry(job: JobRecord) -> None:
    request_id_ctx.set(job.job_id)
    with job_context(job.job_id):
        set_telemetry(
            request_id=job.job_id,
            job_id=job.job_id,
            user_id=str(job.user_id) if job.user_id else None,
            service=job.service_type,
            client_ip=job.client_ip,
            endpoint=f"job:{job.service_type}",
        )
        logger.info(f"{{started}}-{job.job_id} ({job.service_type})")


def _resolve_user_tier(job: JobRecord) -> UserTier:
    raw_tier = job.tier or (job.metadata.get("tier") if job.metadata else None) or UserTier.GUEST
    try:
        return UserTier(str(raw_tier).lower())
    except ValueError:
        return UserTier.GUEST


def _handle_execution_anomaly(sys_mgr: SystemManager, permit: Optional[ResourcePermit], err: Exception) -> None:
    if permit is not None and permit.gpu_enabled:
        err_lower = str(err).lower()
        if any(tok in err_lower for tok in ("cuda", "gpu", "libcuda", "nvcuda", "hwaccel", "out of memory")):
            sys_mgr.notify_hardware_anomaly(permit.breaker_device_key, str(err)[:200])


class PermitBusyError(AppError):
    """Raised in stream worker mode when hardware permit is temporarily busy."""

    def __init__(self, workload: str) -> None:
        super().__init__(f"Resource {workload} capacity busy. Please retry.", status_code=503)


async def _is_canceled(job: JobRecord) -> bool:
    if job._cancelled or job.cancel_event.is_set():
        return True
    redis = get_redis_manager()
    if redis.connected:
        return await redis.exists_key(f"job:cancel:{job.job_id}")
    return False


async def _kill_job_pids(control: JobControl, job_id: str) -> None:
    for pid, cmd in control.pop_pids(job_id):
        await kill_stale_tree_async(pid, cmd)


class JobWorker:
    def __init__(
        self,
        control: JobControl,
        runner: JobRunner,
        results: JobResults,
    ) -> None:
        self.control = control
        self.runner = runner
        self.results = results

    async def _commit_job_success(self, job: JobRecord, permit: ResourcePermit, output: str) -> None:
        if permit.gpu_enabled:
            self.control.system_manager.record_device_success(permit.breaker_device_key)
        job.update(99, "Committing artifacts", JobStatus.COMMITTING)
        await self.results.record_file(job, output)
        job.complete(output)

    def _permit_workload(self, workload_type: str, pool_name: str) -> str:
        if self.control.system_manager.has_workload_profile(workload_type):
            return workload_type
        return pool_name

    async def _run_single(
        self,
        job: JobRecord,
        executor: Callable[..., Awaitable[str]],
        args: tuple,
        kwargs: Optional[dict],
        workload_type: str,
        pool_name: str,
        user_tier: UserTier,
        timeout: float,
        raise_on_busy: bool,
    ) -> Optional[ResourcePermit]:
        if await _is_canceled(job):
            job.cancel()
            return None
        job.update(
            0,
            f"Leasing resources ({workload_type})",
            JobStatus.LEASING,
            metadata={"worker_pool": pool_name},
        )
        permit_workload = self._permit_workload(workload_type, pool_name)
        permit_timeout = min(timeout, 2.0) if raise_on_busy else timeout
        permit = await self.control.acquire_resource_permit(
            workload_type=permit_workload,
            job_id=job.job_id,
            user_tier=user_tier,
            timeout=permit_timeout,
        )
        if not permit:
            if raise_on_busy:
                raise PermitBusyError(workload_type)
            job.fail(AppError(f"Resource {workload_type} capacity busy. Please retry.", status_code=503))
            return None
        if await _is_canceled(job):
            job.cancel()
            return permit
        if job.metadata is None:
            job.metadata = {}
        job.metadata["resource_permit"] = permit
        call_kwargs = dict(kwargs) if kwargs else {}
        call_kwargs["resource_permit"] = permit
        output = await self.runner.run(
            job,
            executor,
            args,
            call_kwargs,
            register_pid=lambda pid, cmd: self.control.register_pid(job.job_id, pid, cmd),
            mark_complete=False,
            reraise_transient=raise_on_busy,
        )
        if output and not job.is_terminal:
            if await _is_canceled(job):
                job.cancel()
            else:
                await self._commit_job_success(job, permit, output)
        elif not job.is_terminal and output == "":
            job.complete(output)
        return permit

    async def execute_job(
        self,
        job: JobRecord,
        executor: Callable[..., Awaitable[str]],
        args: tuple = (),
        kwargs: Optional[dict] = None,
        content_hash: Optional[str] = None,
        workload_type: Optional[str] = None,
        timeout: float = 30.0,
        raise_on_busy: bool = False,
    ) -> None:
        effective_workload = workload_type or "io"
        _init_job_telemetry(job)
        requeue_deferred = False
        permit_ref: Optional[ResourcePermit] = None
        user_tier = _resolve_user_tier(job)
        try:
            async with self.control.pool_slot(effective_workload) as pool:
                permit_ref = await self._run_single(
                    job,
                    executor,
                    args,
                    kwargs,
                    effective_workload,
                    pool.name,
                    user_tier,
                    timeout,
                    raise_on_busy,
                )
        except PermitBusyError:
            requeue_deferred = True
            raise
        except (ExternalServiceError, ConnectionError, SQLAlchemyError) as e:
            if raise_on_busy:
                requeue_deferred = True
                raise
            _handle_execution_anomaly(self.control.system_manager, permit_ref, e)
            if not job.is_terminal:
                job.fail(e)
                logger.error(f"[{job.job_id}] Worker execution failure: {e}", exc_info=True)
        except asyncio.CancelledError:
            await _kill_job_pids(self.control, job.job_id)
            if not job.is_terminal:
                job.cancel()
        except Exception as e:
            _handle_execution_anomaly(self.control.system_manager, permit_ref, e)
            if not job.is_terminal:
                job.fail(e)
                logger.error(f"[{job.job_id}] Worker execution failure: {e}", exc_info=True)
        finally:
            self.control.unregister_task(job.job_id)
            self.control.pop_pids(job.job_id)
            if permit_ref is not None:
                await self.control.release_resource_token(job.job_id)
            if not requeue_deferred:
                await self.control.release_job(job.client_ip, content_hash, job.job_id, user_id=job.user_id)
            await job.flush_dispatch()

    async def _run_stage(
        self,
        job: JobRecord,
        idx: int,
        total_stages: int,
        stage: PipelineStage,
        prev_output: Optional[str],
        user_tier: UserTier,
        timeout: float,
    ) -> tuple[Optional[ResourcePermit], Optional[str]]:
        label, stage_workload, stage_fn = stage
        permit_ref: Optional[ResourcePermit] = None
        async with self.control.pool_slot(stage_workload) as pool:
            if await _is_canceled(job):
                job.cancel()
                return None, None
            base_pct = int((idx / total_stages) * 95)
            job.update(
                base_pct,
                f"Leasing resources ({stage_workload})",
                JobStatus.LEASING,
                metadata={"worker_pool": pool.name},
            )
            permit_workload = self._permit_workload(stage_workload, pool.name)
            permit_ref = await self.control.acquire_resource_permit(
                workload_type=permit_workload,
                job_id=job.job_id,
                user_tier=user_tier,
                timeout=timeout,
            )
            if not permit_ref:
                job.fail(AppError(f"Resource {stage_workload} capacity busy. Please retry.", status_code=503))
                return None, None
            if job.metadata is None:
                job.metadata = {}
            job.metadata["resource_permit"] = permit_ref
            job.update(min(98, base_pct + 5), f"Running stage: {label}", JobStatus.PROCESSING)
            stage_args = (prev_output,) if prev_output is not None else ()
            try:
                result = await self.runner.run(
                    job,
                    stage_fn,
                    stage_args,
                    {"resource_permit": permit_ref},
                    register_pid=lambda pid, cmd: self.control.register_pid(job.job_id, pid, cmd),
                    mark_complete=False,
                )
            finally:
                await self.control.release_resource_token(job.job_id)
            if not result or job.is_terminal:
                return permit_ref, None
            if permit_ref.gpu_enabled:
                self.control.system_manager.record_device_success(permit_ref.breaker_device_key)
            return permit_ref, result

    async def execute_pipeline(
        self,
        job: JobRecord,
        stages: list[PipelineStage],
        content_hash: Optional[str] = None,
        timeout: float = 30.0,
    ) -> Optional[str]:
        if not stages:
            job.fail(AppError("Pipeline requires at least one stage", status_code=400))
            return None
        _init_job_telemetry(job)
        last_permit: Optional[ResourcePermit] = None
        user_tier = _resolve_user_tier(job)
        total_stages = len(stages)
        stage_output: Optional[str] = None
        try:
            for idx, stage in enumerate(stages):
                last_permit, stage_output = await self._run_stage(
                    job, idx, total_stages, stage, stage_output, user_tier, timeout
                )
                if stage_output is None:
                    return None

            job.update(99, "Committing artifacts", JobStatus.COMMITTING)
            await self.results.record_file(job, stage_output)
            job.complete(stage_output)
            return stage_output
        except asyncio.CancelledError:
            await _kill_job_pids(self.control, job.job_id)
            if not job.is_terminal:
                job.cancel()
            return None
        except Exception as e:
            _handle_execution_anomaly(self.control.system_manager, last_permit, e)
            if not job.is_terminal:
                job.fail(e)
                logger.error(f"[{job.job_id}] Pipeline execution failure: {e}", exc_info=True)
            return None
        finally:
            self.control.unregister_task(job.job_id)
            self.control.pop_pids(job.job_id)
            await self.control.release_job(job.client_ip, content_hash, job.job_id, user_id=job.user_id)
            await job.flush_dispatch()
