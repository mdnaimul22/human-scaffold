from __future__ import annotations
from unittest.mock import AsyncMock
import pytest
from src.helpers import AppError
from src.schema import JobStatus
from src.apps.system import LoadLevel, TokenType, WorkloadProfile
from src.apps.system import SystemManager
from src.apps.jobs.helpers.control import JobControl
from src.apps.jobs.helpers.journal import JobRecord
from src.apps.jobs.helpers.results import JobResults
from src.apps.jobs.helpers.runner import JobRunner
from src.apps.jobs.helpers.jobworker import JobWorker, _append_log, _extract_active_paths, active_input_paths

@pytest.fixture(autouse=True)
def clean_system() -> None:
    SystemManager.reset_instance()
    yield
    SystemManager.reset_instance()

def _create_worker() -> tuple[JobWorker, JobControl, JobResults]:
    control = JobControl(SystemManager.get_instance())
    runner = JobRunner()
    results = JobResults({})
    results.record_file = AsyncMock()
    worker = JobWorker(control, runner, results)
    return worker, control, results

@pytest.mark.asyncio
async def test_job_worker_execute_job_success() -> None:
    worker, control, results = _create_worker()
    job = JobRecord("job_wk_1", "download_service", "127.0.0.1")

    async def mock_exec(*args, **kwargs) -> str:
        assert control.active_tokens == 1
        return "tmp/downloads/sample.mp4"

    await worker.execute_job(job, mock_exec, workload_type="download")
    assert job.status == JobStatus.COMPLETE
    assert job.output_path == "tmp/downloads/sample.mp4"
    assert control.active_tokens == 0
    results.record_file.assert_awaited_once_with(job, "tmp/downloads/sample.mp4")

@pytest.mark.asyncio
async def test_job_worker_execute_job_compute_workload() -> None:
    worker, control, results = _create_worker()
    job = JobRecord("job_wk_2", "compute_service", "127.0.0.1")

    async def mock_exec(*args, **kwargs) -> str:
        assert control.active_tokens == 1
        return "tmp/jobs/computed.bin"

    await worker.execute_job(job, mock_exec, workload_type="compute")
    assert job.status == JobStatus.COMPLETE
    assert job.output_path == "tmp/jobs/computed.bin"
    assert control.active_tokens == 0

@pytest.mark.asyncio
async def test_job_worker_execute_job_capacity_exhausted() -> None:
    sys_mgr = SystemManager.get_instance()
    sys_mgr.register_workload(
        WorkloadProfile(
            name="zero_capacity_workload",
            token_type=TokenType.NETWORK,
            base_permits=0,
            degradation_matrix={
                LoadLevel.NORMAL: 0.0,
                LoadLevel.ELEVATED: 0.0,
                LoadLevel.CRITICAL: 0.0,
                LoadLevel.EMERGENCY: 0.0,
            },
        )
    )
    worker, control, _ = _create_worker()
    job = JobRecord("job_wk_3", "busy_service", "127.0.0.1")

    async def dummy_exec() -> str:
        return "dummy"

    await worker.execute_job(job, dummy_exec, workload_type="zero_capacity_workload", timeout=0.05)
    assert job.status == JobStatus.FAILED
    assert "capacity busy" in str(job.error)

@pytest.mark.asyncio
async def test_job_worker_stage_pipeline_lifecycle() -> None:
    worker, control, results = _create_worker()
    job = JobRecord("job_wk_4", "pipeline_service", "127.0.0.1")

    async def fetch_fn(*args, **kwargs) -> str:
        assert control.active_tokens == 1
        return "tmp/raw.bin"

    async def process_fn(*args, **kwargs) -> str:
        assert args[0] == "tmp/raw.bin"
        assert control.active_tokens == 1
        return "tmp/final.bin"

    final_path = await worker.execute_pipeline(
        job,
        [("fetch", "io", fetch_fn), ("process", "compute", process_fn)],
    )
    assert final_path == "tmp/final.bin"
    assert job.status == JobStatus.COMPLETE
    assert control.active_tokens == 0
    results.record_file.assert_awaited_once_with(job, "tmp/final.bin")

@pytest.mark.asyncio
async def test_job_worker_stage_pipeline_failure_in_first_stage() -> None:
    worker, control, results = _create_worker()
    job = JobRecord("job_wk_5", "failing_service", "127.0.0.1")

    async def failing_fetch(*args, **kwargs) -> str:
        raise AppError("Upstream connection dropped")

    final_path = await worker.execute_pipeline(job, [("fetch", "io", failing_fetch)])
    assert final_path is None
    assert job.status == JobStatus.FAILED
    assert control.active_tokens == 0

def test_job_worker_log_and_path_helpers() -> None:
    job = JobRecord("job_wk_6", "test_service", "127.0.0.1")
    _append_log(job, "Initial log line")
    meta = job.metadata or {}
    assert "Initial log line" in meta.get("logs", [])

    job.metadata["input_path"] = "tmp/input.mp4"
    job.output_path = "tmp/out.mp4"
    paths: set[str] = set()
    _extract_active_paths(job, paths)
    assert "tmp/input.mp4" in paths
    assert "tmp/out.mp4" in paths

    all_paths = active_input_paths({"job_wk_6": job})
    assert "tmp/input.mp4" in all_paths

@pytest.mark.asyncio
async def test_job_worker_tier_propagation() -> None:
    from src.apps.system import UserTier
    worker, control, results = _create_worker()
    job = JobRecord("job_wk_tier", "pipeline_service", "127.0.0.1", tier="premium")

    observed_permits = []
    async def mock_exec(*args, **kwargs) -> str:
        permit = kwargs.get("resource_permit")
        if permit:
            observed_permits.append(permit)
        return "tmp/done.mp4"

    await worker.execute_job(job, mock_exec, workload_type="download")
    assert len(observed_permits) == 1
    assert observed_permits[0].user_tier == UserTier.PREMIUM


@pytest.mark.asyncio
async def test_job_worker_commits_via_committing_and_fails_if_record_file_fails() -> None:
    from unittest.mock import patch

    worker, _, results = _create_worker()
    seen_statuses: list[JobStatus] = []
    job = JobRecord("job_wk_commit", "download_service", "127.0.0.1")

    orig_update = JobRecord.update
    orig_complete = JobRecord.complete

    def spy_update(self, progress, message, status=None, metadata=None):
        orig_update(self, progress, message, status=status, metadata=metadata)
        if self is job:
            seen_statuses.append(self.status)

    def spy_complete(self, output_path):
        orig_complete(self, output_path)
        if self is job:
            seen_statuses.append(self.status)

    async def ok_exec(*args, **kwargs) -> str:
        return "tmp/jobs/job_wk_commit/out.bin"

    with patch.object(JobRecord, "update", spy_update), \
         patch.object(JobRecord, "complete", spy_complete):
        await worker.execute_job(job, ok_exec, workload_type="io")

    assert JobStatus.COMMITTING in seen_statuses
    assert seen_statuses.count(JobStatus.COMPLETE) == 1
    assert seen_statuses.index(JobStatus.COMMITTING) < seen_statuses.index(JobStatus.COMPLETE)

    # If record_file fails during commit, job must transition to FAILED instead of staying COMPLETE
    job_fail = JobRecord("job_wk_commit_fail", "download_service", "127.0.0.1")

    async def failing_record(j, out):
        j.fail(AppError("Artifact persistence failed"))
        raise AppError("Artifact persistence failed")

    results.record_file = failing_record  # type: ignore[method-assign]
    await worker.execute_job(job_fail, ok_exec, workload_type="io")
    assert job_fail.status == JobStatus.FAILED
    assert "Artifact persistence failed" in str(job_fail.error)
