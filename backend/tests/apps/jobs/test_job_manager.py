from __future__ import annotations
import asyncio
from unittest.mock import patch
import pytest
from src.apps.jobs import JobManager, get_job_manager
from src.apps.redis import RedisManager
from src.apps.sse import SseManager
from src.apps.system import SystemManager
from src.config import Settings, delete, write_text
from src.helpers import RateLimitError
from src.schema import JobProgress, JobStatus


@pytest.fixture(autouse=True)
def _clean_env() -> None:
    SystemManager.reset_instance()
    JobManager.reset_instance()
    SseManager.reset_instance()
    RedisManager.reset_instance()
    yield
    SystemManager.reset_instance()
    JobManager.reset_instance()
    SseManager.reset_instance()
    RedisManager.reset_instance()


def test_job_manager_singleton_and_factory() -> None:
    mgr1 = get_job_manager()
    mgr2 = JobManager.get_instance()
    assert mgr1 is mgr2


@pytest.mark.asyncio
async def test_job_manager_start_and_shutdown() -> None:
    manager = JobManager()
    await manager.start()
    assert manager.monitor._running

    await manager.shutdown()
    assert not manager.monitor._running


@pytest.mark.asyncio
async def test_job_manager_e2e_submission_dedup_quota_and_execution() -> None:
    redis = RedisManager(key_prefix="test_jm_e2e")
    await redis.start()
    await redis.delete_pattern("*")
    sse = SseManager(redis_client=redis)
    await sse.start()

    manager = JobManager()
    out_file = "tmp/test_tmp/e2e_job_result.bin"

    async def mock_executor(*args, on_progress=None, **kwargs) -> str:
        if on_progress:
            on_progress(50, "Processing task")
        await asyncio.sleep(0.02)
        write_text(out_file, "ok")
        return out_file

    manager.register_handler("batch_task", mock_executor)

    try:
        with patch("src.apps.jobs.manager.get_redis_manager", return_value=redis), \
             patch("src.apps.jobs.helpers.submission.get_redis_manager", return_value=redis), \
             patch("src.apps.jobs.helpers.control.get_redis_manager", return_value=redis), \
             patch("src.apps.jobs.helpers.journal.get_redis_manager", return_value=redis), \
             patch("src.apps.jobs.helpers.jobworker.get_redis_manager", return_value=redis), \
             patch("src.apps.jobs.helpers.monitor.get_redis_manager", return_value=redis), \
             patch("src.apps.jobs.helpers.stream_worker.get_redis_manager", return_value=redis), \
             patch("src.apps.jobs.manager.get_sse_manager", return_value=sse), \
             patch("src.apps.jobs.helpers.journal.get_sse_manager", return_value=sse), \
             patch("src.apps.jobs.helpers.submission.get_sse_manager", return_value=sse), \
             patch("src.apps.jobs.helpers.stream_worker.get_sse_manager", return_value=sse):
            await manager.start()

            job1 = await manager.submit(
                job_id="e2e_job_1",
                service_type="batch_task",
                client_ip="192.168.1.50",
                workload_type="compute",
                user_id="usr_vip",
                content_hash="canonical_hash_abc",
            )
            assert job1.job_id == "e2e_job_1"
            assert job1.status == JobStatus.QUEUED

            # Deduplication while active returns same owner ID
            job2 = await manager.submit(
                job_id="duplicate_job",
                service_type="batch_task",
                client_ip="192.168.1.50",
                workload_type="compute",
                user_id="usr_vip",
                content_hash="canonical_hash_abc",
            )
            assert job2.job_id == "e2e_job_1"

            # Rate limit via distributed Redis ZSET IP quota
            for idx in range(Settings.MAX_ACTIVE_JOBS_PER_IP - 1):
                await manager.submit(
                    job_id=f"extra_ip_{idx}",
                    service_type="batch_task",
                    client_ip="192.168.1.50",
                    workload_type="io",
                    user_id=f"u_{idx}",
                )
            with pytest.raises(RateLimitError):
                await manager.submit(
                    job_id="blocked_job",
                    service_type="batch_task",
                    client_ip="192.168.1.50",
                    workload_type="io",
                    user_id="u_over",
                )

            # Consume all queued stream jobs cleanly (1 compute + extra io jobs)
            for _ in range(Settings.MAX_ACTIVE_JOBS_PER_IP):
                assert await manager.process_stream_once(block_ms=None, wait=True) == 1
            assert await manager.process_stream_once(block_ms=None, wait=True) == 0
            prog = await manager.get_progress("e2e_job_1")
            assert prog is not None
            assert prog.status == JobStatus.COMPLETE
            assert prog.artifact_url == "/api/v1/jobs/e2e_job_1/artifact"
    finally:
        await manager.shutdown()
        await sse.stop()
        await redis.delete_pattern("*")
        await redis.stop()
        delete(out_file)


@pytest.mark.asyncio
async def test_job_manager_get_progress_falls_back_to_postgres_ssot_when_redis_ttl_expires() -> None:
    manager = JobManager()
    db_progress = JobProgress(
        job_id="old_db_job",
        status=JobStatus.COMPLETE,
        progress=100,
        message="Job completed",
        user_id="usr_archive",
        artifact_url="/api/v1/jobs/old_db_job/artifact",
        created_at=1000.0,
        completed_at=1010.0,
    )

    class _EmptyRedis:
        connected = True

        async def get(self, key: str):
            return None

    class _FakeDb:
        is_initialized = True

        def read_session_scope(self):
            class _Ctx:
                async def __aenter__(self_inner):
                    return object()

                async def __aexit__(self_inner, *args):
                    return False

            return _Ctx()

    class _FakeRepo:
        def __init__(self, session) -> None:
            self.session = session

        async def get_job(self, job_id: str):
            return {"job_id": job_id}

        @staticmethod
        def to_progress(row) -> JobProgress:
            return db_progress

    with patch("src.apps.jobs.manager.get_redis_manager", return_value=_EmptyRedis()), \
         patch("src.apps.jobs.manager.get_db_manager", return_value=_FakeDb()), \
         patch("src.apps.jobs.manager.JobRepository", _FakeRepo):
        found = await manager.get_progress("old_db_job")

    assert found is not None
    assert found.job_id == "old_db_job"
    assert found.status == JobStatus.COMPLETE
    assert found.user_id == "usr_archive"
