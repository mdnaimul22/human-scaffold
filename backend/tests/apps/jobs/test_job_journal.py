from __future__ import annotations
import asyncio
import json
import time
from unittest.mock import AsyncMock, MagicMock, patch
import pytest
from src.apps.jobs.helpers.journal import JobRecord
from src.helpers import AppError
from src.schema import JobStatus


def test_job_record_lifecycle_and_terminal_guard() -> None:
    job = JobRecord("rec_job_1", "svc", "127.0.0.1", user_id="usr_10", workload_type="compute")
    assert job.status == JobStatus.RECEIVED
    assert job.progress == 0
    assert job.workload_type == "compute"
    assert abs(job.created_at - time.time()) < 5.0
    assert not job.is_terminal

    job.update(45, "Encoding stream", JobStatus.PROCESSING)
    assert job.status == JobStatus.PROCESSING
    assert job.progress == 45
    assert job.message == "Encoding stream"

    job.complete("tmp/downloads/video.mp4")
    assert job.status == JobStatus.COMPLETE
    assert job.progress == 100
    assert job.is_terminal
    assert job.completed_at is not None

    job.update(20, "Should not regress", JobStatus.PROCESSING)
    assert job.status == JobStatus.COMPLETE
    assert job.progress == 100


def test_job_record_fail_with_app_error() -> None:
    job = JobRecord("rec_job_err", "svc", "127.0.0.1")
    err = AppError("Media format unsupported", error_code="UNSUPPORTED_FORMAT")
    job.fail(err)

    assert job.status == JobStatus.FAILED
    assert job.is_terminal
    assert "Media format unsupported" in str(job.error)
    assert job.diagnostic_error is not None
    assert "UNSUPPORTED_FORMAT" in job.diagnostic_error or "AppError" in job.diagnostic_error


def test_job_record_cancel() -> None:
    job = JobRecord("rec_job_cancel", "svc", "127.0.0.1")
    job.cancel()
    assert job.status == JobStatus.CANCELED
    assert job._cancelled
    assert job.cancel_event.is_set()
    assert job.is_terminal
    assert "canceled" in str(job.error)


def test_job_record_tombstone_and_purge() -> None:
    job = JobRecord("rec_job_tomb", "svc", "127.0.0.1")
    job.mark_tombstone(ttl=-5.0)
    assert job.status == JobStatus.TOMBSTONE
    assert job.is_tombstone_expired()

    job.purge()
    assert job.status == JobStatus.PURGED


@pytest.mark.asyncio
async def test_job_record_to_progress_and_signal() -> None:
    job = JobRecord("rec_job_prog", "svc", "127.0.0.1")
    logs = [f"Log line {i}" for i in range(50)]
    job.metadata = {"logs": logs}
    job.complete("tmp/downloads/rec_job_prog/final.mp4")

    prog = job.to_progress()
    assert prog.job_id == "rec_job_prog"
    assert prog.status == JobStatus.COMPLETE
    assert prog.artifact_url == "/api/v1/jobs/rec_job_prog/artifact"
    meta = prog.metadata or {}
    assert len(meta.get("logs", [])) == 30
    assert job._event.is_set()


def test_job_record_serialization_and_tier_preservation() -> None:
    job = JobRecord(
        "j_tier_1",
        "video",
        "10.0.0.1",
        user_id="usr_tier",
        tier="premium",
        workload_type="ml",
    )
    assert job.tier == "premium"
    assert job.workload_type == "ml"
    assert job.metadata is not None
    assert job.metadata.get("tier") == "premium"

    job.update(30, "Downloading", JobStatus.PROCESSING, metadata={"progress_pct": 30})
    assert job.tier == "premium"
    assert job.metadata.get("tier") == "premium"
    assert job.metadata.get("progress_pct") == 30

    data = job.to_dict()
    assert data["tier"] == "premium"
    assert data["workload_type"] == "ml"

    restored = JobRecord.from_dict(data)
    assert restored.tier == "premium"
    assert restored.workload_type == "ml"
    assert restored.progress == 30
    assert restored.user_id == "usr_tier"
    assert restored.metadata is not None
    assert restored.metadata.get("tier") == "premium"


@pytest.mark.asyncio
async def test_job_record_dispatch_preserves_redis_order_and_flushes_to_db() -> None:
    redis_writes: list[str] = []
    db_upserts: list[str] = []

    class _SlowOrderedRedis:
        connected = True

        async def set_val(self, key: str, value: str, ex: int | None = None, nx: bool = False) -> bool:
            if '"progress":20' in value:
                await asyncio.sleep(0.03)
            redis_writes.append(value)
            return True

    class _DummySse:
        async def publish(self, *args, **kwargs) -> None:
            return None

    class _FakeDb:
        is_initialized = True

        def session_scope(self):
            class _Ctx:
                async def __aenter__(self_inner):
                    return object()

                async def __aexit__(self_inner, *args):
                    return False

            return _Ctx()

    class _FakeRepo:
        def __init__(self, session) -> None:
            self.session = session

        async def upsert_state(self, **kwargs) -> None:
            db_upserts.append(f"{kwargs['job_id']}:{kwargs['status']}:{kwargs['progress']}")

    with patch("src.apps.jobs.helpers.journal.get_redis_manager", return_value=_SlowOrderedRedis()), \
         patch("src.apps.jobs.helpers.journal.get_sse_manager", return_value=_DummySse()), \
         patch("src.apps.jobs.helpers.journal.get_db_manager", return_value=_FakeDb()), \
         patch("src.apps.jobs.helpers.journal.JobRepository", _FakeRepo):
        job = JobRecord("j_order_1", "video", "127.0.0.1", user_id="usr_order", workload_type="compute")
        job.update(20, "Step 1", JobStatus.PROCESSING)
        job.update(60, "Step 2")
        job.complete("tmp/out.mp4")

        await job.flush_dispatch()

    assert len(redis_writes) == 3
    final_payload = json.loads(redis_writes[-1])
    assert final_payload["status"] == "complete"
    assert final_payload["progress"] == 100
    assert final_payload["user_id"] == "usr_order"
    assert db_upserts[-1] == "j_order_1:complete:100"


def test_job_record_to_progress_excludes_resource_permit_object() -> None:
    class _PermitObj:
        pass

    job = JobRecord("j_meta_1", "video", "127.0.0.1", user_id="usr_1")
    job.metadata = {"resource_permit": _PermitObj(), "tier": "premium"}
    prog = job.to_progress()
    assert prog.metadata is not None
    assert "resource_permit" not in prog.metadata
    assert prog.metadata["tier"] == "premium"

