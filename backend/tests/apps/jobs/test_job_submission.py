from __future__ import annotations
import json
from typing import Optional
from unittest.mock import patch
import pytest
from src.apps.jobs.helpers.control import JobControl
from src.apps.jobs.helpers.journal import JobRecord
from src.apps.jobs.helpers.submission import (
    JobSubmission,
    compute_canonical_job_hash,
    resolve_stream_lane,
)
from src.apps.system import SystemManager
from src.config import Settings
from src.helpers import AppError, ExternalServiceError, RateLimitError
from src.schema import JobStatus, WorkerHeartbeat


class _FakeStreamRedis:
    def __init__(self) -> None:
        self.connected = True
        self.kv: dict[str, str] = {}
        self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
        self.zsets: dict[str, dict[str, float]] = {}
        self.dedup_fail_quota = False

    async def get(self, key: str) -> Optional[str]:
        return self.kv.get(key)

    async def set_val(self, key: str, value: str, ex: Optional[int] = None, nx: bool = False) -> bool:
        if nx and key in self.kv:
            return False
        self.kv[key] = value
        return True

    async def mget(self, *keys: str) -> list[Optional[str]]:
        return [self.kv.get(k) for k in keys]

    async def zremrangebyscore(self, key: str, min_s: float | str, max_s: float | str) -> int:
        bucket = self.zsets.get(key, {})
        max_v = float("inf") if max_s == "+inf" else float(max_s)
        removed = [m for m, s in bucket.items() if s <= max_v]
        for m in removed:
            bucket.pop(m, None)
        return len(removed)

    async def zrangebyscore(self, key: str, min_s: float | str, max_s: float | str) -> list[str]:
        bucket = self.zsets.get(key, {})
        min_v = float("-inf") if min_s == "-inf" else float(min_s)
        return [m for m, s in bucket.items() if s >= min_v]

    async def xlen(self, stream: str) -> int:
        return len(self.streams.get(stream, []))

    async def xadd(self, stream: str, fields: dict[str, str], maxlen: Optional[int] = None) -> str:
        eid = f"{len(self.streams.get(stream, [])) + 1}-0"
        self.streams.setdefault(stream, []).append((eid, fields))
        return eid

    async def acquire_dedup(self, key: str, value: str, ex: int = 600) -> tuple[bool, Optional[str]]:
        if key in self.kv:
            return False, self.kv[key]
        self.kv[key] = value
        return True, value

    async def release_dedup(self, key: str, expected_value: str) -> bool:
        if self.kv.get(key) == expected_value:
            self.kv.pop(key, None)
            return True
        return False

    async def acquire_concurrency_quota(
        self,
        keys: tuple[str, ...],
        limits: tuple[int, ...],
        ttl: int = 1860,
        member: str = "",
    ) -> tuple[bool, int]:
        if self.dedup_fail_quota:
            return False, 1
        for idx, (k, lim) in enumerate(zip(keys, limits), start=1):
            if len(self.zsets.get(k, {})) >= lim:
                return False, idx
        for k in keys:
            self.zsets.setdefault(k, {})[member or "m"] = 9999999999.0
        return True, 0

    async def release_concurrency_quota(self, keys: tuple[str, ...], member: str = "") -> None:
        for k in keys:
            bucket = self.zsets.get(k)
            if bucket is not None and member:
                bucket.pop(member, None)


@pytest.fixture(autouse=True)
def clean_system() -> None:
    SystemManager.reset_instance()
    yield
    SystemManager.reset_instance()


@pytest.fixture
def fake_redis() -> _FakeStreamRedis:
    redis_inst = _FakeStreamRedis()
    with patch("src.apps.jobs.helpers.submission.get_redis_manager", return_value=redis_inst), \
         patch("src.apps.jobs.helpers.control.get_redis_manager", return_value=redis_inst):
        yield redis_inst


def _create_submission() -> tuple[JobSubmission, dict[str, JobRecord], JobControl]:
    jobs: dict[str, JobRecord] = {}
    control = JobControl(SystemManager.get_instance())
    sub = JobSubmission(jobs, control)
    return sub, jobs, control


def test_canonical_job_hash_normalization() -> None:
    h1 = compute_canonical_job_hash(
        "download", "https://WWW.Example.Com/item?id=123&b=2&a=1", {"format": "json"}
    )
    h2 = compute_canonical_job_hash(
        "download", "https://example.com/item?a=1&b=2&id=123", {"format": "json"}
    )
    assert h1 == h2

    h3 = compute_canonical_job_hash("process", "raw_non_url_target", None)
    assert len(h3) == 64


def test_resolve_stream_lane() -> None:
    assert resolve_stream_lane("Premium") == "jobs:stream:premium"
    assert resolve_stream_lane("registered") == "jobs:stream:registered"
    assert resolve_stream_lane(None) == "jobs:stream:guest"
    assert resolve_stream_lane("unknown") == "jobs:stream:guest"


@pytest.mark.asyncio
async def test_job_submission_requires_redis_and_enqueues_canonical_stream(fake_redis: _FakeStreamRedis) -> None:
    sub, jobs, _ = _create_submission()

    fake_redis.connected = False
    with pytest.raises(ExternalServiceError):
        await sub.submit(job_id="sub_fail", service_type="download", client_ip="127.0.0.1")

    fake_redis.connected = True
    job = await sub.submit(
        job_id="sub_job_1",
        service_type="download",
        client_ip="192.168.1.10",
        workload_type="custom_workload",
        user_id="usr_1",
        target="https://example.com/item?id=abc",
        tier="premium",
    )
    assert job.job_id == "sub_job_1"
    assert job.status == JobStatus.QUEUED
    assert "sub_job_1" not in jobs
    assert "job:state:sub_job_1" in fake_redis.kv
    lane_items = fake_redis.streams["jobs:stream:light:premium"]
    assert len(lane_items) == 1
    assert lane_items[0][1]["job_id"] == "sub_job_1"


@pytest.mark.asyncio
async def test_job_submission_dedup_active_proxy_and_stale_terminal_reacquire(fake_redis: _FakeStreamRedis) -> None:
    sub, jobs, _ = _create_submission()

    fake_redis.kv["job:dedup:shared_hash"] = "active_owner_job"
    fake_redis.kv["job:state:active_owner_job"] = json.dumps({"status": "processing", "progress": 42})

    existing = await sub.submit(
        job_id="follower_1",
        service_type="download",
        client_ip="127.0.0.1",
        content_hash="shared_hash",
    )
    assert existing.job_id == "active_owner_job"
    assert existing.status == JobStatus.PROCESSING
    assert existing.progress == 42
    assert "active_owner_job" not in jobs

    # If the previous dedup owner already reached a terminal status, stale dedup is released and re-acquired!
    fake_redis.kv["job:state:active_owner_job"] = json.dumps({"status": "complete", "progress": 100})
    new_job = await sub.submit(
        job_id="fresh_rerun_job",
        service_type="download",
        client_ip="127.0.0.1",
        content_hash="shared_hash",
    )
    assert new_job.job_id == "fresh_rerun_job"
    assert fake_redis.kv["job:dedup:shared_hash"] == "fresh_rerun_job"


@pytest.mark.asyncio
async def test_job_submission_rejects_full_queue_and_missing_cluster_pool(
    fake_redis: _FakeStreamRedis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sub, _, _ = _create_submission()
    monkeypatch.setattr(Settings, "MAX_QUEUE_DEPTH", 2)
    fake_redis.streams["jobs:stream:io:guest"] = [("1-0", {"job_id": "q1"}), ("2-0", {"job_id": "q2"})]

    with pytest.raises(RateLimitError):
        await sub.submit(job_id="over_depth", service_type="dl", client_ip="127.0.0.1", workload_type="io")

    # Active cluster workers serving ONLY "io" must reject "ml" submissions with 503
    hb = WorkerHeartbeat(
        node_id="worker-io-only",
        pid=101,
        hostname="h1",
        enabled_pools=["io"],
        active_jobs=0,
        load_level="normal",
        gpu_health="unavailable",
        updated_at=9999999999.0,
    )
    fake_redis.zsets["workers:nodes"] = {"worker-io-only": 9999999999.0}
    fake_redis.kv["worker:node:worker-io-only"] = hb.model_dump_json()

    with pytest.raises(AppError) as no_pool_exc:
        await sub.submit(job_id="ml_no_worker", service_type="infer", client_ip="127.0.0.1", workload_type="ml")
    assert no_pool_exc.value.status_code == 503


@pytest.mark.asyncio
async def test_job_submission_releases_redis_dedup_when_distributed_quota_rejects(fake_redis: _FakeStreamRedis) -> None:
    sub, jobs, _ = _create_submission()
    fake_redis.dedup_fail_quota = True

    with pytest.raises(RateLimitError):
        await sub.submit(
            job_id="sub_quota_reject",
            service_type="download",
            client_ip="10.0.0.88",
            content_hash="hash_should_release",
        )

    assert "job:dedup:hash_should_release" not in fake_redis.kv
    assert "sub_quota_reject" not in jobs
