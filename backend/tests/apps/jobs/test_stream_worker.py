from __future__ import annotations
import asyncio
import json
from typing import Optional
from unittest.mock import patch
import pytest
from src.apps.jobs import JobManager
from src.apps.jobs.helpers.stream_worker import build_priority_lanes
from src.apps.redis import RedisManager
from src.apps.sse import SseManager
from src.apps.system import LoadLevel, SystemManager, WorkloadProfile
from src.config import Settings, delete, write_text
from src.helpers import ExternalServiceError
from src.schema import JobStatus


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


def test_build_priority_lanes_orders_premium_before_registered_before_guest() -> None:
    lanes = build_priority_lanes(["compute", "io"])
    assert lanes == [
        "jobs:stream:io:premium",
        "jobs:stream:compute:premium",
        "jobs:stream:io:registered",
        "jobs:stream:compute:registered",
        "jobs:stream:io:guest",
        "jobs:stream:compute:guest",
    ]


@pytest.mark.asyncio
async def test_redis_stream_mode_requires_connected_redis() -> None:
    jm = JobManager()
    try:
        with pytest.raises(ExternalServiceError):
            await jm.submit("j_no_redis", "demo_svc", "127.0.0.1", workload_type="io")
    finally:
        await jm.shutdown()


@pytest.mark.asyncio
async def test_api_pod_enqueues_and_separate_worker_pod_executes_by_priority_live_redis() -> None:
    prefix = "test_stream_e2e"
    redis = RedisManager(key_prefix=prefix)
    await redis.start()
    await redis.delete_pattern("*")

    sse = SseManager(redis_client=redis)
    await sse.start()

    api_jm = JobManager()
    worker_jm = JobManager()
    execution_order: list[str] = []

    async def demo_handler(target: str = "", params: Optional[dict] = None, **kwargs) -> str:
        execution_order.append(f"{target}:{kwargs.get('user_id')}")
        out_path = f"tmp/test_tmp/stream_out_{target}.txt"
        write_text(out_path, f"done:{target}")
        return out_path

    worker_jm.register_handler("demo_svc", demo_handler)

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

            j_guest = await api_jm.submit(
                "job_guest_1",
                "demo_svc",
                "198.51.100.1",
                workload_type="io",
                user_id="usr_g",
                tier="guest",
                target="guest_item",
                content_hash="h_guest_1",
            )
            j_prem = await api_jm.submit(
                "job_prem_1",
                "demo_svc",
                "198.51.100.1",
                workload_type="io",
                user_id="usr_p",
                tier="premium",
                target="prem_item",
                content_hash="h_prem_1",
            )
            j_canceled = await api_jm.submit(
                "job_cancel_1",
                "demo_svc",
                "198.51.100.1",
                workload_type="io",
                user_id="usr_c",
                tier="registered",
                target="cancel_item",
                content_hash="h_cancel_1",
            )

            assert j_guest.status == JobStatus.QUEUED
            assert j_prem.status == JobStatus.QUEUED
            assert j_canceled.status == JobStatus.QUEUED
            assert api_jm.get("job_guest_1") is None

            # Redis ZSET IP quota tracks all 3 active job IDs
            ip_members = await redis.zrangebyscore("job:quota:ip:198.51.100.1", "-inf", "+inf")
            assert set(ip_members) == {"job_guest_1", "job_prem_1", "job_cancel_1"}

            await api_jm.cancel_job("job_cancel_1", reason="abort_in_queue", requester_id="usr_c")

            assert await worker_jm.process_stream_once(block_ms=None, wait=True) == 1
            assert await worker_jm.process_stream_once(block_ms=None, wait=True) == 1
            assert await worker_jm.process_stream_once(block_ms=None, wait=True) == 1
            assert await worker_jm.process_stream_once(block_ms=None, wait=True) == 0

            await asyncio.sleep(0.05)

            assert execution_order == ["prem_item:usr_p", "guest_item:usr_g"]

            prem_state = json.loads(await redis.get("job:state:job_prem_1") or "{}")
            assert prem_state["status"] == "complete"
            assert prem_state["user_id"] == "usr_p"

            cancel_state = json.loads(await redis.get("job:state:job_cancel_1") or "{}")
            assert cancel_state["status"] == "canceled"

            guest_state = json.loads(await redis.get("job:state:job_guest_1") or "{}")
            assert guest_state["status"] == "complete"

            # Distributed ZSET quota members and dedup keys must all be cleanly released!
            assert await redis.zrangebyscore("job:quota:ip:198.51.100.1", "-inf", "+inf") == []
            assert await redis.get("job:dedup:h_prem_1") is None
            assert await redis.get("job:dedup:h_cancel_1") is None
            assert await redis.get("job:dedup:h_guest_1") is None
    finally:
        await api_jm.shutdown()
        await worker_jm.shutdown()
        await sse.stop()
        await redis.delete_pattern("*")
        await redis.stop()
        delete("tmp/test_tmp/stream_out_prem_item.txt")
        delete("tmp/test_tmp/stream_out_guest_item.txt")


@pytest.mark.asyncio
async def test_stream_worker_pull_before_dequeue_wfq_and_dead_letter_live_redis(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    prefix = "test_stream_wfq"
    redis = RedisManager(key_prefix=prefix)
    await redis.start()
    await redis.delete_pattern("*")

    sse = SseManager(redis_client=redis)
    await sse.start()

    sm = SystemManager.get_instance()
    # ML has capacity 0 under CRITICAL, while IO remains available
    sm.register_workload(
        WorkloadProfile(
            name="ml",
            token_type="gpu",
            stream_pool="ml",
            base_slots=1,
            degradation_matrix={
                LoadLevel.NORMAL: 1.0,
                LoadLevel.ELEVATED: 0.5,
                LoadLevel.CRITICAL: 0.0,
                LoadLevel.EMERGENCY: 0.0,
            },
        )
    )
    jm = JobManager(system_manager=sm)
    ran: list[str] = []
    out_file = "tmp/test_tmp/wfq_out.txt"
    write_text(out_file, "ok")

    async def fast_handler(**kwargs) -> str:
        ran.append(str(kwargs.get("target", "")))
        return out_file

    jm.register_handler("demo_svc", fast_handler)
    monkeypatch.setattr(Settings, "JOB_MAX_RETRIES", 0)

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
            # 1) Pull-Before-Dequeue: saturate ML in-flight slot -> ML stream lanes are excluded!
            jm.stream_worker._pool_in_flight["ml"] = 1
            assert all(":ml:" not in lane for lane in jm.stream_worker.available_lanes())
            jm.stream_worker._pool_in_flight["ml"] = 0

            # 2) WFQ prevents guest starvation across sustained premium burst (8 premium + 1 guest)
            for i in range(8):
                await jm.submit(
                    f"prem_{i}",
                    "demo_svc",
                    f"10.0.1.{i + 1}",
                    workload_type="io",
                    tier="premium",
                    target=f"p_{i}",
                )
            await jm.submit(
                "guest_fair",
                "demo_svc",
                "10.0.2.1",
                workload_type="io",
                tier="guest",
                target="guest_slot",
            )

            for _ in range(9):
                await jm.process_stream_once(block_ms=None, wait=True)

            # Slot index 7 in 6:3:1 WFQ cycle serves guest before the 8th premium job!
            assert "guest_slot" in ran
            assert ran.index("guest_slot") == 7

            # 3) XPENDING dead-letter finalizes stale entry exceeding JOB_MAX_RETRIES (0 -> >1 deliveries)
            dead_lane = "jobs:stream:io:guest"
            await jm.submit("dead_job", "demo_svc", "10.0.3.1", workload_type="io", target="dead_t")
            popped = await redis.xreadgroup(jm.stream_worker.group, "crashed-worker", {dead_lane: ">"}, count=1, block_ms=None)
            assert popped and popped[0][1]
            # Claim once by another worker so delivery count becomes 2 (> JOB_MAX_RETRIES + 1 = 1)
            eid = popped[0][1][0][0]
            await redis.xclaim_renew(dead_lane, jm.stream_worker.group, "crashed-worker-2", eid)
            await asyncio.sleep(0.02)
            reclaimed = await jm.stream_worker.reclaim_stale(min_idle_time_ms=1, wait=True)
            assert reclaimed >= 1
            dead_state = json.loads(await redis.get("job:state:dead_job") or "{}")
            assert dead_state["status"] == "failed"
            assert "max stream delivery" in dead_state["message"].lower()
    finally:
        await jm.shutdown()
        await sse.stop()
        await redis.delete_pattern("*")
        await redis.stop()
        delete(out_file)


@pytest.mark.asyncio
async def test_stream_worker_requeues_transient_infra_error_and_sync_db_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from sqlalchemy.exc import OperationalError
    from src.apps.jobs.helpers.journal import JobRecord

    prefix = "test_stream_transient"
    redis = RedisManager(key_prefix=prefix)
    await redis.start()
    await redis.delete_pattern("*")

    sse = SseManager(redis_client=redis)
    await sse.start()

    jm = JobManager()
    attempts = 0
    out_file = "tmp/test_tmp/transient_recover.txt"
    write_text(out_file, "ok")

    async def flaky_handler(**kwargs) -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise ExternalServiceError("Postgres", "Transient connection reset")
        return out_file

    async def always_broken(**kwargs) -> str:
        raise ExternalServiceError("Upstream", "Temporary 503 outage")

    jm.register_handler("flaky_svc", flaky_handler)
    jm.register_handler("broken_svc", always_broken)
    monkeypatch.setattr(Settings, "JOB_MAX_RETRIES", 1)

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
            # 1) Job fails transiently once -> requeued preserving ZSET quota & dedup -> succeeds on retry 2
            await jm.submit(
                "retry_ok",
                "flaky_svc",
                "10.0.4.1",
                workload_type="io",
                content_hash="hash_retry_ok",
            )
            assert await jm.process_stream_once(block_ms=None, wait=True) == 1
            requeued_state = json.loads(await redis.get("job:state:retry_ok") or "{}")
            assert requeued_state["status"] == "queued"
            assert "Retrying (1/1)" in requeued_state["message"]
            assert await redis.zrangebyscore("job:quota:ip:10.0.4.1", "-inf", "+inf") == ["retry_ok"]
            assert await redis.get("job:dedup:hash_retry_ok") == "retry_ok"

            assert await jm.process_stream_once(block_ms=None, wait=True) == 1
            done_state = json.loads(await redis.get("job:state:retry_ok") or "{}")
            assert done_state["status"] == "complete"
            assert attempts == 2
            assert await redis.zrangebyscore("job:quota:ip:10.0.4.1", "-inf", "+inf") == []
            assert await redis.get("job:dedup:hash_retry_ok") is None

            # 2) Exceeding JOB_MAX_RETRIES marks job permanently failed and frees quota/dedup
            await jm.submit(
                "retry_exhaust",
                "broken_svc",
                "10.0.4.2",
                workload_type="io",
                content_hash="hash_retry_exhaust",
            )
            assert await jm.process_stream_once(block_ms=None, wait=True) == 1
            assert await jm.process_stream_once(block_ms=None, wait=True) == 1
            fail_state = json.loads(await redis.get("job:state:retry_exhaust") or "{}")
            assert fail_state["status"] == "failed"
            assert "Transient io failure after 1 retries" in fail_state["message"]
            assert await redis.zrangebyscore("job:quota:ip:10.0.4.2", "-inf", "+inf") == []
            assert await redis.get("job:dedup:hash_retry_exhaust") is None

        # 3) JobRecord.sync_db() retries transient SQLAlchemyError automatically before failing
        db_calls = 0

        class _FakeDb:
            is_initialized = True

            def session_scope(self):
                class _Ctx:
                    async def __aenter__(self_inner):
                        return object()

                    async def __aexit__(self_inner, *args):
                        return False

                return _Ctx()

        class _FlakyRepo:
            def __init__(self, session) -> None:
                self.session = session

            async def upsert_state(self, **kwargs) -> None:
                nonlocal db_calls
                db_calls += 1
                if db_calls < 3:
                    raise OperationalError("SELECT 1", {}, Exception("connection lost"))

        with patch("src.apps.jobs.helpers.journal.get_db_manager", return_value=_FakeDb()), \
             patch("src.apps.jobs.helpers.journal.JobRepository", _FlakyRepo):
            rec = JobRecord("db_retry_job", "svc", "127.0.0.1")
            await rec.sync_db()
        assert db_calls == 3
    finally:
        await jm.shutdown()
        await sse.stop()
        await redis.delete_pattern("*")
        await redis.stop()
        delete(out_file)
