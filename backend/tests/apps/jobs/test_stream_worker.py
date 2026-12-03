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
from src.apps.system import SystemManager
from src.config import Settings, delete, write_text
from src.helpers import ExternalServiceError
from src.schema import JobStatus


@pytest.fixture(autouse=True)
def _clean_env() -> None:
    SystemManager.reset_instance()
    JobManager.reset_instance()
    SseManager.reset_instance()
    RedisManager.reset_instance()
    delete("data/jobs_journal.json")
    yield
    SystemManager.reset_instance()
    JobManager.reset_instance()
    SseManager.reset_instance()
    RedisManager.reset_instance()
    delete("data/jobs_journal.json")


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
async def test_redis_stream_mode_requires_connected_redis(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(Settings, "JOB_EXECUTION_MODE", "redis_stream")
    jm = JobManager(journal_path="tmp/test_tmp/stream_req_journal.json")
    try:
        with pytest.raises(ExternalServiceError):
            await jm.submit("j_no_redis", "demo_svc", "127.0.0.1", workload_type="io")
    finally:
        await jm.shutdown()
        delete("tmp/test_tmp/stream_req_journal.json")


@pytest.mark.asyncio
async def test_api_pod_enqueues_and_separate_worker_pod_executes_by_priority_live_redis(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(Settings, "JOB_EXECUTION_MODE", "redis_stream")
    prefix = "test_stream_e2e"
    redis = RedisManager(key_prefix=prefix)
    await redis.start()
    await redis.delete_pattern("*")

    sse = SseManager(redis_client=redis)
    await sse.start()

    api_jm = JobManager(journal_path="tmp/test_tmp/api_stream_journal.json")
    worker_jm = JobManager(journal_path="tmp/test_tmp/wrk_stream_journal.json")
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

            # Enqueue guest first, then premium, then a pre-canceled registered job from API pod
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
            # API pod must NOT retain queued jobs locally or increment local IP counters
            assert api_jm.get("job_guest_1") is None
            assert api_jm.control.ip_active["198.51.100.1"] == 0
            # Redis distributed IP quota holds 3 active jobs across the API pod
            assert await redis.get("job:quota:ip:198.51.100.1") == "3"

            # Cancel one job before worker consumes it
            await api_jm.cancel_job("job_cancel_1", reason="abort_in_queue", requester_id="usr_c")

            # Separate worker pod processes all 3 messages in strict tier priority:
            # 1) premium, 2) registered (canceled), 3) guest
            assert await worker_jm.process_stream_once(block_ms=None, wait=True) == 1
            assert await worker_jm.process_stream_once(block_ms=None, wait=True) == 1
            assert await worker_jm.process_stream_once(block_ms=None, wait=True) == 1
            assert await worker_jm.process_stream_once(block_ms=None, wait=True) == 0

            # Wait briefly for async Redis state drain
            await asyncio.sleep(0.05)

            assert execution_order == ["prem_item:usr_p", "guest_item:usr_g"]

            prem_state = json.loads(await redis.get("job:state:job_prem_1") or "{}")
            assert prem_state["status"] == "complete"
            assert prem_state["user_id"] == "usr_p"

            cancel_state = json.loads(await redis.get("job:state:job_cancel_1") or "{}")
            assert cancel_state["status"] == "canceled"

            guest_state = json.loads(await redis.get("job:state:job_guest_1") or "{}")
            assert guest_state["status"] == "complete"

            # Distributed IP quota and dedup keys must all be cleanly released!
            assert await redis.get("job:quota:ip:198.51.100.1") is None
            assert await redis.get("job:dedup:h_prem_1") is None
            assert await redis.get("job:dedup:h_cancel_1") is None
            assert await redis.get("job:dedup:h_guest_1") is None
    finally:
        await api_jm.shutdown()
        await worker_jm.shutdown()
        await sse.stop()
        await redis.delete_pattern("*")
        await redis.stop()
        delete("tmp/test_tmp/api_stream_journal.json")
        delete("tmp/test_tmp/wrk_stream_journal.json")
        delete("tmp/test_tmp/stream_out_prem_item.txt")
        delete("tmp/test_tmp/stream_out_guest_item.txt")
