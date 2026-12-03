import pytest
from src.apps.jobs.helpers.control import JobControl
from src.helpers import ExternalServiceError, RateLimitError
from src.apps.system import SystemManager

@pytest.fixture(autouse=True)
def clean_system() -> None:
    SystemManager.reset_instance()
    yield
    SystemManager.reset_instance()

@pytest.mark.asyncio
async def test_job_control_acquire_and_release_resource_token() -> None:
    control = JobControl(SystemManager.get_instance())
    assert control.active_tokens == 0

    lease = await control.acquire_resource_token(workload_type="encode", job_id="job_ctrl_1", timeout=5.0)
    assert lease is not None
    assert lease.workload_type == "encode"
    assert control.active_tokens == 1

    await control.release_resource_token("job_ctrl_1")
    assert control.active_tokens == 0

@pytest.mark.asyncio
async def test_job_control_reap_expired_tokens() -> None:
    control = JobControl(SystemManager.get_instance())
    lease = await control.acquire_resource_token(workload_type="download", job_id="job_exp_1", timeout=5.0)
    assert lease is not None
    assert control.active_tokens == 1

    control._active_tokens["job_exp_1"] = 0.0
    reaped = await control.reap_expired_tokens(ttl=1.0)
    assert "job_exp_1" in reaped
    assert control.active_tokens == 0

def test_job_control_check_capacity_ip_limit() -> None:
    control = JobControl(SystemManager.get_instance())
    client_ip = "192.168.1.100"
    control.ip_active[client_ip] = 50

    with pytest.raises(RateLimitError):
        control.check_capacity(client_ip)

@pytest.mark.asyncio
async def test_job_control_registration_and_release_lifecycle() -> None:
    control = JobControl(SystemManager.get_instance())
    client_ip = "10.0.0.1"
    user_id = "usr_123"
    content_hash = "hash_abc"
    job_id = "job_reg_1"

    await control.register_submission(client_ip, content_hash, job_id, user_id=user_id)
    assert control.ip_active[client_ip] == 1
    assert control.user_active[user_id] == 1
    assert control.dedup_index[content_hash] == job_id

    await control.release_job(client_ip, content_hash, job_id=job_id, user_id=user_id)
    assert control.ip_active[client_ip] == 0
    assert control.user_active[user_id] == 0
    assert content_hash not in control.dedup_index

def test_job_control_strictly_requires_system_manager() -> None:
    with pytest.raises(ExternalServiceError):
        JobControl(None)


@pytest.mark.asyncio
async def test_job_control_distributed_quota_enforces_limits_across_workers() -> None:
    from unittest.mock import patch
    from src.config import Settings

    class _SharedQuotaRedis:
        connected = True

        def __init__(self) -> None:
            self.counts: dict[str, int] = {}

        async def acquire_concurrency_quota(
            self, keys: tuple[str, ...], limits: tuple[int, ...], ttl: int = 1860
        ) -> tuple[bool, int]:
            for idx, (k, lim) in enumerate(zip(keys, limits), start=1):
                if self.counts.get(k, 0) >= lim:
                    return False, idx
            for k in keys:
                self.counts[k] = self.counts.get(k, 0) + 1
            return True, 0

        async def release_concurrency_quota(self, keys: tuple[str, ...]) -> None:
            for k in keys:
                val = self.counts.get(k, 0)
                if val > 1:
                    self.counts[k] = val - 1
                else:
                    self.counts.pop(k, None)

    shared_redis = _SharedQuotaRedis()
    sm = SystemManager.get_instance()
    ctrl_worker_a = JobControl(sm)
    ctrl_worker_b = JobControl(sm)
    ip = "203.0.113.42"

    with patch("src.apps.jobs.helpers.control.get_redis_manager", return_value=shared_redis):
        # Fill IP quota across worker A
        for i in range(Settings.MAX_ACTIVE_JOBS_PER_IP):
            await ctrl_worker_a.acquire_distributed_quota(f"j_a_{i}", ip, user_id=f"u_{i}", tier="registered")

        # Worker B has 0 local active jobs, yet must be rejected by shared Redis IP quota!
        with pytest.raises(RateLimitError):
            await ctrl_worker_b.acquire_distributed_quota("j_b_over", ip, user_id="u_other", tier="registered")

        # Releasing one job on Worker A frees a slot for Worker B
        await ctrl_worker_a.release_job(ip, None, job_id="j_a_0", user_id="u_0")
        await ctrl_worker_b.acquire_distributed_quota("j_b_ok", ip, user_id="u_other", tier="registered")
        assert shared_redis.counts[f"job:quota:ip:{ip}"] == Settings.MAX_ACTIVE_JOBS_PER_IP
        await ctrl_worker_b.release_job(ip, None, job_id="j_b_ok", user_id="u_other")
