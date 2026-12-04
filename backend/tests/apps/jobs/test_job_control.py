from unittest.mock import patch
import pytest
from src.apps.jobs.helpers.control import JobControl
from src.apps.jobs.helpers.pools import WorkerPoolRegistry
from src.apps.system import SystemManager
from src.config import Settings
from src.helpers import AppError, ExternalServiceError, RateLimitError


@pytest.fixture(autouse=True)
def clean_system() -> None:
    SystemManager.reset_instance()
    yield
    SystemManager.reset_instance()


@pytest.mark.asyncio
async def test_job_control_acquire_renew_and_release_resource_permit() -> None:
    control = JobControl(SystemManager.get_instance())
    assert control.active_tokens == 0

    permit = await control.acquire_resource_permit(workload_type="compute", job_id="job_ctrl_1", timeout=5.0)
    assert permit is not None
    assert permit.workload_type == "compute"
    assert permit.breaker_device_key == "gpu"
    assert control.active_tokens == 1

    renewed = await control.renew_active_tokens({"job_ctrl_1"}, ttl=600.0)
    assert renewed == 1

    await control.release_resource_token("job_ctrl_1")
    assert control.active_tokens == 0


@pytest.mark.asyncio
async def test_job_control_reap_expired_tokens() -> None:
    control = JobControl(SystemManager.get_instance())
    permit = await control.acquire_resource_permit(workload_type="io", job_id="job_exp_1", timeout=5.0)
    assert permit is not None
    assert control.active_tokens == 1

    control._active_tokens["job_exp_1"] = 0.0
    reaped = await control.reap_expired_tokens(ttl=1.0)
    assert "job_exp_1" in reaped
    assert control.active_tokens == 0


def test_job_control_check_capacity_enforces_pool_and_disk() -> None:
    sm = SystemManager.get_instance()
    control = JobControl(sm)
    control.pools = WorkerPoolRegistry(system_manager=sm, enabled_pools="io")

    with pytest.raises(AppError) as disabled_exc:
        control.check_capacity(workload_type="ml")
    assert disabled_exc.value.status_code == 503

    with patch("src.apps.jobs.helpers.control.disk_usage_mb", return_value=(64, 1000, 95.0)):
        with pytest.raises(AppError) as disk_exc:
            control.check_capacity(workload_type="io")
        assert disk_exc.value.status_code == 503
        assert "Low disk space" in str(disk_exc.value)


def test_job_control_strictly_requires_system_manager() -> None:
    with pytest.raises(ExternalServiceError):
        JobControl(None)


@pytest.mark.asyncio
async def test_job_control_distributed_zset_quota_across_workers_and_renewal() -> None:
    class _SharedZsetQuotaRedis:
        connected = True

        def __init__(self) -> None:
            self.zsets: dict[str, set[str]] = {}
            self.renewals: list[tuple[tuple[str, ...], str, int]] = []

        async def acquire_concurrency_quota(
            self,
            keys: tuple[str, ...],
            limits: tuple[int, ...],
            ttl: int = 1860,
            member: str = "",
        ) -> tuple[bool, int]:
            for idx, (k, lim) in enumerate(zip(keys, limits), start=1):
                if len(self.zsets.get(k, set())) >= lim:
                    return False, idx
            for k in keys:
                self.zsets.setdefault(k, set()).add(member or f"m_{len(self.zsets.get(k, set()))}")
            return True, 0

        async def renew_concurrency_quota(
            self,
            keys: tuple[str, ...],
            member: str,
            ttl: int = 1860,
        ) -> None:
            self.renewals.append((keys, member, ttl))

        async def release_concurrency_quota(self, keys: tuple[str, ...], member: str = "") -> None:
            for k in keys:
                bucket = self.zsets.get(k)
                if bucket is not None and member:
                    bucket.discard(member)
                    if not bucket:
                        self.zsets.pop(k, None)

    shared_redis = _SharedZsetQuotaRedis()
    sm = SystemManager.get_instance()
    ctrl_worker_a = JobControl(sm)
    ctrl_worker_b = JobControl(sm)
    ip = "203.0.113.42"

    with patch("src.apps.jobs.helpers.control.get_redis_manager", return_value=shared_redis):
        for i in range(Settings.MAX_ACTIVE_JOBS_PER_IP):
            await ctrl_worker_a.acquire_distributed_quota(f"j_a_{i}", ip, user_id=f"u_{i}", tier="registered")

        with pytest.raises(RateLimitError):
            await ctrl_worker_b.acquire_distributed_quota("j_b_over", ip, user_id="u_other", tier="registered")

        # Worker B can renew and release a job submitted on Worker A using deterministic quota keys!
        await ctrl_worker_b.renew_distributed_quota("j_a_0", client_ip=ip, user_id="u_0", ttl=900)
        assert shared_redis.renewals[-1][1] == "j_a_0"

        await ctrl_worker_b.release_job(ip, None, job_id="j_a_0", user_id="u_0")
        await ctrl_worker_b.acquire_distributed_quota("j_b_ok", ip, user_id="u_other", tier="registered")
        assert len(shared_redis.zsets[f"job:quota:ip:{ip}"]) == Settings.MAX_ACTIVE_JOBS_PER_IP
        await ctrl_worker_b.release_job(ip, None, job_id="j_b_ok", user_id="u_other")
