from __future__ import annotations
from unittest.mock import MagicMock, patch
import pytest
from src.apps.system import GpuHealthState
from src.schema.system import SubsystemStatus
from src.services.apps.system import SystemService


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        (GpuHealthState.HEALTHY, SubsystemStatus.HEALTHY),
        (GpuHealthState.VRAM_PRESSURED, SubsystemStatus.DEGRADED),
        (GpuHealthState.THERMAL_THROTTLED, SubsystemStatus.DEGRADED),
        (GpuHealthState.UTIL_SATURATED, SubsystemStatus.DEGRADED),
        (GpuHealthState.CIRCUIT_OPEN, SubsystemStatus.DEGRADED),
        (GpuHealthState.CAPABILITY_FAILED, SubsystemStatus.DEGRADED),
        (GpuHealthState.UNAVAILABLE, SubsystemStatus.UNHEALTHY),
        (GpuHealthState.DISABLED, SubsystemStatus.UNHEALTHY),
    ],
)
def test_system_service_check_gpu_maps_all_health_states(
    state: GpuHealthState,
    expected: SubsystemStatus,
) -> None:
    mock_sm = MagicMock()
    mock_sm.get_gpu_health.return_value = (state, f"reason:{state.value}")
    with patch("src.services.apps.system.get_system_manager", return_value=mock_sm):
        report = SystemService()._check_gpu()
    assert report.status == expected


@pytest.mark.asyncio
async def test_system_service_readiness_includes_redis_health() -> None:
    from unittest.mock import AsyncMock
    from src.schema.system import ReadinessStatus

    svc = SystemService()
    mock_db = MagicMock()
    mock_db.ping = AsyncMock(return_value=True)
    mock_redis_down = MagicMock()
    mock_redis_down.ping = AsyncMock(side_effect=RuntimeError("redis offline"))
    mock_sm = MagicMock()
    mock_sm.get_gpu_health.return_value = (GpuHealthState.HEALTHY, "ok")
    mock_jm = MagicMock()
    mock_jm.active_count.return_value = 0

    with patch("src.services.apps.system.get_db_manager", return_value=mock_db), \
         patch("src.services.apps.system.get_redis_manager", return_value=mock_redis_down), \
         patch("src.services.apps.system.get_system_manager", return_value=mock_sm), \
         patch("src.services.apps.system.get_job_manager", return_value=mock_jm):
        res_down = await svc.evaluate_readiness(force_refresh=True)

    assert res_down.status == ReadinessStatus.UNREADY
    assert res_down.checks.redis.status == SubsystemStatus.UNHEALTHY
    assert any("redis:" in r for r in res_down.degraded_reasons)

    mock_redis_up = MagicMock()
    mock_redis_up.ping = AsyncMock(return_value=True)
    with patch("src.services.apps.system.get_db_manager", return_value=mock_db), \
         patch("src.services.apps.system.get_redis_manager", return_value=mock_redis_up), \
         patch("src.services.apps.system.get_system_manager", return_value=mock_sm), \
         patch("src.services.apps.system.get_job_manager", return_value=mock_jm):
        res_up = await svc.evaluate_readiness(force_refresh=True)

    assert res_up.checks.redis.status == SubsystemStatus.HEALTHY
