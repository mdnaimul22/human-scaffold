from __future__ import annotations
import asyncio
import os
import time
import uuid
import pytest
from src.apps.system import (
    CircuitState,
    LoadLevel,
    ResourcePermit,
    TokenType,
    UserTier,
    WorkloadProfile,
)
from src.apps.system import SystemManager, get_system_manager
from src.config import Settings, delete, read_text, write_text


@pytest.fixture(autouse=True)
def clean_system_manager() -> None:
    SystemManager.reset_instance()
    yield
    SystemManager.reset_instance()


def test_system_manager_singleton_lifecycle() -> None:
    sm1 = get_system_manager()
    sm2 = SystemManager.get_instance()
    assert sm1 is sm2
    SystemManager.reset_instance()
    sm3 = get_system_manager()
    assert sm3 is not sm1


@pytest.mark.asyncio
async def test_system_manager_start_stop() -> None:
    sm = get_system_manager()
    sm.reaper_interval = 0.05
    sm.start()
    assert sm._running is True
    assert sm._reaper_task is not None
    await asyncio.sleep(0.06)
    sm.stop()
    assert sm._running is False
    assert sm._reaper_task is None


def test_system_manager_telemetry_and_stress() -> None:
    sm = get_system_manager()
    snapshot = sm.get_snapshot()
    assert snapshot.cpu.logical_cores >= 1
    assert snapshot.ram.total_bytes > 0

    load_level = sm.get_load_level()
    assert load_level in (LoadLevel.NORMAL, LoadLevel.ELEVATED, LoadLevel.CRITICAL, LoadLevel.EMERGENCY)

    stress = sm.get_stress_level(snapshot)
    assert stress in ("normal", "elevated", "critical")

    saturated = sm.is_cpu_saturated(snapshot.cpu)
    assert saturated in (True, False)

    pressured = sm.is_memory_pressured(snapshot.ram)
    assert pressured in (True, False)


@pytest.mark.asyncio
async def test_system_manager_snapshot_async() -> None:
    sm = get_system_manager()
    snapshot = await sm.get_snapshot_async(force_refresh=True)
    assert snapshot.cpu.logical_cores >= 1


def test_system_manager_circuit_breaker_flow() -> None:
    sm = get_system_manager()
    device = "test_gpu"
    sm.reset_device_circuit(device)

    assert sm.can_execute_device(device) is True
    assert sm.get_device_circuit_state(device) == CircuitState.CLOSED

    for _ in range(3):
        sm.record_device_failure(device, reason="simulated driver crash")

    assert sm.get_device_circuit_state(device) == CircuitState.OPEN
    assert sm.can_execute_device(device) is False

    sm.reset_device_circuit(device)
    assert sm.get_device_circuit_state(device) == CircuitState.CLOSED
    assert sm.can_execute_device(device) is True


@pytest.mark.asyncio
async def test_system_manager_lease_context_manager() -> None:
    sm = get_system_manager()
    job_id = "job_test_cm"

    initial_active = sm.get_active_count("compute")

    async with sm.lease("compute", job_id, timeout=5.0) as lease:
        assert lease.job_id == job_id
        assert lease.workload_type == "compute"
        assert lease.is_active is True
        assert sm.get_active_count("compute") == initial_active + 1

    assert sm.get_active_count("compute") == initial_active


def test_system_manager_sync_permit_acquisition() -> None:
    sm = get_system_manager()
    job_id = "job_test_sync"

    lease = sm.acquire_permit_sync("io", job_id, timeout=5.0)
    try:
        assert lease.job_id == job_id
        assert sm.get_active_count("io") >= 1
    finally:
        sm.release_permit(lease)


def test_system_manager_reap_expired_leases() -> None:
    sm = get_system_manager()
    lease = sm.lease_tracker.create_lease("compute", "job_exp", ttl=0.01)
    time.sleep(0.02)
    reaped = sm.reap_expired_leases()
    assert reaped >= 1


def test_system_manager_thread_budget() -> None:
    sm = get_system_manager()

    decision_compute = sm.calculate_thread_budget("compute")
    assert decision_compute.allocated_threads >= 1
    assert decision_compute.logical_cores >= 1

    args_compute = sm.get_thread_args("compute")
    assert args_compute[0] == "-threads"
    assert int(args_compute[1]) >= 1

    decision_bg = sm.calculate_thread_budget("background")
    assert decision_bg.allocated_threads <= 2

    decision_light = sm.calculate_thread_budget("light")
    assert decision_light.allocated_threads <= 4


@pytest.mark.asyncio
async def test_system_manager_dynamic_workload_lifecycle() -> None:
    sm = get_system_manager()
    profile = WorkloadProfile(
        name="custom_smart_crop",
        token_type=TokenType.GPU.value,
        base_slots=3,
        max_thread_cap=4,
        degradation_matrix={
            LoadLevel.NORMAL: 1.0,
            LoadLevel.ELEVATED: 0.5,
            LoadLevel.CRITICAL: 0.25,
            LoadLevel.EMERGENCY: 0.0,
        },
    )
    sm.register_workload(profile)
    assert sm.has_workload_profile("custom_smart_crop") is True
    assert sm.get_capacity("custom_smart_crop", LoadLevel.NORMAL) == 3
    assert sm.get_capacity("custom_smart_crop", LoadLevel.EMERGENCY) == 0

    all_caps = sm.get_all_workload_capacities(LoadLevel.NORMAL)
    assert "custom_smart_crop" in all_caps
    assert all_caps["custom_smart_crop"] == 3

    decision = sm.calculate_thread_budget("custom_smart_crop", max_threads_cap=16)
    assert decision.allocated_threads <= 4

    async with sm.lease("custom_smart_crop", "job_crop_99", timeout=5.0) as lease:
        assert lease.workload_type == "custom_smart_crop"
        assert sm.get_active_count("custom_smart_crop") == 1
    assert sm.get_active_count("custom_smart_crop") == 0


@pytest.mark.asyncio
async def test_system_manager_user_tier_permit_allocation() -> None:
    sm = get_system_manager()
    guest_permit = await sm.acquire_resource_permit("io", "job_guest", user_tier=UserTier.GUEST, timeout=5.0)
    assert guest_permit.user_tier == UserTier.GUEST
    assert guest_permit.allocated_threads >= 1
    assert guest_permit.allocated_memory_mb == 256
    assert guest_permit.gpu_enabled is False
    assert sm.get_active_count("io") == 1

    registered_permit = await sm.acquire_resource_permit("io", "job_reg", user_tier=UserTier.REGISTERED, timeout=5.0)
    assert registered_permit.user_tier == UserTier.REGISTERED
    assert registered_permit.allocated_threads >= guest_permit.allocated_threads
    assert registered_permit.allocated_memory_mb == 512
    assert sm.get_active_count("io") == 2

    sm.release_resource_permit(guest_permit)
    sm.release_resource_permit(registered_permit)
    assert guest_permit.released is True
    assert registered_permit.released is True
    assert sm.get_active_count("io") == 0


@pytest.mark.asyncio
async def test_system_manager_start_async_banner_status_and_config_reload() -> None:
    sm = get_system_manager()
    snap = await sm.start_async()
    try:
        assert snap.cpu.logical_cores >= 1
        status = await sm.get_status_snapshot_async(force_refresh=False)
        assert status.budget.usable_cpu_threads >= 1
        assert "compute" in status.workload_capacities

        log_path = f"{Settings.LOG_DIR}/system.log"
        log_text = read_text(log_path)
        for marker in ("system.startup.cpu", "system.startup.ram", "system.startup.gpu", "system.startup.policy"):
            assert marker in log_text

        sm.record_device_failure("test_dev", "err")
        sm.reset_all_circuits()
        assert sm.get_device_circuit_state("test_dev") == CircuitState.CLOSED

        rel_cfg = f"tmp/test_tmp/sys_mgr_cfg_{os.getpid()}_{uuid.uuid4().hex[:6]}.env"
        orig_cfg = Settings.SYSTEM_CONFIG_FILE
        orig_cap = Settings.SYSTEM_MAX_CPU_USAGE_PERCENT
        orig_env = os.environ.get("SYSTEM_MAX_CPU_USAGE_PERCENT")
        try:
            Settings.SYSTEM_CONFIG_FILE = rel_cfg
            sm._sync_config_state()
            write_text(rel_cfg, "SYSTEM_MAX_CPU_USAGE_PERCENT=82.0\n")
            changed = await sm._check_config_reload()
            assert "SYSTEM_MAX_CPU_USAGE_PERCENT" in changed
            assert Settings.SYSTEM_MAX_CPU_USAGE_PERCENT == 82.0
        finally:
            Settings.SYSTEM_CONFIG_FILE = orig_cfg
            Settings.SYSTEM_MAX_CPU_USAGE_PERCENT = orig_cap
            if orig_env is None:
                os.environ.pop("SYSTEM_MAX_CPU_USAGE_PERCENT", None)
            else:
                os.environ["SYSTEM_MAX_CPU_USAGE_PERCENT"] = orig_env
            delete(rel_cfg)

        sm.reserve_workload_slot("network")
        assert sm.get_active_count("network") == 1
        sm.release_workload_slot("network")
        assert sm.get_active_count("network") == 0
    finally:
        await sm.stop_async()


@pytest.mark.asyncio
async def test_system_manager_hot_reload_updates_all_runtime_properties_and_diff_log() -> None:
    from src.config import format_env_changes

    assert format_env_changes({
        "SYSTEM_HEARTBEAT_INTERVAL_SEC": (60.0, 300.0),
        "JWT_SECRET_KEY": ("old", "new"),
    }) == "JWT_SECRET_KEY=***, SYSTEM_HEARTBEAT_INTERVAL_SEC=60.0->300.0"

    sm = get_system_manager()
    rel_cfg = f"tmp/test_tmp/sys_hot_all_{os.getpid()}_{uuid.uuid4().hex[:6]}.env"
    tracked_keys = (
        "SYSTEM_CONFIG_FILE",
        "SYSTEM_REAPER_INTERVAL_SEC",
        "SYSTEM_GPU_CANARY_TIMEOUT_SEC",
        "SYSTEM_BREAKER_FAILURE_THRESHOLD",
        "SYSTEM_BREAKER_COOLDOWN_SEC",
        "SYSTEM_BREAKER_HALF_OPEN_TIMEOUT_SEC",
        "SYSTEM_HEARTBEAT_INTERVAL_SEC",
        "SYSTEM_GPU_TEMP_HYSTERESIS_C",
        "SYSTEM_GPU_TRANSITION_COOLDOWN_SEC",
    )
    orig_settings = {k: Settings.__dict__[k] for k in tracked_keys}
    orig_env = {k: os.environ.get(k) for k in tracked_keys}
    try:
        Settings.SYSTEM_CONFIG_FILE = rel_cfg
        sm._sync_config_state()
        write_text(
            rel_cfg,
            "\n".join([
                "SYSTEM_REAPER_INTERVAL_SEC=45.0",
                "SYSTEM_GPU_CANARY_TIMEOUT_SEC=7.5",
                "SYSTEM_BREAKER_FAILURE_THRESHOLD=5",
                "SYSTEM_BREAKER_COOLDOWN_SEC=120.0",
                "SYSTEM_BREAKER_HALF_OPEN_TIMEOUT_SEC=25.0",
                "SYSTEM_HEARTBEAT_INTERVAL_SEC=300.0",
                "SYSTEM_GPU_TEMP_HYSTERESIS_C=7",
                "SYSTEM_GPU_TRANSITION_COOLDOWN_SEC=45.0",
            ]) + "\n",
        )
        changed = await sm._check_config_reload()
        assert "SYSTEM_REAPER_INTERVAL_SEC" in changed
        assert sm.reaper_interval == 45.0
        assert sm.probe.canary_timeout == 7.5
        assert sm.circuit_breaker.failure_threshold == 5
        assert sm.circuit_breaker.cooldown_period == 120.0
        assert sm.circuit_breaker.half_open_timeout == 25.0

        status = sm.get_status_snapshot(force_refresh=False)
        assert status.active_limits["SYSTEM_HEARTBEAT_INTERVAL_SEC"] == 300.0
        assert status.active_limits["SYSTEM_REAPER_INTERVAL_SEC"] == 45.0
        assert status.active_limits["SYSTEM_GPU_TEMP_HYSTERESIS_C"] == 7
        assert status.active_limits["SYSTEM_GPU_TRANSITION_COOLDOWN_SEC"] == 45.0
    finally:
        for k, v in orig_settings.items():
            Settings.__dict__[k] = v
        for k, v in orig_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        delete(rel_cfg)


def test_system_manager_gpu_transition_log_cooldown_suppresses_spam(monkeypatch: pytest.MonkeyPatch) -> None:
    from unittest.mock import MagicMock
    from src.apps.system import GpuHealthState
    import src.apps.system.manager as mgr_mod

    sm = get_system_manager()
    snap = sm.get_snapshot()
    monkeypatch.setattr(Settings, "SYSTEM_GPU_TRANSITION_COOLDOWN_SEC", 120.0)
    monkeypatch.setattr(Settings, "SYSTEM_LOAD_TRANSITION_COOLDOWN_SEC", 120.0)
    warn_spy = MagicMock()
    info_spy = MagicMock()
    monkeypatch.setattr(mgr_mod.logger, "warning", warn_spy)
    monkeypatch.setattr(mgr_mod.logger, "info", info_spy)

    sm._log_gpu_transition(snap, GpuHealthState.HEALTHY, GpuHealthState.THERMAL_THROTTLED, "temp=85C>=83C", 100.0)
    assert warn_spy.call_count == 1
    assert sm._suppressed_gpu_logs == 0

    sm._log_gpu_transition(snap, GpuHealthState.THERMAL_THROTTLED, GpuHealthState.HEALTHY, "healthy", 105.0)
    sm._log_gpu_transition(snap, GpuHealthState.HEALTHY, GpuHealthState.THERMAL_THROTTLED, "temp=86C>=83C", 110.0)
    sm._log_gpu_transition(snap, GpuHealthState.HEALTHY, GpuHealthState.THERMAL_THROTTLED, "temp=84C>=83C", 250.0)
    assert info_spy.call_count == 0
    assert warn_spy.call_count == 1
    assert sm._suppressed_gpu_logs == 3

    sm._log_gpu_transition(snap, GpuHealthState.THERMAL_THROTTLED, GpuHealthState.HEALTHY, "healthy", 251.0)
    assert info_spy.call_count == 1
    assert "from=thermal_throttled to=healthy" in info_spy.call_args[0][0]
    assert "suppressed=3" in info_spy.call_args[0][0]
    assert sm._suppressed_gpu_logs == 0

    budget = sm.get_budget(snap)
    sm._log_load_transition(snap, LoadLevel.NORMAL, LoadLevel.ELEVATED, "cpu=76%", budget, 0, 100.0)
    sm._log_load_transition(snap, LoadLevel.ELEVATED, LoadLevel.NORMAL, "healthy", budget, 0, 110.0)
    assert info_spy.call_count == 1
    sm._log_load_transition(snap, LoadLevel.NORMAL, LoadLevel.EMERGENCY, "cpu=97%", budget, 0, 115.0)
    assert warn_spy.call_count == 3
