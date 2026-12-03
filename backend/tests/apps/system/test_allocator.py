import concurrent.futures
from src.apps.system import LoadLevel, TokenType, WorkloadProfile
from src.apps.system.helpers import ResourceAllocator


def test_allocator_seeds_default_profiles() -> None:
    allocator = ResourceAllocator(max_compute_slots=2, max_io_slots=10, max_light_slots=4)
    assert allocator.has_profile("compute")
    assert allocator.has_profile("io")
    assert allocator.has_profile("light")
    assert allocator.has_profile("background")
    assert allocator.has_profile("ml")
    assert allocator.has_profile("gpu")
    assert allocator.has_profile("network")
    assert allocator.get_capacity("compute", LoadLevel.NORMAL) == 2
    assert allocator.get_capacity("io", LoadLevel.NORMAL) == 10


def test_allocator_dynamic_profile_registration() -> None:
    allocator = ResourceAllocator()
    custom_profile = WorkloadProfile(
        name="custom_transcribe",
        token_type=TokenType.HYBRID.value,
        base_slots=8,
        degradation_matrix={
            LoadLevel.NORMAL: 1.0,
            LoadLevel.ELEVATED: 0.5,
            LoadLevel.CRITICAL: 0.0,
            LoadLevel.EMERGENCY: 0.0,
        },
    )
    allocator.register_profile(custom_profile)
    assert allocator.has_profile("custom_transcribe")
    assert allocator.get_capacity("custom_transcribe", LoadLevel.NORMAL) == 8
    assert allocator.get_capacity("custom_transcribe", LoadLevel.ELEVATED) == 4
    assert allocator.get_capacity("custom_transcribe", LoadLevel.CRITICAL) == 0


def test_allocator_unknown_workload_fallback() -> None:
    allocator = ResourceAllocator()
    assert allocator.has_profile("unregistered_task") is False
    assert allocator.get_capacity("unregistered_task", LoadLevel.NORMAL) == 1
    assert allocator.get_capacity("unregistered_task", LoadLevel.EMERGENCY) == 0


def test_allocator_admission_and_release_lifecycle() -> None:
    allocator = ResourceAllocator(max_compute_slots=1)
    assert allocator.can_admit("compute", LoadLevel.NORMAL) is True
    allocator.allocate("compute")
    assert allocator.get_active("compute") == 1
    assert allocator.can_admit("compute", LoadLevel.NORMAL) is False

    allocator.release("compute")
    assert allocator.get_active("compute") == 0
    assert allocator.can_admit("compute", LoadLevel.NORMAL) is True

    allocator.release("compute")
    assert allocator.get_active("compute") == 0


def test_allocator_thread_safe_concurrent_allocations() -> None:
    allocator = ResourceAllocator(max_io_slots=100)

    def worker() -> None:
        for _ in range(50):
            allocator.allocate("io")
            allocator.release("io")

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
        futures = [executor.submit(worker) for _ in range(8)]
        for f in futures:
            f.result()

    assert allocator.get_active("io") == 0


def test_allocator_get_all_capacities() -> None:
    allocator = ResourceAllocator(max_compute_slots=2, max_io_slots=4)
    caps = allocator.get_all_capacities(LoadLevel.NORMAL)
    assert "compute" in caps
    assert "io" in caps
    assert caps["compute"] == 2
    assert caps["io"] == 4
