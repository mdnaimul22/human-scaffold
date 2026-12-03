# system.py DOX

> *`src/apps/system/` acts as the "Central Resource Bank & Hardware Control Plane":*
> *It remains completely agnostic to specific business applications.*
> *It monitors host CPU, RAM, cgroup limits, and multi-tier GPU health, enforces configuration-driven 90% hard usage ceilings from `env/.system`, and issues atomic multi-dimensional capacity permits (`ResourcePermit` + `ResourceLease`).*

## Purpose

- Own the `src/apps/system` platform resource substrate and hardware control plane.
- Detect host CPU topology (physical, logical, cgroup v2 quota, EWMA utilization), memory (total, available, swap, cgroup v2, application process-tree RSS), and multi-tier GPU hardware (`pynvml` primary → `nvidia-smi` fallback incl. WSL2 `/usr/lib/wsl/lib` → render node DRM/VAAPI check, zero `torch` import) with an optional pluggable accelerator capability probe (`set_gpu_capability_probe`).
- Enforce configuration-driven resource caps (`Settings.SYSTEM_*`, hot-reloaded at runtime from `env/.system` with atomic Pydantic validation) and fair-share allocation across `UserTier` (`GUEST`, `REGISTERED`, `PREMIUM`) and `LoadLevel` (`NORMAL`, `ELEVATED`, `CRITICAL`, `EMERGENCY`) with damped de-escalation hysteresis.
- Prevent CPU/RAM/GPU/VRAM oversubscription via an atomic resource ledger (`LeaseTracker`) and per-loop FIFO waiter wakeup (`ResourceGovernor`).
- Maintain closed-loop device circuit breakers (`HardwareCircuitBreaker`) so failing GPU executions automatically downgrade hybrid workloads to CPU.
- Emit structured lifecycle observability into `logs/system.log` (`system.startup.*` inventory banner, `system.load.transition`, `system.gpu.transition`, periodic `system.heartbeat`, `config.reloaded`, and `permit.*`/`lease.*` events) mirrored to `logs/telemetry.jsonl`.

## Ownership

- `src/apps/system/manager.py` owns the public facade and lifecycle orchestrator (`SystemManager`, `get_system_manager()`).
- `src/apps/system/helpers/` owns isolated sub-engine workers:
  - `gpu_detector.py` — `GpuDetector` (`pynvml` → `nvidia-smi` → DRM/VAAPI + pluggable capability probe + clean shutdown).
  - `probe.py` — `HardwareProbe` (non-blocking sampler, CPU warmup/EWMA, process-tree RSS, cgroups v2, SHA-256 hardware fingerprint, leak-free `weakref.WeakKeyDictionary` for event loop locks).
  - `profiler.py` — `HardwareProfiler` (config-driven thresholds, hysteresis `LoadLevel`, orthogonal `GpuHealthState`).
  - `budget.py` — `ResourceBudgetCalculator` & `PermitAllocationDecision` (90% usable ceilings and fair-share multi-dimensional permit calculation).
  - `allocator.py` — `ResourceAllocator` (universal seeded workload profiles: `io`, `compute`, `light`, `gpu`, `ml`, `network`, `background`, extensible via `register_profile()`).
  - `lease_tracker.py` — `LeaseTracker` (atomic multi-dimensional ledger accounting for slots/threads/RAM/GPU sessions/VRAM + TTL reaping).
  - `governor.py` — `ResourceGovernor` (single-step atomic `acquire_resource_permit`, in-place waiter cleanup, unified `evaluate_state()`, and RAM starvation 503 guard).
  - `circuit_breaker.py` — `HardwareCircuitBreaker` (CLOSED/OPEN/HALF_OPEN state machine + `reset_all()` + `list_states()`).
  - `validator.py` — Canonical sync `HardwareValidator` & `ResourceValidator`.
- `src/apps/system/schema/` owns strict Pydantic v2 models:
  - `hardware.py`: `GpuBackend`, `GpuHealthState`, `CpuTelemetry`, `RamTelemetry`, `GpuDeviceTelemetry`, `GpuTelemetry`, `HardwareTelemetrySnapshot`.
  - `resource.py`: `UserTier`, `LoadLevel`, `WorkloadType`, `TokenType`, `WorkloadProfile`, `ResourceLease`, `ResourcePermit`, `PermitRequest`, `ResourceCapacity`, `ThrottlingStatus`, `LeaseReapReport`, `ThreadBudgetDecision`, `SystemResourceBudget`, `LedgerCommitmentSnapshot`.
  - `breaker.py`: `CircuitState`, `DeviceCircuitState`.
  - `status.py`: `SystemStatusSnapshot`.
- `src/routers/apps/system.py` exposes `GET /`, `GET /health`, `GET /health/ready`, and dev/direct-localhost/admin-only `GET /system/status`.

## Runtime Contracts

- **Configuration Hot-Reload (`env/.system`):** All `SYSTEM_*` settings default to 90% hard usage ceilings (`SYSTEM_MAX_CPU_USAGE_PERCENT=90.0`, `SYSTEM_MAX_RAM_USAGE_PERCENT=90.0`, `SYSTEM_GPU_MAX_VRAM_USAGE_PERCENT=90.0`, `SYSTEM_GPU_MAX_UTIL_PERCENT=90.0`). `SystemManager._sampler_loop()` polls mtime and applies validated updates atomically via `EnvHotReloader`.
- **Anti-Oversubscription Ledger Invariants:** Active compute leases commit exact `(cpu_cores_allocated, memory_bytes_allocated, gpu_device_id, vram_bytes_allocated)` at admission and decrement them idempotently on `release_permit()` or `reap_expired_leases()`.
- **WSL2 Subprocess Library Injection:** `src/helpers/process_env.py` (`inject_gpu_library_env` / `build_subprocess_env`) prepends existing dirs from `Settings.SYSTEM_GPU_LIB_DIRS` (`/usr/lib/wsl/lib`) into `LD_LIBRARY_PATH` so services can access host GPU libraries.
- **Zero-Trust `/system/status` Gate:** Accessible only when `Settings.is_development` is `True`, or the request arrives directly from loopback (`127.0.0.1` / `::1`) without reverse-proxy forwarding headers, or presents a valid admin JWT; returns HTTP `404` otherwise.
- **Dependency Hygiene & Domain Neutrality:** `src/apps/system/` has zero domain-specific assumptions. Projects register domain workload profiles via `SystemManager.register_workload(WorkloadProfile(...))` and optional runtime GPU canaries via `SystemManager.set_gpu_capability_probe(...)`.

## Verification

- AST architecture compliance linter:
  ```bash
  human-skills '{"tool_name": "linter", "tool_args": {"scan_path": "src/apps/system"}}'
  ```
- Targeted system & helper test suites:
  ```bash
  PYTHONPATH=. pytest tests/apps/system/ tests/helpers/test_process_env.py -v --durations=0
  ```
