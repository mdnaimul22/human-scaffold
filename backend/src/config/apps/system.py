from __future__ import annotations
from pydantic import Field, model_validator
from pydantic_settings import BaseSettings


class SystemSettings(BaseSettings):
    SYSTEM_CONFIG_FILE: str = Field(default="env/.system", validation_alias="SYSTEM_CONFIG_FILE")
    SYSTEM_TELEMETRY_POLL_INTERVAL_SEC: float = Field(default=2.0, ge=0.5, le=30.0, validation_alias="SYSTEM_TELEMETRY_POLL_INTERVAL_SEC")
    SYSTEM_TELEMETRY_CACHE_TTL_SEC: float = Field(default=2.0, ge=0.1, le=30.0, validation_alias="SYSTEM_TELEMETRY_CACHE_TTL_SEC")
    SYSTEM_HEARTBEAT_INTERVAL_SEC: float = Field(default=60.0, ge=5.0, le=600.0, validation_alias="SYSTEM_HEARTBEAT_INTERVAL_SEC")
    SYSTEM_REAPER_INTERVAL_SEC: float = Field(default=30.0, ge=1.0, le=600.0, validation_alias="SYSTEM_REAPER_INTERVAL_SEC")
    SYSTEM_DEFAULT_LEASE_TTL_SEC: float = Field(default=300.0, ge=10.0, le=7200.0, validation_alias="SYSTEM_DEFAULT_LEASE_TTL_SEC")
    SYSTEM_CPU_EWMA_ALPHA: float = Field(default=0.4, gt=0.0, le=1.0, validation_alias="SYSTEM_CPU_EWMA_ALPHA")
    SYSTEM_LOAD_RECOVERY_STREAK: int = Field(default=3, ge=1, le=20, validation_alias="SYSTEM_LOAD_RECOVERY_STREAK")
    SYSTEM_LOAD_HYSTERESIS_PCT: float = Field(default=5.0, ge=0.0, le=20.0, validation_alias="SYSTEM_LOAD_HYSTERESIS_PCT")
    SYSTEM_LOAD_TRANSITION_COOLDOWN_SEC: float = Field(default=120.0, ge=0.0, le=600.0, validation_alias="SYSTEM_LOAD_TRANSITION_COOLDOWN_SEC")

    SYSTEM_MAX_CPU_USAGE_PERCENT: float = Field(default=90.0, ge=10.0, le=100.0, validation_alias="SYSTEM_MAX_CPU_USAGE_PERCENT")
    SYSTEM_RESERVED_CPU_CORES: int = Field(default=1, ge=0, le=64, validation_alias="SYSTEM_RESERVED_CPU_CORES")
    SYSTEM_MAX_RAM_USAGE_PERCENT: float = Field(default=90.0, ge=10.0, le=100.0, validation_alias="SYSTEM_MAX_RAM_USAGE_PERCENT")
    SYSTEM_MIN_FREE_RAM_MB: int = Field(default=1024, ge=64, validation_alias="SYSTEM_MIN_FREE_RAM_MB")

    SYSTEM_CPU_ELEVATED_PCT: float = Field(default=75.0, ge=10.0, le=99.0, validation_alias="SYSTEM_CPU_ELEVATED_PCT")
    SYSTEM_CPU_CRITICAL_PCT: float = Field(default=88.0, ge=20.0, le=99.5, validation_alias="SYSTEM_CPU_CRITICAL_PCT")
    SYSTEM_CPU_EMERGENCY_PCT: float = Field(default=95.0, ge=30.0, le=100.0, validation_alias="SYSTEM_CPU_EMERGENCY_PCT")
    SYSTEM_RAM_ELEVATED_PCT: float = Field(default=80.0, ge=10.0, le=99.0, validation_alias="SYSTEM_RAM_ELEVATED_PCT")
    SYSTEM_RAM_CRITICAL_PCT: float = Field(default=90.0, ge=20.0, le=99.5, validation_alias="SYSTEM_RAM_CRITICAL_PCT")
    SYSTEM_RAM_EMERGENCY_PCT: float = Field(default=95.0, ge=30.0, le=100.0, validation_alias="SYSTEM_RAM_EMERGENCY_PCT")
    SYSTEM_RAM_ELEVATED_FREE_MB: int = Field(default=1536, ge=128, validation_alias="SYSTEM_RAM_ELEVATED_FREE_MB")
    SYSTEM_RAM_CRITICAL_FREE_MB: int = Field(default=768, ge=64, validation_alias="SYSTEM_RAM_CRITICAL_FREE_MB")
    SYSTEM_RAM_EMERGENCY_FREE_MB: int = Field(default=384, ge=32, validation_alias="SYSTEM_RAM_EMERGENCY_FREE_MB")

    SYSTEM_GPU_ENABLED: bool = Field(default=True, validation_alias="SYSTEM_GPU_ENABLED")
    SYSTEM_GPU_LIB_DIRS: str = Field(default="/usr/lib/wsl/lib", validation_alias="SYSTEM_GPU_LIB_DIRS")
    SYSTEM_GPU_RENDER_DEVICE: str = Field(default="/dev/dri/renderD128", validation_alias="SYSTEM_GPU_RENDER_DEVICE")
    SYSTEM_GPU_PROBE_TIMEOUT_SEC: float = Field(default=2.0, ge=0.5, le=30.0, validation_alias="SYSTEM_GPU_PROBE_TIMEOUT_SEC")
    SYSTEM_GPU_CANARY_TIMEOUT_SEC: float = Field(default=3.0, ge=0.5, le=30.0, validation_alias="SYSTEM_GPU_CANARY_TIMEOUT_SEC")
    SYSTEM_GPU_MAX_VRAM_USAGE_PERCENT: float = Field(default=90.0, ge=10.0, le=100.0, validation_alias="SYSTEM_GPU_MAX_VRAM_USAGE_PERCENT")
    SYSTEM_GPU_MIN_FREE_VRAM_MB: int = Field(default=512, ge=64, validation_alias="SYSTEM_GPU_MIN_FREE_VRAM_MB")
    SYSTEM_GPU_MAX_TEMP_C: int = Field(default=83, ge=40, le=110, validation_alias="SYSTEM_GPU_MAX_TEMP_C")
    SYSTEM_GPU_TEMP_HYSTERESIS_C: int = Field(default=8, ge=0, le=25, validation_alias="SYSTEM_GPU_TEMP_HYSTERESIS_C")
    SYSTEM_GPU_RECOVERY_STREAK: int = Field(default=3, ge=1, le=20, validation_alias="SYSTEM_GPU_RECOVERY_STREAK")
    SYSTEM_GPU_TRANSITION_COOLDOWN_SEC: float = Field(default=120.0, ge=0.0, le=600.0, validation_alias="SYSTEM_GPU_TRANSITION_COOLDOWN_SEC")

    SYSTEM_GPU_MAX_UTIL_PERCENT: float = Field(default=90.0, ge=10.0, le=100.0, validation_alias="SYSTEM_GPU_MAX_UTIL_PERCENT")
    SYSTEM_GPU_MAX_SESSIONS: int = Field(default=3, ge=1, le=32, validation_alias="SYSTEM_GPU_MAX_SESSIONS")
    SYSTEM_GPU_CPU_THREADS: int = Field(default=2, ge=1, le=32, validation_alias="SYSTEM_GPU_CPU_THREADS")
    SYSTEM_GPU_SESSION_VRAM_MB: int = Field(default=512, ge=64, validation_alias="SYSTEM_GPU_SESSION_VRAM_MB")
    SYSTEM_GPU_ML_VRAM_MB: int = Field(default=1536, ge=128, validation_alias="SYSTEM_GPU_ML_VRAM_MB")

    SYSTEM_MAX_GPU_SLOTS: int = Field(default=4, ge=1, validation_alias="SYSTEM_MAX_GPU_SLOTS")
    SYSTEM_MAX_ML_SLOTS: int = Field(default=2, ge=1, validation_alias="SYSTEM_MAX_ML_SLOTS")
    SYSTEM_COMPUTE_MAX_THREADS: int = Field(default=8, ge=1, validation_alias="SYSTEM_COMPUTE_MAX_THREADS")
    SYSTEM_GPU_MAX_THREADS: int = Field(default=6, ge=1, validation_alias="SYSTEM_GPU_MAX_THREADS")

    SYSTEM_TIER_GUEST_CPU_RATIO: float = Field(default=0.50, gt=0.0, le=1.0, validation_alias="SYSTEM_TIER_GUEST_CPU_RATIO")
    SYSTEM_TIER_REGISTERED_CPU_RATIO: float = Field(default=0.75, gt=0.0, le=1.0, validation_alias="SYSTEM_TIER_REGISTERED_CPU_RATIO")
    SYSTEM_TIER_PREMIUM_CPU_RATIO: float = Field(default=1.00, gt=0.0, le=1.0, validation_alias="SYSTEM_TIER_PREMIUM_CPU_RATIO")
    SYSTEM_TIER_GUEST_RAM_MB: int = Field(default=256, ge=64, validation_alias="SYSTEM_TIER_GUEST_RAM_MB")
    SYSTEM_TIER_REGISTERED_RAM_MB: int = Field(default=512, ge=64, validation_alias="SYSTEM_TIER_REGISTERED_RAM_MB")
    SYSTEM_TIER_PREMIUM_RAM_MB: int = Field(default=2048, ge=128, validation_alias="SYSTEM_TIER_PREMIUM_RAM_MB")
    SYSTEM_GPU_ALLOWED_TIERS: str = Field(default="registered,premium", validation_alias="SYSTEM_GPU_ALLOWED_TIERS")

    SYSTEM_BREAKER_FAILURE_THRESHOLD: int = Field(default=3, ge=1, validation_alias="SYSTEM_BREAKER_FAILURE_THRESHOLD")
    SYSTEM_BREAKER_COOLDOWN_SEC: float = Field(default=600.0, ge=1.0, validation_alias="SYSTEM_BREAKER_COOLDOWN_SEC")
    SYSTEM_BREAKER_HALF_OPEN_TIMEOUT_SEC: float = Field(default=15.0, ge=1.0, validation_alias="SYSTEM_BREAKER_HALF_OPEN_TIMEOUT_SEC")
    READINESS_EGRESS_HOST: str = Field(default="", validation_alias="READINESS_EGRESS_HOST")

    @model_validator(mode="after")
    def validate_thresholds(self) -> SystemSettings:
        if not (self.SYSTEM_CPU_ELEVATED_PCT < self.SYSTEM_CPU_CRITICAL_PCT < self.SYSTEM_CPU_EMERGENCY_PCT):
            raise ValueError("CPU pressure thresholds must strictly ascend (ELEVATED < CRITICAL < EMERGENCY)")
        if not (self.SYSTEM_RAM_ELEVATED_PCT < self.SYSTEM_RAM_CRITICAL_PCT < self.SYSTEM_RAM_EMERGENCY_PCT):
            raise ValueError("RAM pressure thresholds must strictly ascend (ELEVATED < CRITICAL < EMERGENCY)")
        if not (self.SYSTEM_RAM_ELEVATED_FREE_MB > self.SYSTEM_RAM_CRITICAL_FREE_MB > self.SYSTEM_RAM_EMERGENCY_FREE_MB):
            raise ValueError("RAM free floors must strictly descend (ELEVATED > CRITICAL > EMERGENCY)")
        return self
