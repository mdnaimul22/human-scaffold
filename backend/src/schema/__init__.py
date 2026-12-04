from __future__ import annotations
from typing import TypeVar
from .agent import (
    AgentOutput,
    AgentProfile,
    AgentRequest,
    AgentResponse,
    BaseAgentOutput,
    ToolCallRecord,
)
from .auth import (
    AuthTokenResponse,
    ChangePasswordRequest,
    ForgotPasswordRequest,
    GoogleAuthUrlResponse,
    GoogleCallbackRequest,
    GoogleLoginRequest,
    GoogleUserInfo,
    LoginRequest,
    RefreshRequest,
    RegisterRequest,
    RegisterResponse,
    ResetPasswordRequest,
    TokenResponse,
    UpdateProfileRequest,
    UserProfileResponse,
)
from .common import PaginatedResponse, StatusResponse
from .domain import resolve_domain_symbol
from .jobs import (
    HealthResponse,
    JobCancelRequest,
    JobCancelResult,
    JobCancelSignal,
    JobProgress,
    JobResponse,
    JobStatus,
    WorkerHeartbeat,
)
from .system import (
    LivenessResponse,
    LivenessStatus,
    ReadinessChecks,
    ReadinessResponse,
    ReadinessStatus,
    RootMetadataResponse,
    ServiceStatus,
    StorageHealthReport,
    SubsystemHealthReport,
    SubsystemStatus,
)

T = TypeVar("T")

__all__ = [
    # auth.py
    "RegisterRequest", "LoginRequest", "GoogleLoginRequest",
    "GoogleAuthUrlResponse", "GoogleCallbackRequest", "TokenResponse",
    "RefreshRequest", "ForgotPasswordRequest", "ResetPasswordRequest",
    "ChangePasswordRequest", "UpdateProfileRequest", "AuthTokenResponse",
    "RegisterResponse", "UserProfileResponse", "GoogleUserInfo",
    # common.py
    "StatusResponse", "PaginatedResponse",
    # agent.py
    "AgentProfile", "ToolCallRecord", "BaseAgentOutput",
    "AgentOutput", "AgentRequest", "AgentResponse",
    # jobs.py
    "JobStatus", "JobResponse", "JobProgress", "JobCancelRequest", "JobCancelSignal", "JobCancelResult", "HealthResponse", "WorkerHeartbeat",
    # system.py
    "ServiceStatus", "LivenessStatus", "SubsystemStatus", "ReadinessStatus",
    "RootMetadataResponse", "LivenessResponse", "SubsystemHealthReport",
    "StorageHealthReport", "ReadinessChecks", "ReadinessResponse",
]


def __getattr__(name: str) -> T:
    try:
        return resolve_domain_symbol(name)
    except AttributeError as exc:
        raise AttributeError(f"module '{__name__}' has no attribute '{name}'") from exc
