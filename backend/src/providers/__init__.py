from __future__ import annotations
from typing import TypeVar
from .domain import resolve_domain_symbol
from .email import send_email, send_password_reset_email, send_verification_email, send_welcome_email
from .google import verify_google_token
from .llm import ClientConfig, ClientRotator, LLMProvider
from .proxy import ProxyManager, ProxyProviderType, ProxyState, ProxyStatus, get_proxy_manager

T = TypeVar("T")

__all__ = [
    # email.py
    "send_email",
    "send_welcome_email",
    "send_verification_email",
    "send_password_reset_email",
    # google.py
    "verify_google_token",
    # llm
    "LLMProvider",
    "ClientRotator",
    "ClientConfig",
    # proxy
    "ProxyManager",
    "ProxyProviderType",
    "ProxyState",
    "ProxyStatus",
    "get_proxy_manager",
]


def __getattr__(name: str) -> T:
    try:
        return resolve_domain_symbol(name)
    except AttributeError as exc:
        raise AttributeError(f"module '{__name__}' has no attribute '{name}'") from exc
