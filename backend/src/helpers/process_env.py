from __future__ import annotations
import os
from typing import Optional
from src.config import Settings, is_dir

_SENSITIVE_KEYS = (
    "JWT_SECRET",
    "DATABASE_URL",
    "GOOGLE_CLIENT_SECRET",
    "GOOGLE_CLIENT_ID",
    "SMTP_PASSWORD",
    "TUNNEL_CLOUDFLARE_TOKEN",
    "TUNNEL_TAILSCALE_AUTHKEY",
    "WEBSHARE_TOKEN",
)

_PROXY_ENV_KEYS = (
    "http_proxy", "HTTP_PROXY",
    "https_proxy", "HTTPS_PROXY",
    "all_proxy", "ALL_PROXY",
    "no_proxy", "NO_PROXY",
)


def inject_gpu_library_env(env: dict[str, str]) -> dict[str, str]:
    raw_dirs = [d.strip() for d in Settings.SYSTEM_GPU_LIB_DIRS.split(",") if d.strip()]
    valid_dirs = [d for d in raw_dirs if is_dir(d)]
    if not valid_dirs:
        return env
    existing_raw = env.get("LD_LIBRARY_PATH", "")
    existing_parts = [p for p in existing_raw.split(":") if p]
    to_prepend = [d for d in valid_dirs if d not in existing_parts]
    if not to_prepend:
        return env
    env["LD_LIBRARY_PATH"] = ":".join([*to_prepend, *existing_parts])
    return env


def build_subprocess_env(
    proxy_url: Optional[str] = None,
    include_gpu_libs: bool = False,
    extra_env: Optional[dict[str, str]] = None,
) -> dict[str, str]:
    env = dict(os.environ)
    for key in _SENSITIVE_KEYS:
        env.pop(key, None)
    for key in _PROXY_ENV_KEYS:
        env.pop(key, None)

    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONUNBUFFERED"] = "1"

    if proxy_url:
        env["http_proxy"] = proxy_url
        env["HTTP_PROXY"] = proxy_url
        env["https_proxy"] = proxy_url
        env["HTTPS_PROXY"] = proxy_url
        env["all_proxy"] = proxy_url
        env["ALL_PROXY"] = proxy_url

    if extra_env:
        env.update(extra_env)

    if include_gpu_libs:
        return inject_gpu_library_env(env)
    return env
