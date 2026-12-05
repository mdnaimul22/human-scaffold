from __future__ import annotations
import importlib
from typing import TypeVar

T = TypeVar("T")

_MANAGERS: dict[str, str] = {
    # auth
    "AuthManager": ".auth",
    "get_auth_manager": ".auth",
    # certbot
    "CertbotManager": ".certbot",
    "get_certbot_manager": ".certbot",
    # docker
    "DockerManager": ".docker",
    "get_docker_manager": ".docker",
    # git
    "GitManager": ".git",
    "get_git_manager": ".git",
    # jobs
    "JobManager": ".jobs",
    "get_job_manager": ".jobs",
    # nginx
    "NginxManager": ".nginx",
    "get_nginx_manager": ".nginx",
    # redis
    "RedisManager": ".redis",
    "get_redis_manager": ".redis",
    # sse
    "SseManager": ".sse",
    "get_sse_manager": ".sse",
    # system
    "SystemManager": ".system",
    "get_system_manager": ".system",
    # tunnel
    "TunnelManager": ".tunnel",
    "get_tunnel_manager": ".tunnel",
    # waf
    "WAFManager": ".waf",
    "get_waf_manager": ".waf",
}

__all__ = list(_MANAGERS.keys())


def __getattr__(name: str) -> T:
    mod_path = _MANAGERS.get(name)
    if mod_path is None:
        raise AttributeError(f"module '{__name__}' has no attribute '{name}'")
    module = importlib.import_module(mod_path, __name__)
    try:
        val: T = module.__dict__[name]
    except KeyError:
        val = module.__getattr__(name)
    globals()[name] = val
    return val
