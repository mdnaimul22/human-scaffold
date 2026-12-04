from __future__ import annotations
import os
import re
import threading
from typing import Any, Callable, Optional
from src.config import Settings, exists, parse_env_dict, read_json, setup_logger, write_json
from .helpers import (
    ContainerSpec,
    ContainerState,
    CONTAINER_SPEC_ADAPTER,
    CONTAINER_SPECS_ADAPTER,
    ContainerEngine,
    ImagePuller,
    Installer,
)

logger = setup_logger(Settings.LOG_DIR / "docker.log", name="apps.docker.manager")

_CONFIG_PATH = "data/apps/docker/containers.json"
_DB_ENV_PATH = "env/.db"
_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-(.*?))?\}")


def _interpolate_str(raw: str, env_map: dict[str, str]) -> str:
    def _replace(match: re.Match[str]) -> str:
        key, default = match.group(1), match.group(2)
        if key in env_map and env_map[key] != "":
            return env_map[key]
        if default is not None:
            return default
        if key in env_map:
            return env_map[key]
        raise ValueError(f"Unset required environment variable '{key}' in containers.json")

    return _ENV_PATTERN.sub(_replace, raw)


def _interpolate_value(val: Any, env_map: dict[str, str]) -> Any:
    if isinstance(val, str):
        return _interpolate_str(val, env_map)
    if isinstance(val, list):
        return [_interpolate_value(item, env_map) for item in val]
    if isinstance(val, dict):
        return {k: _interpolate_value(v, env_map) for k, v in val.items()}
    return val


def _is_entry_enabled(raw_entry: dict[str, Any], env_map: dict[str, str]) -> bool:
    raw_enabled = raw_entry.get("enabled", True)
    if isinstance(raw_enabled, bool):
        return raw_enabled
    if isinstance(raw_enabled, str):
        resolved = _interpolate_str(raw_enabled, env_map).strip().lower()
        return resolved in ("1", "true", "yes", "on")
    return bool(raw_enabled)


class DockerManager:
    _instance: Optional[DockerManager] = None
    _initialized: bool = False

    def __new__(cls, *args: Any, **kwargs: Any) -> DockerManager:
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._initialized = False
        return cls._instance

    def __init__(self, config_path: str = _CONFIG_PATH, env_path: str = _DB_ENV_PATH) -> None:
        if self._initialized:
            return
        self._config_path = config_path
        self._env_path = env_path
        self._installer = Installer()
        self._images = ImagePuller()
        self._engine = ContainerEngine()
        self._specs: dict[str, ContainerSpec] = {}
        self._started_by_us: set[str] = set()
        self._lock = threading.Lock()
        self.reload_specs()
        self._initialized = True
        logger.info(f"DockerManager initialized with {len(self._specs)} declared container spec(s)")

    @classmethod
    def reset_instance(cls) -> None:
        cls._instance = None
        cls._initialized = False

    def _load_env_map(self) -> dict[str, str]:
        merged = dict(os.environ)
        if self._env_path and exists(self._env_path):
            merged.update(parse_env_dict(self._env_path))
        return merged

    def reload_specs(self) -> None:
        with self._lock:
            if not exists(self._config_path):
                try:
                    write_json(self._config_path, [])
                    logger.info(f"Initialized empty containers config file '{self._config_path}'.")
                except Exception as err:
                    logger.warning(f"Failed to initialize containers config '{self._config_path}': {err}")
                self._specs = {}
                return
            try:
                raw_data = read_json(self._config_path)
                if not isinstance(raw_data, list):
                    CONTAINER_SPECS_ADAPTER.validate_python(raw_data)
                    return
                env_map = self._load_env_map()
                loaded: dict[str, ContainerSpec] = {}
                for raw_entry in raw_data:
                    if not isinstance(raw_entry, dict):
                        continue
                    try:
                        if not _is_entry_enabled(raw_entry, env_map):
                            continue
                        resolved = _interpolate_value(raw_entry, env_map)
                        spec = CONTAINER_SPEC_ADAPTER.validate_python(resolved)
                        if spec.enabled:
                            loaded[spec.name] = spec
                    except Exception as entry_err:
                        logger.error(f"Skipping invalid container spec '{raw_entry.get('name', '?')}': {entry_err}")
                self._specs = loaded
                logger.debug(f"Loaded {len(self._specs)} container specifications.")
            except Exception as err:
                logger.error(f"Failed to parse containers config '{self._config_path}': {err}")

    def get_spec(self, name: str) -> Optional[ContainerSpec]:
        with self._lock:
            return self._specs.get(name)

    def is_docker_ready(self) -> bool:
        return self._installer.is_docker_ready()

    @staticmethod
    def is_docker_available() -> bool:
        return Installer.is_docker_ready()

    def is_image_available(self, image: str) -> bool:
        return self._images.is_available(image)

    def trigger_background_pull(self, image: str, on_complete: Optional[Callable[[], None]] = None) -> None:
        self._images.pull_background(image, on_complete=on_complete)

    def ensure_running(self, name: str) -> bool:
        spec = self.get_spec(name)
        if spec is None:
            logger.warning(f"No container specification found for '{name}'.")
            return False

        if not self._installer.ensure_ready():
            logger.warning("Docker host engine is not available.")
            return False

        def on_image_ready() -> None:
            self.ensure_running(name)

        success = self._engine.ensure_running(spec, self._images, on_bg_ready=on_image_ready)
        if success:
            with self._lock:
                self._started_by_us.add(name)
        return success

    def ensure_all(self) -> dict[str, bool]:
        with self._lock:
            active_names = list(self._specs.keys())
        results: dict[str, bool] = {}
        for name in active_names:
            success = self.ensure_running(name)
            results[name] = success
            if success:
                logger.info(f"Container '{name}' verified active and responsive.")
            else:
                logger.warning(f"Container '{name}' failed to reach active state.")
        return results

    def stop_container(self, name: str, timeout: Optional[int] = None) -> bool:
        spec = self.get_spec(name)
        eff_timeout = timeout if timeout is not None else (spec.stop_grace_period if spec else 5)
        stopped = self._engine.stop(name, timeout=eff_timeout)
        if stopped:
            with self._lock:
                self._started_by_us.discard(name)
        return stopped

    def stop_all(self) -> None:
        with self._lock:
            to_stop = list(self._started_by_us)
        for name in to_stop:
            self.stop_container(name)
        logger.info("All Docker managed containers stopped.")

    def get_status(self, name: str) -> ContainerState:
        spec = self.get_spec(name)
        port = (spec.port if spec.network_mode == "host" else (spec.host_port or spec.port)) if spec else None
        raw_host = spec.bind_ip if spec else "127.0.0.1"
        host = "127.0.0.1" if raw_host.strip() in ("", "0.0.0.0", "::") else raw_host
        return self._engine.get_state(name, port=port, host=host)

def get_docker_manager() -> DockerManager:
    return DockerManager()
