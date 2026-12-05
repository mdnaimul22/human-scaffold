from __future__ import annotations
import asyncio
import threading
from typing import Callable, Optional
from src.config import Settings, exists, read_json, setup_logger
from src.helpers import NotFoundError
from .helpers import (
    CONTAINER_SPECS,
    Container,
    ContainerEngine,
    ImagePuller,
    Installer,
    State,
)

logger = setup_logger(
    boss_name="apps.docker.main.txt",
    his_name="apps.docker.manager.txt",
    telemetry=False,
    limit=3000,
    threshold=3500,
)


class DockerManager:
    _instance: Optional[DockerManager] = None
    _initialized: bool = False

    def __new__(cls) -> DockerManager:
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._initialized = False
        return cls._instance

    def __init__(self) -> None:
        if self._initialized:
            return
        self._installer = Installer()
        self._images = ImagePuller()
        self._engine = ContainerEngine()
        self._specs: dict[str, Container] = {}
        self._started_by_us: set[str] = set()
        self._lock = threading.Lock()
        self.reload_specs()
        self._initialized = True
        logger.info(f"DockerManager initialized with {len(self._specs)} declared container spec(s)")

    @classmethod
    def reset_instance(cls) -> None:
        cls._instance = None
        cls._initialized = False

    def reload_specs(self) -> None:
        config_path = Settings.CONFIG_FILE
        with self._lock:
            if not exists(config_path):
                raise NotFoundError("DockerConfig", config_path)
            specs = CONTAINER_SPECS.validate_python(read_json(config_path))
            default_hosts = [h.strip() for h in Settings.EXTRA_HOSTS.split(",") if h.strip()]
            loaded: dict[str, Container] = {}
            for spec in specs:
                if not spec.enabled:
                    continue
                if not spec.extra_hosts and default_hosts and spec.network_mode not in ("host", "none"):
                    spec = spec.model_copy(update={"extra_hosts": default_hosts})
                loaded[spec.name] = spec
            self._specs = loaded
            logger.debug(f"Loaded {len(self._specs)} container specifications.")

    def get_spec(self, name: str) -> Optional[Container]:
        with self._lock:
            return self._specs.get(name)

    def is_docker_ready(self) -> bool:
        return self._installer.is_docker_ready()

    @staticmethod
    def is_docker_available() -> bool:
        return Installer().is_docker_ready()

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

    def _start_sync(self) -> dict[str, bool]:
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

    async def start(self) -> dict[str, bool]:
        return await asyncio.to_thread(self._start_sync)

    def stop_container(self, name: str) -> bool:
        spec = self.get_spec(name)
        if spec is None:
            raise NotFoundError("Container", name)
        eff_timeout = spec.stop_grace_period if spec.stop_grace_period is not None else Settings.STOP_TIMEOUT_SEC
        stopped = self._engine.stop(name, timeout=eff_timeout)
        if stopped:
            with self._lock:
                self._started_by_us.discard(name)
        return stopped

    def _stop_sync(self) -> None:
        if not Settings.STOP_ON_SHUTDOWN:
            return
        with self._lock:
            to_stop = list(self._started_by_us)
        for name in to_stop:
            self.stop_container(name)
        logger.info("All Docker managed containers stopped.")

    async def stop(self) -> None:
        await asyncio.to_thread(self._stop_sync)

    def get_status(self, name: str) -> State:
        spec = self.get_spec(name)
        if spec is None:
            return self._engine.get_state(name)
        return self._engine.get_state(
            name,
            port=self._engine.host_port(spec),
            host=self._engine.probe_host(spec.bind_ip),
        )


def get_docker_manager() -> DockerManager:
    return DockerManager()
