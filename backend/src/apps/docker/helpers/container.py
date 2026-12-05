from __future__ import annotations
import shlex
import shutil
import socket
import subprocess
import time
from typing import Callable, Optional
from src.config import Settings, setup_logger
from .image import ImagePuller
from src.apps.docker.schema.model import Container, State, Status

logger = setup_logger(
    boss_name="apps.docker.main.txt",
    his_name="apps.docker.container.txt",
    telemetry=False,
    limit=3000,
    threshold=3500,
)


class ContainerEngine:
    def __init__(self) -> None:
        self._poll_interval_sec = 0.3

    def _sleep_interval(self, seconds: float) -> None:
        time.sleep(seconds)

    def is_port_open(self, port: int, host: str) -> bool:
        try:
            with socket.create_connection((host, port), timeout=Settings.PROBE_TIMEOUT_SEC):
                return True
        except OSError:
            return False

    def probe_host(self, bind_ip: str) -> str:
        return "127.0.0.1" if bind_ip in ("0.0.0.0", "::") else bind_ip

    def host_port(self, spec: Container) -> Optional[int]:
        if spec.port is None or spec.network_mode == "none":
            return None
        if spec.network_mode == "host":
            return spec.port
        return spec.host_port if spec.host_port is not None else spec.port

    def _wait_for_port(self, port: int, host: str, max_retries: int) -> bool:
        for _ in range(max_retries):
            if self.is_port_open(port, host):
                # Allow Kiri's host port-forwarder / in-container daemon to finish binding after initial TCP accept.
                self._sleep_interval(0.5)
                return True
            self._sleep_interval(self._poll_interval_sec)
        return False

    def get_state(self, name: str, port: Optional[int] = None, host: str = "127.0.0.1") -> State:
        if not shutil.which("docker"):
            return State(
                name=name,
                status=Status.UNKNOWN,
                port_open=False,
                is_running=False,
                details="Docker CLI not found",
            )
        try:
            res = subprocess.run(
                ["docker", "inspect", "--format", "{{.State.Running}}", name],
                capture_output=True,
                text=True,
                timeout=10,
            )
            if res.returncode != 0:
                return State(
                    name=name,
                    status=Status.MISSING,
                    port_open=False,
                    is_running=False,
                    details=res.stderr.strip() or "Container inspect failed",
                )
            is_running = res.stdout.strip().lower() == "true"
            status = Status.RUNNING if is_running else Status.STOPPED
            port_open = self.is_port_open(port, host) if port is not None else is_running
            return State(
                name=name,
                status=status,
                port_open=port_open,
                is_running=is_running,
                details="Running" if is_running else "Stopped",
            )
        except Exception as err:
            logger.debug(f"Exception checking state for container '{name}': {err}")
            return State(
                name=name,
                status=Status.UNKNOWN,
                port_open=False,
                is_running=False,
                details=str(err) or "Container inspect error",
            )

    def start_existing(self, name: str, port: Optional[int] = None, host: str = "127.0.0.1", max_retries: int = 20) -> bool:
        logger.info(f"Attempting to start stopped container '{name}'...")
        res = subprocess.run(["docker", "start", name], capture_output=True, text=True, timeout=15)
        if res.returncode != 0:
            logger.warning(f"Failed to start existing container '{name}': {res.stderr}")
            return False
        if port is None:
            return True
        if self._wait_for_port(port, host, max_retries):
            logger.info(f"Container '{name}' started and port {port} is responsive.")
            return True
        logger.warning(f"Container '{name}' started but port {port} did not respond within timeout.")
        return False

    def ensure_network(self, network_name: str) -> bool:
        clean = network_name.strip()
        if not clean or clean in ("bridge", "host", "none"):
            return True
        try:
            insp = subprocess.run(["docker", "network", "inspect", clean], capture_output=True, text=True, timeout=10)
            if insp.returncode == 0:
                return True
            logger.info(f"Creating Docker/Kiri network '{clean}'...")
            created = subprocess.run(["docker", "network", "create", clean], capture_output=True, text=True, timeout=15)
            if created.returncode == 0:
                return True
            logger.warning(f"Failed to create network '{clean}': {created.stderr}")
            return False
        except Exception as err:
            logger.warning(f"Exception ensuring network '{clean}': {err}")
            return False

    def launch_fresh(self, spec: Container, max_retries: int = 30) -> bool:
        subprocess.run(["docker", "rm", "-f", spec.name], capture_output=True, text=True, timeout=15)
        if not self.ensure_network(spec.network_mode):
            return False
        cmd: list[str] = ["docker", "run", "-d", "--name", spec.name, "--restart", spec.restart_policy]
        h_port = self.host_port(spec)
        if spec.network_mode in ("host", "none"):
            cmd.extend(["--net", spec.network_mode])
        else:
            if spec.network_mode != "bridge":
                cmd.extend(["--net", spec.network_mode])
            if spec.port is not None:
                cmd.extend(["-p", f"{spec.bind_ip}:{h_port}:{spec.port}"])

        for host_entry in spec.extra_hosts:
            clean_entry = host_entry.strip()
            if clean_entry:
                cmd.extend(["--add-host", clean_entry])

        for k, v in spec.environment.items():
            cmd.extend(["-e", f"{k}={v}"])

        for src, dst in spec.volumes.items():
            cmd.extend(["-v", f"{src}:{dst}"])

        cmd.append(spec.image)
        if spec.command:
            cmd.extend(shlex.split(spec.command))

        logger.info(f"Launching fresh container '{spec.name}' from image '{spec.image}'...")
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        if res.returncode != 0:
            logger.warning(f"Failed to deploy container '{spec.name}': {res.stderr}")
            return False

        if h_port is None:
            return self.get_state(spec.name).is_running

        if self._wait_for_port(h_port, self.probe_host(spec.bind_ip), max_retries):
            logger.info(f"Container '{spec.name}' is verified healthy on port {h_port}.")
            return True

        logger.warning(f"Container '{spec.name}' launched but port {h_port} failed to respond.")
        return False

    def ensure_running(
        self,
        spec: Container,
        image_mgr: ImagePuller,
        on_bg_ready: Optional[Callable[[], None]] = None,
    ) -> bool:
        h_port = self.host_port(spec)
        target_host = self.probe_host(spec.bind_ip)
        if h_port is not None and self.is_port_open(h_port, target_host):
            return True

        state = self.get_state(spec.name, port=h_port, host=target_host)
        if state.is_running and (h_port is None or state.port_open):
            return True

        if state.status == Status.STOPPED:
            if self.start_existing(spec.name, port=h_port, host=target_host):
                return True
            logger.warning(f"Existing container '{spec.name}' failed to resume. Recreating...")

        if not image_mgr.is_available(spec.image):
            if spec.background_pull:
                image_mgr.pull_background(spec.image, on_complete=on_bg_ready)
                return False
            if not image_mgr.pull(spec.image):
                return False

        return self.launch_fresh(spec)

    def stop(self, name: str, timeout: int) -> bool:
        if not shutil.which("docker"):
            return False
        logger.info(f"Stopping container '{name}'...")
        try:
            res = subprocess.run(
                ["docker", "stop", "-t", str(timeout), name],
                capture_output=True,
                text=True,
                timeout=timeout + 5,
            )
            return res.returncode == 0
        except Exception as err:
            logger.warning(f"Exception stopping container '{name}': {err}")
            return False

    def remove(self, name: str) -> bool:
        if not shutil.which("docker"):
            return False
        try:
            res = subprocess.run(["docker", "rm", "-f", name], capture_output=True, text=True, timeout=10)
            return res.returncode == 0
        except Exception as err:
            logger.warning(f"Exception removing container '{name}': {err}")
            return False
