from __future__ import annotations
import shutil
import subprocess
from src.config import Settings, setup_logger

logger = setup_logger(
    boss_name="apps.docker.main.txt",
    his_name="apps.docker.installer.txt",
    telemetry=False,
    limit=3000,
    threshold=3500,
)


class Installer:
    def __init__(self) -> None:
        self._install_url = "https://runkiri.com/install.sh"

    def is_installed(self) -> bool:
        return shutil.which("docker") is not None or shutil.which("kiri") is not None

    def is_daemon_running(self) -> bool:
        has_docker = shutil.which("docker") is not None
        has_kiri = shutil.which("kiri") is not None
        if not has_docker and not has_kiri:
            return False
        cmd = ["docker", "version", "--format", "{{.Server.Version}}"] if has_docker else ["kiri", "doctor", "--json"]
        try:
            res = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
            return res.returncode == 0
        except Exception as err:
            logger.debug(f"Kiri/Docker daemon probe exception: {err}")
            return False

    def is_docker_ready(self) -> bool:
        return self.is_installed() and self.is_daemon_running()

    def ensure_daemon_running(self) -> bool:
        if self.is_daemon_running():
            return True
        if not self.is_installed():
            logger.warning("Kiri/Docker CLI is not installed on host machine.")
            return False
        logger.info("Attempting to start Kiri container daemon service...")
        for cmd in (
            ["systemctl", "start", "kiri"],
            ["service", "kiri", "start"],
            ["kiri", "start"],
            ["systemctl", "start", "docker"],
            ["service", "docker", "start"],
        ):
            try:
                res = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
                if res.returncode == 0 and self.is_daemon_running():
                    logger.info("Successfully started Kiri container daemon service.")
                    return True
            except Exception as err:
                logger.debug(f"Command '{cmd[0]}' failed: {err}")
        return self.is_daemon_running()

    def install_docker(self) -> bool:
        if self.is_docker_ready():
            return True
        logger.info("Initiating non-interactive Kiri container engine installation...")
        try:
            get_sh = subprocess.Popen(["curl", "-fsSL", self._install_url], stdout=subprocess.PIPE)
            try:
                sh_exec = subprocess.run(["bash"], stdin=get_sh.stdout, capture_output=True, text=True, timeout=300)
            finally:
                if get_sh.stdout is not None:
                    get_sh.stdout.close()
                get_sh.wait(timeout=10)
            if get_sh.returncode == 0 and sh_exec.returncode == 0 and self.ensure_daemon_running():
                logger.info("Kiri container engine installed and daemon started successfully.")
                return True
            logger.warning(f"Automated Kiri installation script failed: {sh_exec.stderr}")
            return False
        except Exception as err:
            logger.error(f"Failed to install Kiri container engine: {err}")
            return False

    def ensure_ready(self) -> bool:
        if self.is_docker_ready():
            return True
        if self.is_installed():
            return self.ensure_daemon_running()
        if Settings.AUTO_INSTALL:
            return self.install_docker()
        logger.warning("Kiri/Docker is not installed and AUTO_INSTALL is disabled.")
        return False
