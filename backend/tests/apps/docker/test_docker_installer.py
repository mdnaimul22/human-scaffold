from __future__ import annotations
import subprocess
from unittest.mock import MagicMock, patch
from src.apps.docker.helpers.installer import Installer

def test_is_installed() -> None:
    installer = Installer()
    with patch("shutil.which", return_value="/usr/bin/docker"):
        assert installer.is_installed() is True
    with patch("shutil.which", return_value=None):
        assert installer.is_installed() is False

def test_is_daemon_running_when_cli_missing() -> None:
    installer = Installer()
    with patch("shutil.which", return_value=None):
        assert installer.is_daemon_running() is False

def test_is_daemon_running_when_active() -> None:
    installer = Installer()
    mock_res = MagicMock(returncode=0)
    with patch("shutil.which", return_value="/usr/bin/docker"), patch("subprocess.run", return_value=mock_res):
        assert installer.is_daemon_running() is True

def test_is_daemon_running_when_inactive() -> None:
    installer = Installer()
    mock_res = MagicMock(returncode=1)
    with patch("shutil.which", return_value="/usr/bin/docker"), patch("subprocess.run", return_value=mock_res):
        assert installer.is_daemon_running() is False

def test_is_daemon_running_on_exception() -> None:
    installer = Installer()
    with patch("shutil.which", return_value="/usr/bin/docker"), patch(
        "subprocess.run", side_effect=subprocess.TimeoutExpired("docker", 10)
    ):
        assert installer.is_daemon_running() is False

def test_ensure_daemon_running_already_up() -> None:
    installer = Installer()
    with patch.object(installer, "is_daemon_running", return_value=True):
        assert installer.ensure_daemon_running() is True

def test_ensure_daemon_running_not_installed() -> None:
    installer = Installer()
    with patch.object(installer, "is_daemon_running", return_value=False), patch.object(
        installer, "is_installed", return_value=False
    ):
        assert installer.ensure_daemon_running() is False

def test_ensure_daemon_running_service_restart_success() -> None:
    installer = Installer()
    mock_res = MagicMock(returncode=0)
    with patch.object(installer, "is_daemon_running", side_effect=[False, True]), patch.object(
        installer, "is_installed", return_value=True
    ), patch("subprocess.run", return_value=mock_res):
        assert installer.ensure_daemon_running() is True

def test_ensure_daemon_running_service_restart_failure() -> None:
    installer = Installer()
    mock_res = MagicMock(returncode=1)
    with patch.object(installer, "is_daemon_running", return_value=False), patch.object(
        installer, "is_installed", return_value=True
    ), patch("subprocess.run", return_value=mock_res):
        assert installer.ensure_daemon_running() is False

def test_ensure_ready_paths() -> None:
    installer = Installer()
    with patch.object(installer, "is_docker_ready", return_value=True):
        assert installer.ensure_ready() is True

    with patch.object(installer, "is_docker_ready", return_value=False), patch.object(
        installer, "is_installed", return_value=True
    ), patch.object(installer, "ensure_daemon_running", return_value=True):
        assert installer.ensure_ready() is True

    with patch.object(installer, "is_docker_ready", return_value=False), patch.object(
        installer, "is_installed", return_value=False
    ), patch("src.apps.docker.helpers.installer.Settings") as mock_settings:
        mock_settings.AUTO_INSTALL = False
        assert installer.ensure_ready() is False

def test_install_docker_already_ready() -> None:
    installer = Installer()
    with patch.object(installer, "is_docker_ready", return_value=True):
        assert installer.install_docker() is True

def test_install_docker_success() -> None:
    installer = Installer()
    mock_popen = MagicMock()
    mock_popen.stdout = MagicMock()
    mock_popen.returncode = 0
    mock_res = MagicMock(returncode=0)
    with patch.object(installer, "is_docker_ready", return_value=False), patch(
        "subprocess.Popen", return_value=mock_popen
    ) as mock_pop, patch("subprocess.run", return_value=mock_res) as mock_run, patch.object(
        installer, "ensure_daemon_running", return_value=True
    ):
        assert installer.install_docker() is True
        assert mock_pop.call_args[0][0] == ["curl", "-fsSL", "https://runkiri.com/install.sh"]
        assert mock_run.call_args[0][0] == ["bash"]

def test_is_installed_with_kiri_cli_only() -> None:
    installer = Installer()
    with patch("shutil.which", side_effect=lambda name: "/usr/bin/kiri" if name == "kiri" else None):
        assert installer.is_installed() is True
