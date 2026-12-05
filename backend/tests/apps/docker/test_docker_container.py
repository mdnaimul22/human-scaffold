from __future__ import annotations
from unittest.mock import MagicMock, patch
from src.apps.docker.helpers.container import ContainerEngine
from src.apps.docker.helpers.image import ImagePuller
from src.apps.docker.helpers.schema import ContainerSpec, ContainerStatus

def test_is_port_open() -> None:
    engine = ContainerEngine()
    with patch("socket.create_connection", return_value=MagicMock()):
        assert engine.is_port_open(6379, "127.0.0.1") is True
    with patch("socket.create_connection", side_effect=OSError("refused")):
        assert engine.is_port_open(6379, "127.0.0.1") is False

def test_get_state_when_running() -> None:
    engine = ContainerEngine()
    mock_res = MagicMock(returncode=0, stdout="true\n")
    with patch("shutil.which", return_value="/usr/bin/docker"), patch(
        "subprocess.run", return_value=mock_res
    ), patch.object(engine, "is_port_open", return_value=True):
        state = engine.get_state("test-redis", port=6379)
        assert state.status == ContainerStatus.RUNNING
        assert state.is_running is True
        assert state.port_open is True

def test_get_state_when_missing() -> None:
    engine = ContainerEngine()
    mock_res = MagicMock(returncode=1, stderr="No such object")
    with patch("shutil.which", return_value="/usr/bin/docker"), patch("subprocess.run", return_value=mock_res):
        state = engine.get_state("missing-c")
        assert state.status == ContainerStatus.MISSING
        assert state.is_running is False

def test_start_existing_success() -> None:
    engine = ContainerEngine()
    mock_res = MagicMock(returncode=0)
    with patch("subprocess.run", return_value=mock_res), patch.object(
        engine, "is_port_open", side_effect=[False, True]
    ), patch.object(engine, "_sleep_interval"):
        assert engine.start_existing("test-c", port=6379) is True

def test_start_existing_cmd_failure() -> None:
    engine = ContainerEngine()
    mock_res = MagicMock(returncode=1, stderr="failed")
    with patch("subprocess.run", return_value=mock_res):
        assert engine.start_existing("test-c", port=6379) is False

def test_launch_fresh_host_mode() -> None:
    engine = ContainerEngine()
    spec = ContainerSpec(
        name="test-pot",
        image="pot:latest",
        port=4416,
        bind_ip="127.0.0.1",
        network_mode="host",
        restart_policy="always",
        environment={"A": "1"},
        volumes={"/tmp": "/tmp"},
        enabled=True,
        background_pull=False,
    )
    mock_rm = MagicMock(returncode=0)
    mock_run = MagicMock(returncode=0)
    with patch("subprocess.run", side_effect=[mock_rm, mock_run]) as mock_sub, patch.object(
        engine, "is_port_open", return_value=True
    ), patch.object(engine, "_sleep_interval"):
        res = engine.launch_fresh(spec)
        assert res is True
        calls = mock_sub.call_args_list
        run_args = calls[1][0][0]
        assert "--net" in run_args
        assert "host" in run_args
        assert "-e" in run_args
        assert "A=1" in run_args
        assert "-v" in run_args
        assert "/tmp:/tmp" in run_args

def test_launch_fresh_bridge_mode() -> None:
    engine = ContainerEngine()
    spec = ContainerSpec(
        name="test-redis",
        image="redis:alpine",
        port=6379,
        bind_ip="127.0.0.1",
        network_mode="bridge",
        restart_policy="unless-stopped",
        enabled=True,
        background_pull=False,
    )
    mock_rm = MagicMock(returncode=0)
    mock_run = MagicMock(returncode=0)
    with patch("subprocess.run", side_effect=[mock_rm, mock_run]) as mock_sub, patch.object(
        engine, "is_port_open", return_value=True
    ), patch.object(engine, "_sleep_interval"):
        res = engine.launch_fresh(spec)
        assert res is True
        calls = mock_sub.call_args_list
        run_args = calls[1][0][0]
        assert "-p" in run_args
        assert "127.0.0.1:6379:6379" in run_args

def test_ensure_running_already_open() -> None:
    engine = ContainerEngine()
    spec = ContainerSpec(
        name="test-redis",
        image="redis:alpine",
        port=6379,
        bind_ip="127.0.0.1",
        network_mode="bridge",
        restart_policy="unless-stopped",
        enabled=True,
        background_pull=False,
    )
    image_mgr = ImagePuller()
    with patch.object(engine, "is_port_open", return_value=True):
        assert engine.ensure_running(spec, image_mgr) is True

def test_ensure_running_triggers_bg_pull_when_configured() -> None:
    engine = ContainerEngine()
    spec = ContainerSpec(
        name="test-bg-spec",
        image="test:latest",
        bind_ip="127.0.0.1",
        network_mode="bridge",
        restart_policy="unless-stopped",
        enabled=True,
        background_pull=True,
    )
    image_mgr = ImagePuller()
    with patch.object(engine, "is_port_open", return_value=False), patch.object(
        engine, "get_state", return_value=MagicMock(is_running=False, status=ContainerStatus.MISSING)
    ), patch.object(image_mgr, "is_available", return_value=False), patch.object(
        image_mgr, "pull_background"
    ) as mock_bg_pull:
        assert engine.ensure_running(spec, image_mgr) is False
        mock_bg_pull.assert_called_once()

def test_ensure_running_uses_host_port_when_mapped() -> None:
    engine = ContainerEngine()
    spec = ContainerSpec(
        name="test-pg",
        image="postgres:16-alpine",
        port=5432,
        host_port=5434,
        bind_ip="127.0.0.1",
        network_mode="bridge",
        restart_policy="unless-stopped",
        enabled=True,
        background_pull=False,
    )
    image_mgr = ImagePuller()
    checked_ports: list[int] = []

    def fake_port_open(port: int, host: str) -> bool:
        checked_ports.append(port)
        return port == 5434 and len(checked_ports) > 1

    mock_rm = MagicMock(returncode=0)
    mock_run = MagicMock(returncode=0)
    with patch.object(engine, "is_port_open", side_effect=fake_port_open), patch.object(
        engine, "get_state", return_value=MagicMock(is_running=False, status=ContainerStatus.MISSING)
    ) as mock_state, patch.object(image_mgr, "is_available", return_value=True), patch(
        "subprocess.run", side_effect=[mock_rm, mock_run]
    ) as mock_sub, patch.object(engine, "_sleep_interval"):
        assert engine.ensure_running(spec, image_mgr) is True
        mock_state.assert_called_once_with("test-pg", port=5434, host="127.0.0.1")
        assert checked_ports == [5434, 5434]
        run_args = mock_sub.call_args_list[1][0][0]
        assert "127.0.0.1:5434:5432" in run_args

def test_stop_and_remove() -> None:
    engine = ContainerEngine()
    mock_res = MagicMock(returncode=0)
    with patch("shutil.which", return_value="/usr/bin/docker"), patch("subprocess.run", return_value=mock_res):
        assert engine.stop("test-c", timeout=10) is True
        assert engine.remove("test-c") is True
