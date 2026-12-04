from __future__ import annotations
import socket
import subprocess
import threading
import uuid
from unittest.mock import MagicMock, patch
import pytest
from src.apps.docker.helpers.container import ContainerEngine
from src.apps.docker.helpers.image import ImagePuller
from src.apps.docker.helpers.schema import ContainerSpec
from src.apps.docker.manager import DockerManager
from src.config import Settings, delete, parse_env_dict, read_text, write_text


def test_docker_settings_and_example_template_parity() -> None:
    parsed = parse_env_dict("env/.docker.example")
    expected_keys = {
        "DOCKER_CONFIG_FILE",
        "DOCKER_AUTO_INSTALL",
        "DOCKER_DEFAULT_NETWORK",
        "DOCKER_DEFAULT_BIND_IP",
        "DOCKER_EXTRA_HOSTS",
        "DOCKER_STOP_ON_SHUTDOWN",
        "DOCKER_STOP_TIMEOUT_SEC",
        "DOCKER_PROBE_TIMEOUT_SEC",
    }
    assert expected_keys.issubset(parsed.keys())
    for key in expected_keys:
        assert hasattr(Settings, key)
    # Verify every setting in .docker.example has an explanatory '#' comment line above it (no inline '#')
    lines = read_text("env/.docker.example").splitlines()
    for idx, line in enumerate(lines):
        if "=" in line and not line.strip().startswith("#"):
            assert "#" not in line
            assert idx > 0 and lines[idx - 1].strip().startswith("#")


def test_docker_manager_applies_docker_settings_defaults_and_env_interpolation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tag = uuid.uuid4().hex[:8]
    cfg_path = f"tmp/docker_cfg_{tag}.json"
    write_text(
        cfg_path,
        """
        [
            {
                "name": "app-postgres",
                "image": "postgres:16-alpine",
                "port": 5432,
                "host_port": "${CUSTOM_PG_PORT:-5432}",
                "environment": {
                    "POSTGRES_USER": "${CUSTOM_PG_USER:-app}"
                },
                "enabled": true
            },
            {
                "name": "app-disabled",
                "image": "alpine:latest",
                "environment": {
                    "SECRET": "${UNSET_DISABLED_SECRET}"
                },
                "enabled": false
            }
        ]
        """,
    )
    monkeypatch.setattr(Settings, "DOCKER_DEFAULT_NETWORK", "custom-bridge")
    monkeypatch.setattr(Settings, "DOCKER_DEFAULT_BIND_IP", "0.0.0.0")
    monkeypatch.setattr(Settings, "DOCKER_EXTRA_HOSTS", "host.docker.internal:host-gateway")
    monkeypatch.setenv("CUSTOM_PG_PORT", "5438")
    monkeypatch.setenv("CUSTOM_PG_USER", "worker_user")
    monkeypatch.delenv("UNSET_DISABLED_SECRET", raising=False)

    DockerManager.reset_instance()
    try:
        mgr = DockerManager(config_path=cfg_path)
        pg = mgr.get_spec("app-postgres")
        assert pg is not None
        assert pg.host_port == 5438
        assert pg.network_mode == "custom-bridge"
        assert pg.bind_ip == "0.0.0.0"
        assert pg.extra_hosts == ["host.docker.internal:host-gateway"]
        assert pg.environment["POSTGRES_USER"] == "worker_user"
        assert mgr.get_spec("app-disabled") is None
    finally:
        DockerManager.reset_instance()
        delete(cfg_path)


def test_docker_manager_fails_fast_when_required_placeholder_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    tag = uuid.uuid4().hex[:8]
    cfg_path = f"tmp/docker_cfg_{tag}.json"
    write_text(
        cfg_path,
        """
        [
            {
                "name": "app-missing",
                "image": "alpine:latest",
                "environment": {"TOKEN": "${REQUIRED_MISSING_VAR}"},
                "enabled": true
            }
        ]
        """,
    )
    monkeypatch.delenv("REQUIRED_MISSING_VAR", raising=False)
    DockerManager.reset_instance()
    try:
        mgr = DockerManager(config_path=cfg_path)
        assert mgr.get_spec("app-missing") is None
    finally:
        DockerManager.reset_instance()
        delete(cfg_path)


def test_stop_container_honors_spec_grace_period_or_docker_setting(monkeypatch: pytest.MonkeyPatch) -> None:
    tag = uuid.uuid4().hex[:8]
    cfg_path = f"tmp/docker_cfg_{tag}.json"
    write_text(
        cfg_path,
        """
        [
            {"name": "c-default", "image": "alpine:latest", "enabled": true},
            {"name": "c-grace", "image": "alpine:latest", "stop_grace_period": 90, "enabled": true}
        ]
        """,
    )
    monkeypatch.setattr(Settings, "DOCKER_STOP_TIMEOUT_SEC", 25)
    DockerManager.reset_instance()
    try:
        mgr = DockerManager(config_path=cfg_path)
        with patch.object(mgr._engine, "stop", return_value=True) as mock_stop:
            assert mgr.stop_container("c-default") is True
            mock_stop.assert_called_with("c-default", timeout=25)
            assert mgr.stop_container("c-grace") is True
            mock_stop.assert_called_with("c-grace", timeout=90)
    finally:
        DockerManager.reset_instance()
        delete(cfg_path)


def test_ensure_network_and_launch_fresh_with_extra_hosts_and_wildcard_probe() -> None:
    assert ContainerEngine.ensure_network("bridge") is True
    assert ContainerEngine.ensure_network("host") is True
    assert ContainerEngine.ensure_network("none") is True

    spec = ContainerSpec(
        name="app-net-test",
        image="postgres:16-alpine",
        port=5432,
        host_port=5432,
        bind_ip="0.0.0.0",
        network_mode="app-net",
        extra_hosts=["host.docker.internal:host-gateway"],
    )
    mock_rm = MagicMock(returncode=0)
    mock_net_miss = MagicMock(returncode=1)
    mock_net_create = MagicMock(returncode=0)
    mock_run = MagicMock(returncode=0)
    checked_hosts: list[tuple[int, str]] = []

    def fake_port_open(port: int, host: str = "127.0.0.1", timeout: float = 0.5) -> bool:
        checked_hosts.append((port, host))
        return True

    with patch("subprocess.run", side_effect=[mock_rm, mock_net_miss, mock_net_create, mock_run]) as mock_sub, patch(
        "src.apps.docker.helpers.container.is_port_open", side_effect=fake_port_open
    ), patch("src.apps.docker.helpers.container._sleep_interval"):
        assert ContainerEngine.launch_fresh(spec) is True
        assert mock_sub.call_args_list[1][0][0] == ["docker", "network", "inspect", "app-net"]
        assert mock_sub.call_args_list[2][0][0] == ["docker", "network", "create", "app-net"]
        run_args = mock_sub.call_args_list[3][0][0]
        assert "--net" in run_args and "app-net" in run_args
        assert "--add-host" in run_args and "host.docker.internal:host-gateway" in run_args
        assert "0.0.0.0:5432:5432" in run_args
        assert checked_hosts == [(5432, "127.0.0.1")]


def test_live_kiri_custom_network_and_host_gateway() -> None:
    if not ContainerEngine.ensure_network("hs-cap-net"):
        pytest.skip("Kiri/Docker runtime unavailable")
    if not ImagePuller().is_available("redis:7-alpine"):
        subprocess.run(["docker", "network", "rm", "hs-cap-net"], capture_output=True)
        pytest.skip("redis:7-alpine not cached locally")

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("0.0.0.0", 0))
    srv.listen(5)
    host_port = srv.getsockname()[1]
    stop_srv = threading.Event()

    def _serve() -> None:
        srv.settimeout(0.2)
        while not stop_srv.is_set():
            try:
                conn, _ = srv.accept()
                with conn:
                    conn.sendall(b"HOST_OK\n")
            except OSError:
                continue

    t = threading.Thread(target=_serve, daemon=True)
    t.start()
    probe_spec = ContainerSpec(
        name="hs-cap-redis",
        image="redis:7-alpine",
        port=6379,
        host_port=16389,
        bind_ip="127.0.0.1",
        network_mode="hs-cap-net",
        extra_hosts=["host.docker.internal:host-gateway"],
        restart_policy="no",
    )
    try:
        assert ContainerEngine.launch_fresh(probe_spec) is True
        with socket.create_connection(("127.0.0.1", 16389), timeout=2.0) as s:
            s.sendall(b"*1\r\n$4\r\nPING\r\n")
            assert b"PONG" in s.recv(64)

        c2c = subprocess.run(
            ["docker", "run", "--rm", "--net", "hs-cap-net", "redis:7-alpine",
             "redis-cli", "-h", "hs-cap-redis", "-p", "6379", "ping"],
            capture_output=True, text=True, timeout=15,
        )
        assert c2c.returncode == 0 and "PONG" in c2c.stdout

        c2h = subprocess.run(
            ["docker", "run", "--rm", "--net", "hs-cap-net", "--add-host", "host.docker.internal:host-gateway",
             "redis:7-alpine", "sh", "-c", f"nc -w 2 host.docker.internal {host_port}"],
            capture_output=True, text=True, timeout=15,
        )
        assert c2h.returncode == 0 and "HOST_OK" in c2h.stdout
    finally:
        stop_srv.set()
        t.join(timeout=2.0)
        srv.close()
        ContainerEngine.remove("hs-cap-redis")
        subprocess.run(["docker", "network", "rm", "hs-cap-net"], capture_output=True)
