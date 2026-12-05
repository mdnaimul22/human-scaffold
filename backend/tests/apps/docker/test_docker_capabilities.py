from __future__ import annotations
import socket
import subprocess
import threading
import urllib.request
import uuid
from unittest.mock import MagicMock, patch
import pytest
from pydantic import ValidationError
from src.apps.docker.helpers.container import ContainerEngine
from src.apps.docker.helpers.image import ImagePuller
from src.apps.docker.schema.model import CONTAINER_SPECS, Container
from src.apps.docker.manager import DockerManager
from src.config import Settings, delete, parse_env_dict, read_json, read_text, write_text
from src.config.apps.docker import DockerSettings


def test_docker_settings_and_example_template_parity() -> None:
    parsed = parse_env_dict("env/.docker.example")
    expected_keys = {
        "CONFIG_FILE",
        "AUTO_INSTALL",
        "EXTRA_HOSTS",
        "STOP_ON_SHUTDOWN",
        "STOP_TIMEOUT_SEC",
        "PROBE_TIMEOUT_SEC",
    }
    assert expected_keys.issubset(parsed.keys())
    for forbidden in ("NETWORK", "BIND_IP", "POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB"):
        assert forbidden not in parsed
    assert "NETWORK" not in DockerSettings.model_fields
    assert "BIND_IP" not in DockerSettings.model_fields
    for key in expected_keys:
        assert hasattr(Settings, key)
    lines = read_text("env/.docker.example").splitlines()
    for idx, line in enumerate(lines):
        if "=" in line and not line.strip().startswith("#"):
            assert "#" not in line
            assert idx > 0 and lines[idx - 1].strip().startswith("#")
    assert read_text("data/apps/docker/containers.json.example").strip().startswith("[")


def test_docker_manager_per_container_network_and_extra_hosts(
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
                "host_port": 5438,
                "bind_ip": "0.0.0.0",
                "network_mode": "custom-bridge",
                "restart_policy": "unless-stopped",
                "environment": {
                    "POSTGRES_USER": "worker_user"
                },
                "enabled": true,
                "background_pull": false
            },
            {
                "name": "app-host-worker",
                "image": "alpine:latest",
                "bind_ip": "0.0.0.0",
                "network_mode": "host",
                "restart_policy": "unless-stopped",
                "enabled": true,
                "background_pull": false
            },
            {
                "name": "app-disabled",
                "image": "alpine:latest",
                "bind_ip": "127.0.0.1",
                "network_mode": "bridge",
                "restart_policy": "unless-stopped",
                "enabled": false,
                "background_pull": false
            }
        ]
        """,
    )
    monkeypatch.setattr(Settings, "CONFIG_FILE", cfg_path)
    monkeypatch.setattr(Settings, "EXTRA_HOSTS", "host.docker.internal:host-gateway")

    DockerManager.reset_instance()
    try:
        mgr = DockerManager()
        pg = mgr.get_spec("app-postgres")
        assert pg is not None
        assert pg.host_port == 5438
        assert pg.network_mode == "custom-bridge"
        assert pg.bind_ip == "0.0.0.0"
        assert pg.extra_hosts == ["host.docker.internal:host-gateway"]
        assert pg.environment["POSTGRES_USER"] == "worker_user"

        hw = mgr.get_spec("app-host-worker")
        assert hw is not None
        assert hw.network_mode == "host"
        assert hw.bind_ip == "0.0.0.0"
        assert hw.extra_hosts == []

        assert mgr.get_spec("app-disabled") is None
    finally:
        DockerManager.reset_instance()
        delete(cfg_path)


def test_docker_manager_crashes_when_required_fields_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    tag = uuid.uuid4().hex[:8]
    cfg_path = f"tmp/docker_cfg_{tag}.json"
    write_text(cfg_path, '[{"name": "app-no-net", "image": "alpine:latest", "enabled": true}]')
    monkeypatch.setattr(Settings, "CONFIG_FILE", cfg_path)
    DockerManager.reset_instance()
    try:
        with pytest.raises(ValidationError):
            DockerManager()
    finally:
        DockerManager.reset_instance()
        delete(cfg_path)


def test_stop_container_and_shutdown_honor_docker_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    tag = uuid.uuid4().hex[:8]
    cfg_path = f"tmp/docker_cfg_{tag}.json"
    write_text(
        cfg_path,
        """
        [
            {"name": "c-default", "image": "alpine:latest", "bind_ip": "127.0.0.1", "network_mode": "app-net", "restart_policy": "unless-stopped", "enabled": true, "background_pull": false},
            {"name": "c-grace", "image": "alpine:latest", "bind_ip": "127.0.0.1", "network_mode": "app-net", "restart_policy": "unless-stopped", "stop_grace_period": 90, "enabled": true, "background_pull": false}
        ]
        """,
    )
    monkeypatch.setattr(Settings, "CONFIG_FILE", cfg_path)
    monkeypatch.setattr(Settings, "STOP_TIMEOUT_SEC", 25)
    DockerManager.reset_instance()
    try:
        mgr = DockerManager()
        with patch.object(mgr._engine, "stop", return_value=True) as mock_stop:
            assert mgr.stop_container("c-default") is True
            mock_stop.assert_called_with("c-default", timeout=25)
            assert mgr.stop_container("c-grace") is True
            mock_stop.assert_called_with("c-grace", timeout=90)

        mgr._started_by_us = {"c-default"}
        monkeypatch.setattr(Settings, "STOP_ON_SHUTDOWN", False)
        with patch.object(mgr, "stop_container") as mock_stop_container:
            import asyncio
            asyncio.run(mgr.stop())
            mock_stop_container.assert_not_called()

        monkeypatch.setattr(Settings, "STOP_ON_SHUTDOWN", True)
        with patch.object(mgr, "stop_container", return_value=True) as mock_stop_container:
            import asyncio
            asyncio.run(mgr.stop())
            mock_stop_container.assert_called_once_with("c-default")
    finally:
        DockerManager.reset_instance()
        delete(cfg_path)


def test_ensure_network_and_launch_fresh_with_extra_hosts_and_wildcard_probe() -> None:
    engine = ContainerEngine()
    assert engine.ensure_network("bridge") is True
    assert engine.ensure_network("host") is True
    assert engine.ensure_network("none") is True

    spec = Container(
        name="app-net-test",
        image="postgres:16-alpine",
        port=5432,
        host_port=5432,
        bind_ip="0.0.0.0",
        network_mode="app-net",
        restart_policy="unless-stopped",
        extra_hosts=["host.docker.internal:host-gateway"],
        enabled=True,
        background_pull=False,
    )
    mock_rm = MagicMock(returncode=0)
    mock_net_miss = MagicMock(returncode=1)
    mock_net_create = MagicMock(returncode=0)
    mock_run = MagicMock(returncode=0)
    checked_hosts: list[tuple[int, str]] = []

    def fake_port_open(port: int, host: str) -> bool:
        checked_hosts.append((port, host))
        return True

    with patch("subprocess.run", side_effect=[mock_rm, mock_net_miss, mock_net_create, mock_run]) as mock_sub, patch.object(
        engine, "is_port_open", side_effect=fake_port_open
    ), patch.object(engine, "_sleep_interval"):
        assert engine.launch_fresh(spec) is True
        assert mock_sub.call_args_list[1][0][0] == ["docker", "network", "inspect", "app-net"]
        assert mock_sub.call_args_list[2][0][0] == ["docker", "network", "create", "app-net"]
        run_args = mock_sub.call_args_list[3][0][0]
        assert "--net" in run_args and "app-net" in run_args
        assert "--add-host" in run_args and "host.docker.internal:host-gateway" in run_args
        assert "0.0.0.0:5432:5432" in run_args
        assert checked_hosts == [(5432, "127.0.0.1")]


def test_live_kiri_custom_network_and_host_gateway() -> None:
    engine = ContainerEngine()
    if not engine.ensure_network("hs-cap-net"):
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
    probe_spec = Container(
        name="hs-cap-redis",
        image="redis:7-alpine",
        port=6379,
        host_port=16389,
        bind_ip="127.0.0.1",
        network_mode="hs-cap-net",
        extra_hosts=["host.docker.internal:host-gateway"],
        restart_policy="no",
        enabled=True,
        background_pull=False,
    )
    try:
        assert engine.launch_fresh(probe_spec) is True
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
        engine.remove("hs-cap-redis")
        subprocess.run(["docker", "network", "rm", "hs-cap-net"], capture_output=True)


def test_dbx_manifest_template_contract() -> None:
    specs = CONTAINER_SPECS.validate_python(read_json("data/apps/docker/containers.json.example"))
    dbx = next((s for s in specs if s.name == "app-dbx"), None)
    assert dbx is not None
    assert dbx.image == "t8y2/dbx:latest"
    assert dbx.port == 4224
    assert dbx.host_port == 4224
    assert dbx.bind_ip == "127.0.0.1"
    assert dbx.network_mode == "internal_network"
    assert dbx.stop_grace_period == 90
    assert dbx.enabled is True
    assert dbx.background_pull is False
    assert dbx.environment.get("DBX_BACKUP_ROOT") == "/app/backups"
    assert dbx.volumes == {"app-dbx-data": "/app/data", "app-dbx-backups": "/app/backups"}


def test_live_dbx_container_and_internal_network_connectivity() -> None:
    if not ImagePuller().is_available("t8y2/dbx:latest"):
        pytest.skip("t8y2/dbx:latest not cached locally")
    DockerManager.reset_instance()
    mgr = DockerManager()
    if mgr.get_spec("app-dbx") is None:
        pytest.skip("app-dbx not enabled in runtime containers config")

    results = __import__("asyncio").run(mgr.start())
    assert results.get("app-postgres") is True
    assert results.get("app-redis") is True
    assert results.get("app-dbx") is True

    assert mgr.stop_container("app-dbx") is True
    assert mgr.ensure_running("app-dbx") is True
    with urllib.request.urlopen("http://127.0.0.1:4224/", timeout=5) as resp:
        assert resp.status == 200

    dns = subprocess.run(
        ["docker", "exec", "app-dbx", "getent", "hosts", "app-postgres", "app-redis", "host.docker.internal"],
        capture_output=True, text=True, timeout=10,
    )
    assert dns.returncode == 0
    assert "app-postgres" in dns.stdout
    assert "app-redis" in dns.stdout
    assert "host.docker.internal" in dns.stdout

    db_file = subprocess.run(
        ["docker", "exec", "app-dbx", "test", "-f", "/app/data/dbx.db"],
        capture_output=True, text=True, timeout=10,
    )
    assert db_file.returncode == 0
