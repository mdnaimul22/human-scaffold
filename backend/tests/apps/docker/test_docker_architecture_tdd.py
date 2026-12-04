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
from src.config import delete, write_text


def test_schema_supports_extra_hosts_and_stop_grace_period() -> None:
    spec = ContainerSpec(
        name="app-dbx",
        image="t8y2/dbx:latest",
        port=4224,
        host_port=4224,
        bind_ip="127.0.0.1",
        network_mode="app-net",
        extra_hosts=["host.docker.internal:host-gateway"],
        stop_grace_period=90,
    )
    assert spec.extra_hosts == ["host.docker.internal:host-gateway"]
    assert spec.stop_grace_period == 90
    assert spec.network_mode == "app-net"


def test_env_interpolation_reads_from_db_env_file(monkeypatch: pytest.MonkeyPatch) -> None:
    tag = uuid.uuid4().hex[:8]
    db_env = f"tmp/tdd_docker_{tag}.db"
    containers_json = f"tmp/tdd_docker_{tag}.json"
    write_text(
        db_env,
        "\n".join([
            "DOCKER_NETWORK=cluster-net",
            "DOCKER_BIND_IP=0.0.0.0",
            "DOCKER_POSTGRES_PORT=5439",
            "DOCKER_DBX_ENABLED=true",
            "DBX_PASSWORD=super-secret-pass",
        ]),
    )
    write_text(
        containers_json,
        """
        [
            {
                "name": "app-postgres",
                "image": "postgres:16-alpine",
                "port": 5432,
                "host_port": "${DOCKER_POSTGRES_PORT:-5432}",
                "bind_ip": "${DOCKER_BIND_IP:-127.0.0.1}",
                "network_mode": "${DOCKER_NETWORK:-app-net}",
                "enabled": true
            },
            {
                "name": "app-dbx",
                "image": "t8y2/dbx:latest",
                "port": 4224,
                "host_port": "${DOCKER_DBX_PORT:-4224}",
                "bind_ip": "127.0.0.1",
                "network_mode": "${DOCKER_NETWORK:-app-net}",
                "extra_hosts": ["host.docker.internal:host-gateway"],
                "stop_grace_period": 90,
                "environment": {
                    "DBX_PASSWORD": "${DBX_PASSWORD}"
                },
                "enabled": "${DOCKER_DBX_ENABLED:-false}"
            }
        ]
        """,
    )
    monkeypatch.delenv("DOCKER_NETWORK", raising=False)
    monkeypatch.delenv("DOCKER_BIND_IP", raising=False)
    monkeypatch.delenv("DOCKER_POSTGRES_PORT", raising=False)
    monkeypatch.delenv("DOCKER_DBX_ENABLED", raising=False)
    monkeypatch.delenv("DOCKER_DBX_PORT", raising=False)
    monkeypatch.delenv("DBX_PASSWORD", raising=False)

    DockerManager.reset_instance()
    try:
        mgr = DockerManager(config_path=containers_json, env_path=db_env)
        pg = mgr.get_spec("app-postgres")
        dbx = mgr.get_spec("app-dbx")
        assert pg is not None
        assert pg.host_port == 5439
        assert pg.bind_ip == "0.0.0.0"
        assert pg.network_mode == "cluster-net"
        assert dbx is not None
        assert dbx.host_port == 4224
        assert dbx.environment["DBX_PASSWORD"] == "super-secret-pass"
        assert dbx.stop_grace_period == 90
        assert dbx.extra_hosts == ["host.docker.internal:host-gateway"]
    finally:
        DockerManager.reset_instance()
        delete(db_env)
        delete(containers_json)


def test_env_interpolation_fails_fast_when_required_var_missing_on_enabled_spec(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tag = uuid.uuid4().hex[:8]
    db_env = f"tmp/tdd_docker_{tag}.db"
    containers_json = f"tmp/tdd_docker_{tag}.json"
    write_text(db_env, "DOCKER_NETWORK=app-net\n")
    write_text(
        containers_json,
        """
        [
            {
                "name": "app-dbx",
                "image": "t8y2/dbx:latest",
                "port": 4224,
                "environment": {"DBX_PASSWORD": "${MISSING_REQUIRED_SECRET}"},
                "enabled": true
            }
        ]
        """,
    )
    monkeypatch.delenv("MISSING_REQUIRED_SECRET", raising=False)
    DockerManager.reset_instance()
    try:
        mgr = DockerManager(config_path=containers_json, env_path=db_env)
        assert mgr.get_spec("app-dbx") is None
    finally:
        DockerManager.reset_instance()
        delete(db_env)
        delete(containers_json)


def test_disabled_spec_with_unset_secret_does_not_block_other_specs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tag = uuid.uuid4().hex[:8]
    db_env = f"tmp/tdd_docker_{tag}.db"
    containers_json = f"tmp/tdd_docker_{tag}.json"
    write_text(db_env, "DOCKER_NETWORK=app-net\n")
    write_text(
        containers_json,
        """
        [
            {
                "name": "app-postgres",
                "image": "postgres:16-alpine",
                "port": 5432,
                "network_mode": "${DOCKER_NETWORK:-app-net}",
                "enabled": true
            },
            {
                "name": "app-dbx",
                "image": "t8y2/dbx:latest",
                "port": 4224,
                "environment": {"DBX_PASSWORD": "${UNSET_OPTIONAL_SECRET}"},
                "enabled": false
            }
        ]
        """,
    )
    monkeypatch.delenv("UNSET_OPTIONAL_SECRET", raising=False)
    DockerManager.reset_instance()
    try:
        mgr = DockerManager(config_path=containers_json, env_path=db_env)
        assert mgr.get_spec("app-postgres") is not None
        assert mgr.get_spec("app-dbx") is None
    finally:
        DockerManager.reset_instance()
        delete(db_env)
        delete(containers_json)


def test_ensure_network_creates_custom_bridge_and_skips_builtins() -> None:
    assert ContainerEngine.ensure_network("bridge") is True
    assert ContainerEngine.ensure_network("host") is True
    assert ContainerEngine.ensure_network("none") is True

    inspect_miss = MagicMock(returncode=1)
    create_ok = MagicMock(returncode=0)
    with patch("subprocess.run", side_effect=[inspect_miss, create_ok]) as mock_sub:
        assert ContainerEngine.ensure_network("app-net") is True
        assert mock_sub.call_args_list[0][0][0] == ["docker", "network", "inspect", "app-net"]
        assert mock_sub.call_args_list[1][0][0] == ["docker", "network", "create", "app-net"]


def test_launch_fresh_passes_add_host_custom_net_and_probes_loopback_for_wildcard_bind() -> None:
    spec = ContainerSpec(
        name="app-postgres",
        image="postgres:16-alpine",
        port=5432,
        host_port=5432,
        bind_ip="0.0.0.0",
        network_mode="app-net",
        extra_hosts=["host.docker.internal:host-gateway"],
    )
    mock_rm = MagicMock(returncode=0)
    mock_net_inspect = MagicMock(returncode=0)
    mock_run = MagicMock(returncode=0)
    checked_hosts: list[tuple[int, str]] = []

    def fake_port_open(port: int, host: str = "127.0.0.1", timeout: float = 0.5) -> bool:
        checked_hosts.append((port, host))
        return True

    with patch("subprocess.run", side_effect=[mock_rm, mock_net_inspect, mock_run]) as mock_sub, patch(
        "src.apps.docker.helpers.container.is_port_open", side_effect=fake_port_open
    ), patch("src.apps.docker.helpers.container._sleep_interval"):
        assert ContainerEngine.launch_fresh(spec) is True
        run_args = mock_sub.call_args_list[2][0][0]
        assert "--net" in run_args and "app-net" in run_args
        assert "--add-host" in run_args and "host.docker.internal:host-gateway" in run_args
        assert "0.0.0.0:5432:5432" in run_args
        assert checked_hosts == [(5432, "127.0.0.1")]


def test_stop_container_uses_spec_stop_grace_period() -> None:
    tag = uuid.uuid4().hex[:8]
    db_env = f"tmp/tdd_docker_{tag}.db"
    containers_json = f"tmp/tdd_docker_{tag}.json"
    write_text(db_env, "")
    write_text(
        containers_json,
        """
        [
            {
                "name": "app-dbx",
                "image": "t8y2/dbx:latest",
                "port": 4224,
                "stop_grace_period": 90,
                "enabled": true
            }
        ]
        """,
    )
    DockerManager.reset_instance()
    try:
        mgr = DockerManager(config_path=containers_json, env_path=db_env)
        with patch.object(mgr._engine, "stop", return_value=True) as mock_stop:
            assert mgr.stop_container("app-dbx") is True
            mock_stop.assert_called_once_with("app-dbx", timeout=90)
    finally:
        DockerManager.reset_instance()
        delete(db_env)
        delete(containers_json)


def test_live_kiri_multi_path_networking_proof() -> None:
    """Prove all 3 paths on live Kiri: container<->container DNS, host->container, container->host."""
    if not ContainerEngine.ensure_network("hs-tdd-net"):
        pytest.skip("Kiri/Docker runtime unavailable for live networking test")

    # Start a host TCP echo/banner server bound on 0.0.0.0 (reachable from inside container via host.docker.internal)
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

    probe_redis = ContainerSpec(
        name="hs-tdd-redis",
        image="redis:7-alpine",
        port=6379,
        host_port=16379,
        bind_ip="127.0.0.1",
        network_mode="hs-tdd-net",
        restart_policy="no",
    )
    image_mgr = ImagePuller()
    if not image_mgr.is_available("redis:7-alpine"):
        stop_srv.set()
        srv.close()
        subprocess.run(["docker", "network", "rm", "hs-tdd-net"], capture_output=True)
        pytest.skip("redis:7-alpine image not cached locally")

    try:
        assert ContainerEngine.launch_fresh(probe_redis) is True

        # Path 1: Host -> Container via mapped host_port (127.0.0.1:16379)
        with socket.create_connection(("127.0.0.1", 16379), timeout=2.0) as s:
            s.sendall(b"*1\r\n$4\r\nPING\r\n")
            assert b"PONG" in s.recv(64)

        # Path 2: Container -> Container DNS inside hs-tdd-net (hs-tdd-redis:6379)
        c2c = subprocess.run(
            [
                "docker", "run", "--rm", "--net", "hs-tdd-net",
                "redis:7-alpine", "redis-cli", "-h", "hs-tdd-redis", "-p", "6379", "ping",
            ],
            capture_output=True, text=True, timeout=15,
        )
        assert c2c.returncode == 0 and "PONG" in c2c.stdout

        # Path 3: Container -> Host via host.docker.internal:<host_port>
        c2h = subprocess.run(
            [
                "docker", "run", "--rm", "--net", "hs-tdd-net",
                "--add-host", "host.docker.internal:host-gateway",
                "redis:7-alpine", "sh", "-c",
                f"nc -w 2 host.docker.internal {host_port}",
            ],
            capture_output=True, text=True, timeout=15,
        )
        assert c2h.returncode == 0 and "HOST_OK" in c2h.stdout
    finally:
        stop_srv.set()
        t.join(timeout=2.0)
        srv.close()
        ContainerEngine.remove("hs-tdd-redis")
        subprocess.run(["docker", "network", "rm", "hs-tdd-net"], capture_output=True)
