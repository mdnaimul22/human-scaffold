from __future__ import annotations
import pytest
from pydantic import ValidationError
from src.apps.docker.schema.model import CONTAINERS_ADAPTER, Container, State, Status

def test_container_spec_required_fields() -> None:
    spec = Container(
        name="test-redis",
        image="redis:alpine",
        bind_ip="127.0.0.1",
        network_mode="bridge",
        restart_policy="unless-stopped",
        enabled=True,
        background_pull=False,
    )
    assert spec.name == "test-redis"
    assert spec.image == "redis:alpine"
    assert spec.port is None
    assert spec.host_port is None
    assert spec.bind_ip == "127.0.0.1"
    assert spec.network_mode == "bridge"
    assert spec.restart_policy == "unless-stopped"
    assert spec.enabled is True
    assert spec.background_pull is False
    assert spec.environment == {}
    assert spec.volumes == {}

def test_container_spec_custom_fields() -> None:
    spec = Container(
        name="movie-pot",
        image="provider:latest",
        port=4416,
        bind_ip="0.0.0.0",
        network_mode="host",
        restart_policy="always",
        environment={"KEY": "VAL"},
        volumes={"/data": "/data"},
        enabled=False,
        background_pull=True,
    )
    assert spec.port == 4416
    assert spec.bind_ip == "0.0.0.0"
    assert spec.network_mode == "host"
    assert spec.restart_policy == "always"
    assert spec.environment["KEY"] == "VAL"
    assert spec.volumes["/data"] == "/data"
    assert spec.enabled is False
    assert spec.background_pull is True

def test_container_spec_validation_failure() -> None:
    with pytest.raises(ValidationError):
        Container(name="", image="valid:image", bind_ip="127.0.0.1", network_mode="bridge", restart_policy="always", enabled=True, background_pull=False)

    with pytest.raises(ValidationError):
        Container(name="valid", image="", bind_ip="127.0.0.1", network_mode="bridge", restart_policy="always", enabled=True, background_pull=False)

    with pytest.raises(ValidationError):
        Container(name="valid", image="valid:image", bind_ip="127.0.0.1", network_mode="bridge")

    with pytest.raises(ValidationError):
        Container(name="   ", image="valid:image", bind_ip="127.0.0.1", network_mode="bridge", restart_policy="always", enabled=True, background_pull=False)

    with pytest.raises(ValidationError):
        Container(name="valid", image="valid:image", port=70000, bind_ip="127.0.0.1", network_mode="bridge", restart_policy="always", enabled=True, background_pull=False)

def test_container_specs_adapter_valid_list() -> None:
    payload = [
        {"name": "c1", "image": "img1", "port": 8080, "bind_ip": "127.0.0.1", "network_mode": "bridge", "restart_policy": "unless-stopped", "enabled": True, "background_pull": False},
        {"name": "c2", "image": "img2", "bind_ip": "127.0.0.1", "network_mode": "host", "restart_policy": "no", "enabled": False, "background_pull": True},
    ]
    specs = CONTAINERS_ADAPTER.validate_python(payload)
    assert len(specs) == 2
    assert specs[0].name == "c1"
    assert specs[0].port == 8080
    assert specs[1].network_mode == "host"

def test_container_state_properties() -> None:
    state = State(
        name="test-c",
        status=Status.RUNNING,
        port_open=True,
        is_running=True,
        details="Healthy",
    )
    assert state.name == "test-c"
    assert state.status == Status.RUNNING
    assert state.port_open is True
    assert state.is_running is True
    assert state.details == "Healthy"
