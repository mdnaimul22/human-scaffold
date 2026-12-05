# docker DOX

> *`src/apps/docker/` acts as a "Universal Container Substrate & Lifecycle Control Plane":*  
> *It is a core component of the Unified Universal Infrastructure Scaffold—designed to be completely decoupled from any single business application.*  
> *It abstracts host virtualization, Docker daemon provisioning, image synchronization, and declarative container orchestration so that it can serve as the foundational container substrate for hundreds of heterogeneous backend applications.*

## Purpose

- **Universal Platform Substrate:** Provide a zero-coupling, reusable container orchestration engine for any modern backend architecture.
- **Declarative Infrastructure Contract:** Read and validate arbitrary container manifests from configuration (`data/apps/docker/containers.json`) using Pydantic v2 TypeAdapters.
- **Autonomous Host Provisioning:** Detect `docker`/`kiri` CLI and Kiri/Docker daemon health; automatically restart `kiri`/`docker` systemd services or trigger non-interactive Kiri installation (`https://runkiri.com/install.sh`) when missing.
- **Image Lifecycle Engine:** Inspect, cache, synchronously pull, or asynchronously background-download images with completion callbacks.
- **Resilient Self-Healing:** Manage port responsiveness, inspect container health, resume stopped containers, or cleanly recreate failed instances across bridge and host networking modes.
- **Universal Scaffold Neutrality:** Zero hardcoded container names, zero domain-specific shortcuts, and zero application-specific image references inside implementation code.

## Architecture & Boundary Isolation

```mermaid
flowchart TD
    subgraph UniversalAppLayer["src/apps/ (Unified Universal Infrastructure Scaffold)"]
        subgraph DockerControlPlane["src/apps/docker/ (Universal Container Substrate)"]
            Schema["helpers/schema.py\n(ContainerSpec, ContainerState, ContainerStatus)"]
            Installer["helpers/installer.py\n(Host CLI & Daemon Provisioner)"]
            Puller["helpers/image.py\n(Synchronous & Background Image Engine)"]
            Engine["helpers/container.py\n(Runtime Supervisor & Port Prober)"]
            Manager["manager.py\n(Public Facade: DockerManager)"]
        end
    end

    subgraph DeclarativeConfig["Declarative Configuration"]
        Config["data/apps/docker/containers.json\n(Declared Container Manifests)"]
    end

    subgraph HostSystem["Host Operating System"]
        DockerCLI["/usr/bin/docker"]
        Daemon["docker.service"]
        Sockets["TCP Sockets (127.0.0.1:PORT)"]
    end

    subgraph AnyApplication["Any Consumer / Application Layer"]
        DomainService["Services / Workers / Microservices\n(Calls DockerManager.ensure_running)"]
    end

    Manager --> Schema
    Manager --> Config
    Manager --> Installer
    Manager --> Puller
    Manager --> Engine
    Installer --> Daemon
    Puller --> DockerCLI
    Engine --> DockerCLI
    Engine --> Sockets
    DomainService -->|Generic Contract| Manager
```

## Public API (`DockerManager`)

- `reload_specs(self) -> None`: Re-reads and validates declarative specifications from `data/apps/docker/containers.json`.
- `get_spec(self, name: str) -> Optional[ContainerSpec]`: Retrieves declared specification for a given container.
- `is_docker_ready(self) -> bool`: Verifies both CLI installation and running daemon status.
- `is_docker_available() -> bool`: Static probe of host Docker availability.
- `is_image_available(self, image: str) -> bool`: Checks local Docker image cache.
- `trigger_background_pull(self, image: str, on_complete: Optional[Callable[[], None]] = None) -> None`: Initiates non-blocking background thread download.
- `ensure_running(self, name: str) -> bool`: Ensures the declared container is running and healthy on its configured port.
- `ensure_all(self) -> dict[str, bool]`: Bootstraps and health-checks all declared enabled containers.
- `stop_container(self, name: str, timeout: int = 5) -> bool`: Gracefully stops and de-registers a managed container.
- `stop_all(self) -> None`: Gracefully stops all containers initiated by the manager instance.
- `shutdown(self) -> None`: Stops all containers initiated by the manager when `Settings.STOP_ON_SHUTDOWN` is `True`.
- `get_status(self, name: str) -> ContainerState`: Inspects real-time container status and socket responsiveness.

## Usage Instructions

### 1. Configuration (`env/.docker`) & Manifest (`data/apps/docker/containers.json`)
`DockerSettings` (`src/config/apps/docker.py`) loads `env/.docker` into `Settings` (`CONFIG_FILE`, `AUTO_INSTALL`, `NETWORK`, `BIND_IP`, `EXTRA_HOSTS`, `STOP_ON_SHUTDOWN`, `STOP_TIMEOUT_SEC`, `PROBE_TIMEOUT_SEC`).

Add or edit entries in `data/apps/docker/containers.json`. Set `"enabled": true` for containers managed automatically at startup (`DockerManager().ensure_all()`):

```json
{
    "name": "app-postgres",
    "image": "postgres:16-alpine",
    "port": 5432,
    "host_port": 5432,
    "bind_ip": "${BIND_IP}",
    "network_mode": "${NETWORK}",
    "restart_policy": "unless-stopped",
    "stop_grace_period": 15,
    "environment": { "POSTGRES_USER": "${POSTGRES_USER}", "POSTGRES_PASSWORD": "${POSTGRES_PASSWORD}", "POSTGRES_DB": "${POSTGRES_DB}" },
    "volumes": { "app-postgres-data": "/var/lib/postgresql/data" },
    "enabled": true,
    "background_pull": false
}
```
> Note: `ContainerSpec` requires explicit `network_mode` (`bridge`, `host`, `none`, or a custom bridge like `app-net`) and `bind_ip` (e.g. `127.0.0.1`, `0.0.0.0`). In `containers.json`, `"${NETWORK}"`, `"${BIND_IP}"`, and `"${POSTGRES_*}"` placeholders resolve strictly from `Settings` (when omitted in a minimal spec, `DockerManager` injects `Settings.NETWORK` and `Settings.BIND_IP`, plus `Settings.EXTRA_HOSTS` for non-`host`/non-`none` modes). Missing variables on an enabled spec raise `ValueError`.

### 2. Programmatic Lifecycle Control
```python
from src.apps.docker import get_docker_manager

docker = get_docker_manager()
results = docker.ensure_all()            # Start all enabled specs in containers.json
ok = docker.ensure_running("app-redis")  # Ensure a single container is healthy on its host_port
state = docker.get_status("app-redis")   # Inspect ContainerState (status, port_open, is_running)
docker.stop_container("app-redis")       # Stop a specific container
```

### 3. Verification
```bash
PYTHONPATH=. pytest tests/apps/docker/test_docker_container.py tests/apps/docker/test_docker_manager.py -v
```

## Contracts & Invariants

1. **Pure Universal Neutrality:** `src/apps/docker` contains no hardcoded references to any specific application or container name.
2. **Configuration-Driven:** All sidecar definitions are supplied declaratively via `containers.json`.
3. **Fail-Fast Boundary Defense:** Unknown specs return `False` immediately; malformed specs fail Pydantic validation at boot.
4. **Port Health Invariant:** A container is not marked healthy until its listening TCP port actively accepts connections.
5. **Zero Docstrings / Inline Comments in Code:** Codebase adheres strictly to self-describing type hints and token-efficient clean code standards.
