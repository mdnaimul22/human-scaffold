# tunnel.py DOX

> *`src/apps/tunnel/` acts as the "Autonomous Public Ingress & Zero-Config Tunnel Control Plane":*
> *It exposes the local backend (`API_HOST:API_PORT`) to the internet via pluggable providers (`cloudflared` or `tailscale`) with automatic CLI installation, health monitoring, crash-restart supervision, and hot-reload reconfiguration from `env/.tunnel`.*

## Purpose

- Own the `src/apps/tunnel` reverse-tunnel lifecycle and public URL provisioning plane.
- Support pluggable tunnel backends (`cloudflared` quick/named token tunnels and `tailscale` Funnel/Serve HTTPS).
- Automatically sync the discovered public origin into `Settings.PUBLIC_URL` / CORS / OAuth redirect state and persist active state to `data/apps/tunnel/state.json`.
- Hot-reload configuration changes from `env/.tunnel` via `EnvHotReloader` without manual server restarts.

## Ownership

- `src/apps/tunnel/manager.py` owns the public facade (`TunnelManager`, `get_tunnel_manager`).
- `src/apps/tunnel/providers/` owns provider adapters (`cloudflared`, `tailscale`, `create_provider`).
- `src/apps/tunnel/helpers/` owns process & URL parsing helpers.
- `src/apps/tunnel/schema/` owns Pydantic v2 models (`TunnelStatus`, `TunnelState`, `TunnelProvider`, `TunnelEvent`).
- `src/config/apps/tunnel.py` owns `TunnelSettings` loaded from `env/.tunnel`.

## Runtime Contracts

- **Singleton Pattern:** Access via `TunnelManager()` or `get_tunnel_manager()`.
- **Fail-Safe Disablement:** When `TUNNEL_MANAGER=false` (or `TUNNEL=false`), `start_async()` is a clean no-op and returns `None`.
- **Single-Operation Lock:** Per-event-loop `asyncio.Lock` prevents overlapping start/stop/restart races.

## Usage Instructions

### 1. Configuration (`env/.tunnel`)
Enable in `env/.tunnel`:
```dotenv
TUNNEL_MANAGER=true
TUNNEL=true
TUNNEL_PROVIDER=cloudflared   # or tailscale
TUNNEL_TARGET_HOST=127.0.0.1
TUNNEL_TARGET_PORT=0          # 0 = automatically uses Settings.API_PORT
TUNNEL_CLOUDFLARE_TOKEN=      # optional named tunnel token; empty = quick trycloudflare URL
TUNNEL_CLOUDFLARE_HOSTNAME=
TUNNEL_TAILSCALE_AUTHKEY=
TUNNEL_TAILSCALE_HTTPS_PORT=443
```

### 2. Programmatic Control
`main.py` calls `await get_tunnel_manager().start_async()` on startup and `await get_tunnel_manager().stop_async()` on shutdown. You can also control or inspect it directly:

```python
from src.apps.tunnel import get_tunnel_manager

tm = get_tunnel_manager()
public_url = await tm.activate_async(provider="cloudflared", port=7250)
status = tm.get_status()            # TunnelStatus(state, public_url, provider, ...)
active_origin = tm.get_active_origin()
await tm.deactivate_async()
```

## Verification
```bash
PYTHONPATH=. pytest tests/apps/tunnel/ -v
```
