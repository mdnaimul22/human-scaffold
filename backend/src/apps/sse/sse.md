# sse.py DOX

> *`src/apps/sse/` acts as the standalone "Frontend Live Event Streaming Plane":*
> *It provides channel- and source-governed Server-Sent Events (`EventSourceResponse`) backed exclusively by `RedisManager` Pub/Sub for cross-worker fanout, bounded subscriber backpressure, connection caps, and graceful shutdown frames.*

## Purpose

- Serve real-time `text/event-stream` feeds to frontend clients for any `DOMAIN` or `APP` producer on any `channel="..."`.
- Enforce strict channel/source validation (`SseSourceSpec`, `SseEnvelope`), scope filtering, global connection caps (`SSE_MAX_CONNECTIONS`), and drop-oldest bounded queues (`SSE_QUEUE_MAXSIZE`).
- Route all event fanout through `RedisManager` Pub/Sub (`SseRedisClient` Protocol) with zero split-brain local fallback bypass.
- Cleanly cancel per-channel Redis listeners on last subscriber disconnect and deliver graceful `shutdown` frames on server exit.

## Ownership

- `src/apps/sse/manager.py` owns the public facade (`SseManager`, `get_sse_manager`).
- `src/apps/sse/helpers/broker.py` owns private broker machinery (`SseChannelBroker`, `SseSubscriber`, `SseRedisClient`).
- `src/apps/sse/schema/models.py` owns Pydantic v2 contracts (`SseSourceSpec`, `SseEnvelope`, `SseStats`).
- `src/apps/sse/__init__.py` owns PEP 562 lazy public exports.
- `src/config/apps/sse.py` owns `SseSettings` loaded from `env/.sse`.

## Runtime Contracts

- Startup order: `RedisManager.start()` MUST run before `SseManager.start()`.
- Shutdown order: `SseManager.stop()` MUST run before `RedisManager.stop()`.
- Zero domain hardcoding: no project-specific channels or sources live inside `src/apps/sse/`.
- Never import `src/apps/sse/helpers/*` outside `src/apps/sse/`; always import public interfaces from `src.apps.sse` or `src.apps`.

## Public API & Usage Instructions

### 1. Declare Channels (`data/apps/sse/channels.json`)
`SseManager.start()` automatically loads declarative channels from `Settings.SSE_CHANNELS_FILE` (`data/apps/sse/channels.json`):

```json
{
  "channels": [
    {
      "channel": "reports",
      "public": false,
      "sources": [
        { "name": "status", "description": "Report progress", "event_types": ["started", "completed", "failed"] }
      ]
    }
  ]
}
```

### 2. Custom Guards, Snapshots & Publishing (`EventStreamService`)
```python
from src.apps.sse import SseSourceSpec, SseSnapshot, get_sse_manager
from src.services.apps.sse import get_sse_service

sse_svc = get_sse_service()

# Optional programmatic registration with custom auth guard
sse_svc.register_channel(
    "reports",
    [SseSourceSpec(name="status", description="Report updates", event_types=["started", "completed"])],
    public=False,
    guard=my_custom_guard,
)

# Publish from any API route or background worker.py (fans out via Redis Pub/Sub)
await sse_svc.emit(
    "reports",
    "status",
    "completed",
    entity_id="rep_123",
    scope="rep_123",
    payload={"report_id": "rep_123", "status": "complete"},
)
```

### 3. Built-in Endpoints (`src/routers/apps/sse.py`) & Client Subscription
- `GET /api/v1/events/channels` — list registered channels/sources
- `GET /api/v1/events/{channel}/sources` — list sources for one channel
- `GET /api/v1/events/{channel}/stream?scope=...&sources=...&token=<jwt>` — open `text/event-stream` (supports `Authorization: Bearer`, `access_token` cookie, or `?token=`)
- `GET /api/v1/events/stats` — admin-only active subscriber stats

### 4. Configuration (`env/.sse`)
- `SSE_PING_INTERVAL_SEC`, `SSE_SEND_TIMEOUT_SEC`, `SSE_MAX_CONNECTIONS`, `SSE_QUEUE_MAXSIZE`, `SSE_SHUTDOWN_GRACE_SEC`, `SSE_REDIS_PREFIX`, `SSE_CHANNELS_FILE`

## Verification
```bash
PYTHONPATH=. pytest tests/apps/sse/ tests/routers/test_sse_router.py -v
```
