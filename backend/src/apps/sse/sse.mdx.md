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
