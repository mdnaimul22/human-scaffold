# redis.py DOX

> *`src/apps/redis/` acts as the mandatory always-on "Async Redis State, Queue, Atomic Lua, and Pub/Sub Control Plane":*
> *It provides an event-loop-aware `BlockingConnectionPool`, multi-project key/channel namespace isolation (`REDIS_KEY_PREFIX`), compiled Lua scripts, and zero-busy-sleep Pub/Sub streaming for both the Execution Plane (`Redis -> JobManager <-> SystemManager`) and the Frontend Live Event Plane (`SseManager`).*

## Purpose

- Own the mandatory system-level async Redis infrastructure with fail-fast startup (`ExternalServiceError`) and zero silent fallback bypasses.
- Manage event-loop-bound `BlockingConnectionPool` connections with credential-sanitized logging and health/stats telemetry (`RedisHealth`, `RedisStats`).
- Provide domain-agnostic key-value, JSON, non-blocking `SCAN` pattern deletion, list queue primitives (`lpush`, `rpop`, `llen`), compiled Lua execution (`eval_int_list`, `acquire_dedup`, `release_dedup`), and async Pub/Sub (`publish`, `subscribe`, `psubscribe`).
- Isolate keys and channels cleanly per grafted project via `REDIS_KEY_PREFIX`.

## Ownership

- `src/apps/redis/manager.py` owns the public facade (`RedisManager`, `get_redis_manager`).
- `src/apps/redis/helpers/` owns private internal machinery (`pool.py`, `scripts.py`, `pubsub.py`).
- `src/apps/redis/schema/models.py` owns Pydantic v2 contracts (`RedisStats`, `RedisHealth`).
- `src/apps/redis/__init__.py` owns PEP 562 lazy public exports.
- `src/config/apps/redis.py` owns `RedisSettings` loaded from `env/.redis`.

## Runtime Contracts

- Always-on infrastructure: `RedisManager.start()` retries `PING` up to 3 times with 0.5s backoff and fails fast with `ExternalServiceError("Redis", ...)` on failure.
- No silent fallback: runtime operations raise `ExternalServiceError("Redis", ...)` when Redis is unreachable; unit tests inject a mock/fake client explicitly.
- Shutdown ordering: `SseManager.stop()` and `JobManager.shutdown()` MUST complete before `RedisManager.stop()`.
- Never import `src/apps/redis/helpers/*` outside `src/apps/redis/`; always import public interfaces from `src.apps.redis` or `src.apps`.
