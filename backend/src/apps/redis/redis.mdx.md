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

## Public API & Usage Instructions

### 1. Key-Value, JSON & Pipelined Lists
```python
from src.apps import get_redis_manager

redis = get_redis_manager()
await redis.set_val("session:abc", "1", ex=120)
val = await redis.get("session:abc")
raw_list = await redis.mget("k1", "k2")

await redis.set_json("meta:item1", {"status": "ok"}, ex=300)
doc = await redis.get_json("meta:item1")

# Atomic list append + trim + TTL
await redis.rpush_trim("audit:events", '{"ok":true}', max_len=100, ex=3600)
```

### 2. Redis Streams & Atomic Lua Quotas
```python
# Enqueue & consume with consumer-group ack+delete (keeps XLEN bounded to real backlog)
msg_id = await redis.xadd("jobs:stream:io:registered", {"job_id": "j1"}, maxlen=10000)
await redis.xgroup_create("jobs:stream:io:registered", "scaffold-workers", mkstream=True)
entries = await redis.xreadgroup("scaffold-workers", "worker-1", {"jobs:stream:io:registered": ">"}, count=1, block_ms=500)
await redis.xack_del("jobs:stream:io:registered", "scaffold-workers", msg_id)

# Atomic dedup & concurrency quota
acquired, existing_job = await redis.acquire_dedup("job:dedup:hash123", "j1", ex=600)
await redis.release_dedup("job:dedup:hash123", "j1")
```

### 3. Pub/Sub & Namespace Prefixing
```python
await redis.publish("sse:ch:reports", payload_json)
async with redis.subscribe("sse:ch:reports") as sub:
    ...
```
All keys and channels are automatically prefixed with `Settings.REDIS_KEY_PREFIX` when set (e.g., to isolate tests or multi-tenant deployments).

### 4. Configuration (`env/.redis`)
- `REDIS_URL=redis://127.0.0.1:6379/0`
- `REDIS_MAX_CONNECTIONS`, `REDIS_SOCKET_TIMEOUT`, `REDIS_CONNECT_TIMEOUT`, `REDIS_POOL_TIMEOUT`, `REDIS_KEY_PREFIX`

## Verification
```bash
PYTHONPATH=. pytest tests/apps/redis/ -v
```
