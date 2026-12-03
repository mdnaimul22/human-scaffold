# redis.Lifecycle and Data Relation

> **Status:** Draft v2 (Revised — Always-On, Zero Fallback Bypass)  
> **Companion Catalog:** [`redis-catalog.md`](./redis-catalog.md)  
> **Companion Payload Contracts:** [`redis-payload.mdx.md`](./redis-payload.mdx.md)  
> **Unified Execution Plane:** [`../jobs/jobs-pipeline.mdx.md`](../jobs/jobs-pipeline.mdx.md)  
> **Standalone Live Event Plane:** [`../sse/sse.mdx.md`](../sse/sse.mdx.md)

```text
BOOT: main.py (_startup_apps)
     |
     v
1. DockerManager.ensure_all()       (ensures redis:7-alpine sidecar is running)
     |
     v
2. CONFIG LOADED (env/.redis -> src/config/apps/redis.py -> Settings)
     |
     v
3. RedisManager.start()             (ALWAYS-ON: mandatory infrastructure, zero bypass)
     |
     v
   RedisPool.ensure_client()        (Event-loop bound BlockingConnectionPool)
     |
     v
   PING RETRY (max 3 attempts, 0.5s backoff)
     |
   +-+-------------------------+
   |                           |
SUCCESS                     FAILED (after 3 attempts)
   |                           |
   v                           v
CONNECTED                   POOL DISCONNECTED + RESET
(_ready=True)               raise ExternalServiceError (FAIL-FAST — NO FALLBACK)
   |
   +========================================================================+
   |                                                                        |
   v (PLANE 1: EXECUTION & RESOURCE PIPELINE)      v (PLANE 2: LIVE EVENTS) |
   REDIS -> JOB_MANAGER <-> SYSTEM_MANAGER         SSE_MANAGER (STANDALONE) |
   |                                               |                        |
   +-- Priority Queues / Streams                   +-- Pub/Sub Channel      |
   |   (jobs:stream:{premium,registered,guest})    |   Fanout for ANY       |
   +-- Atomic Dedup Locks (Lua)                    |   channel="..."        |
   |   (job:dedup:{hash})                          |   (governance, jobs,   |
   +-- Canonical Job State                         |    system, <domain>)   |
   |   (job:state:{job_id})                        |                        |
   +-- Cross-Worker Cancel Signal                  +-- Zero local bypass    |
   |   (key: job:cancel:{job_id}                   |                        |
   |    pubsub: jobs:cancel)                       |                        |
   +========================================================================+
                                   |
                                   v
SHUTDOWN: main.py (_shutdown_apps — STRICT REVERSE ORDER)
     |
     v
1. SseManager.stop()        (sends shutdown frame & cancels all Pub/Sub listeners FIRST)
2. JobManager.shutdown()    (cancels active jobs, releases SystemManager permits & Redis locks)
3. RedisManager.stop()
     |
     +----> Clear compiled AsyncScript cache
     +----> Close aioredis.Redis client (aclose)
     +----> Disconnect BlockingConnectionPool
     +----> Mark _ready=False
```

---

## Event-Loop Rebinding Flow (Multi-Loop / Test Safety)

```text
Caller invokes Redis operation on loop L2
     |
     v
RedisPool.require_client()
     |
     +---> _client is active AND _loop is L2 ---> Return cached _client
     |
     +---> _client is None OR _loop is not L2
                |
                v
           Clear _scripts cache (bound to old loop)
           Bind _loop = L2
           Build fresh BlockingConnectionPool + aioredis.Redis
                |
                v
           Return loop-safe _client
```

---

## Multi-Project Key & Channel Isolation Flow

```text
Project A (vidula):  REDIS_KEY_PREFIX="vidula"   -> "vidula:job:dedup:abc" | "vidula:sse:jobs"
Project B (gpt-gov): REDIS_KEY_PREFIX="gpt-gov"  -> "gpt-gov:sse:governance"
Project C (default): REDIS_KEY_PREFIX=""         -> "job:dedup:abc"        | "sse:events"
```
