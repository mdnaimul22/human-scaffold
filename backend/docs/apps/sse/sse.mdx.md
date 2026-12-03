# sse.Lifecycle and Data Relation

> **Status:** Draft v2 (Revised — Standalone Frontend Live Event Plane, Always Redis-Backed, Zero Local Bypass)  
> **Companion Catalog:** [`sse-catalog.md`](./sse-catalog.md)  
> **Companion Payload Contracts:** [`sse-payload.mdx.md`](./sse-payload.mdx.md)  
> **Pub/Sub Transport Backbone:** [`../redis/redis.mdx.md`](../redis/redis.mdx.md)

```text
BOOT: main.py (_startup_apps)
     |
     v
1. RedisManager.start()          (mandatory always-on Redis Pub/Sub backbone)
     |
     v
2. SseManager.start()            (standalone frontend live event streaming plane)
     |
     v
3. ANY DOMAIN / APP REGISTERS ITS OWN CHANNELS & SOURCES
   SseManager.register_source(channel="<any-channel>", spec=SseSourceSpec(...))
   Examples:
     - channel="jobs"        -> sources=["lifecycle", "progress"]
     - channel="governance"  -> sources=["audit", "tasks", "agents", "projects"]
     - channel="system"      -> sources=["telemetry", "alerts"]
     - channel="<domain>"    -> sources=[...]
     |
     +=====================================================================+
     |                                                                     |
     v (PUBLISH PATH — ANY WORKER / APP / DOMAIN)     v (SUBSCRIBE PATH)   |
PRODUCER CALLS                                    FRONTEND CONNECTS        |
SseManager.publish(                               GET /api/v1/.../events   |
  channel, source, event_type,                    ?sources=a,b&scope=x     |
  entity_id, scope, meta)                                                  |
     |                                                     |               |
     v                                                     v               |
Validate channel & registered source              Validate channel,        |
Build SseEnvelope (id, ts, ...)                   sources, capacity cap    |
     |                                            (else RateLimitError)    |
     v                                                     |               |
SseChannelBroker.publish(envelope)                         v               |
     |                                            Create SseSubscriber     |
     v (SINGLE TRANSPORT — NO LOCAL BYPASS)       (bounded Queue maxsize)  |
RedisManager.publish(                                      |               |
  "<sse_prefix>:<channel>",                                v               |
  envelope.model_dump_json()                      Register in _channels    |
)                                                 &_ensure_listener(ch)    |
     |                                            (1 Redis Pub/Sub task    |
     v (CROSS-WORKER FANOUT)                       shared by all local     |
ALL WORKERS' _redis_listener(ch)                   subs on that channel)   |
receive JSON -> SseEnvelope.model_validate_json()          |               |
     |                                                     v               |
     +----------------> _dispatch_local(envelope) <--------+               |
                              |                   Yield "connected"        |
                              v                   JSONServerSentEvent      |
                         sub.matches(envelope)?                            |
                         (source filter + scope filter)                    |
                              |                                            |
                         +----+----+                                       |
                         |         |                                       |
                        YES        NO (skip)                               |
                         |                                                 |
                         v                                                 |
                    _enqueue(sub, envelope)                                |
                    (if Queue full: drop oldest -> put newest)             |
                         |                                                 |
                         v                                                 |
                    EventSourceResponse yields:                            |
                    id: <envelope.id>                                      |
                    event: <source>.<event_type>                           |
                    data: <SseEnvelope JSON>                               |
                    (plus periodic SSE ping every SSE_PING_INTERVAL_SEC)   |
                         |                                                 |
                         +---- CLIENT DISCONNECTS?                         |
                         |         |                                       |
                         |         v                                       |
                         |    broker.unsubscribe(sub)                      |
                         |    (if last subscriber on channel:              |
                         |     cancel _redis_listener(ch) -> unsubscribe)  |
                         |                                                 |
                         v                                                 |
SHUTDOWN: main.py (_shutdown_apps — BEFORE RedisManager.stop())            |
     |                                                                     |
     v                                                                     |
SseManager.stop()                                                          |
     |                                                                     |
     +----> Signal all anyio.Event shutdown_events                         |
     +----> Enqueue None sentinel to all active SseSubscribers             |
     +----> Clients receive event="shutdown" (reason="server_shutdown")    |
     +----> Cancel & await all Redis _listeners                            |
     +----> Stream generators exit -> unsubscribe cleanly                  |
     |                                                                     |
     v                                                                     |
RedisManager.stop() (pool closes AFTER all SSE Pub/Sub listeners exit)     |
     +=====================================================================+
```
