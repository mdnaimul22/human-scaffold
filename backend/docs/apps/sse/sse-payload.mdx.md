# SSE Control Plane — Canonical Schemas, Wire Frames & Payload Contracts

> **Status:** Draft v2 (Revised — Standalone Frontend Live Event Plane, Always Redis-Backed)  
> **Companion Catalog:** [`sse-catalog.md`](./sse-catalog.md)  
> **Lifecycle Diagram:** [`sse.mdx.md`](./sse.mdx.md)  
> **Schema Standard:** Pydantic v2 (`ConfigDict(extra="forbid")`, strict types, zero `Any`, fail-fast)

---

## ১. কমন ভ্যালিডেশন কনস্ট্যান্ট ও ইনভ্যারিয়েন্ট

- **`_NAME_PATTERN`:** `^[a-z][a-z0-9_-]{0,63}$` (চ্যানেল ও সোর্স নামের জন্য বাধ্যতামূলক)।
- **`_SSE_HEADERS`:** `{"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}`।
- **`SseEnvelope.meta` Type Guard:** `dict[str, str | int | float | bool]` — কোনো নেস্টেড `Any` অনুমোদিত নয়।
- **Event Naming Wire Convention:**
  - সিস্টেম কন্ট্রোল ফ্রেম: `connected`, `shutdown`
  - যেকোনো ডোমেইন/অ্যাপ ইভেন্ট ফ্রেম: `<source>.<event_type>` (যেমন `lifecycle.canceled`, `progress.updated`, `audit.recorded`, `tasks.updated`)।
- **Scope Matching Rule (`SseSubscriber.matches`):**
  - সাবস্ক্রাইবারে `sources` খালি হলে চ্যানেলের সব সোর্স যাবে; দেওয়া থাকলে কেবল লিস্টেড সোর্সগুলোই যাবে।
  - সাবস্ক্রাইবারে `scope` সেট থাকলে এবং এনভেলপে `scope` নন-এম্পটি হলে কেবল `envelope.scope == sub.scope` ম্যাচ করলেই ডেলিভার হবে।

---

## ২. Pydantic v2 স্কিমা কন্ট্র্যাক্ট (`src/apps/sse/schema/models.py`)

### 2.1 `SseSourceSpec`

```python
_NAME_PATTERN = r"^[a-z][a-z0-9_-]{0,63}$"


class SseSourceSpec(BaseModel):
    name: str = Field(..., pattern=_NAME_PATTERN)
    description: str = Field(..., min_length=1, max_length=256)
    event_types: list[str] = Field(default_factory=list)

    model_config = ConfigDict(extra="forbid")
```

### 2.2 `SseEnvelope`

```python
class SseEnvelope(BaseModel):
    id: str = Field(..., min_length=1, max_length=64)
    channel: str = Field(..., pattern=_NAME_PATTERN)
    source: str = Field(..., pattern=_NAME_PATTERN)
    event_type: str = Field(..., min_length=1, max_length=64)
    entity_id: str = Field(default="")
    scope: str = Field(default="")
    ts: str = Field(..., min_length=1)
    meta: dict[str, str | int | float | bool] = Field(default_factory=dict)

    model_config = ConfigDict(extra="forbid")
```

### 2.3 `SseStats`

```python
class SseStats(BaseModel):
    running: bool
    active_connections: int = Field(ge=0)
    max_connections: int = Field(ge=1)
    channels: dict[str, int]
    sources: dict[str, list[str]]

    model_config = ConfigDict(extra="forbid")
```

**Example JSON (`SseStats`):**

```json
{
  "running": true,
  "active_connections": 4,
  "max_connections": 200,
  "channels": {
    "jobs": 2,
    "governance": 2
  },
  "sources": {
    "governance": ["agents", "audit", "projects", "tasks"],
    "jobs": ["lifecycle", "progress"]
  }
}
```

---

## ৩. `SseSettings` স্কিমা (`src/config/apps/sse.py`)

```python
class SseSettings(BaseSettings):
    SSE_PING_INTERVAL_SEC: int = Field(default=15, ge=1, le=300, validation_alias="SSE_PING_INTERVAL_SEC")
    SSE_SEND_TIMEOUT_SEC: float = Field(default=30.0, ge=1.0, le=300.0, validation_alias="SSE_SEND_TIMEOUT_SEC")
    SSE_MAX_CONNECTIONS: int = Field(default=200, ge=1, le=10000, validation_alias="SSE_MAX_CONNECTIONS")
    SSE_QUEUE_MAXSIZE: int = Field(default=128, ge=8, le=4096, validation_alias="SSE_QUEUE_MAXSIZE")
    SSE_SHUTDOWN_GRACE_SEC: float = Field(default=3.0, ge=0.1, le=30.0, validation_alias="SSE_SHUTDOWN_GRACE_SEC")
    SSE_REDIS_PREFIX: str = Field(default="sse", pattern=r"^[a-z][a-z0-9_-]{0,31}$", validation_alias="SSE_REDIS_PREFIX")
```

**Canonical `backend/env/.sse.example`:**

```ini
SSE_PING_INTERVAL_SEC=15
SSE_SEND_TIMEOUT_SEC=30.0
SSE_MAX_CONNECTIONS=200
SSE_QUEUE_MAXSIZE=128
SSE_SHUTDOWN_GRACE_SEC=3.0
SSE_REDIS_PREFIX=sse
```

---

## ৪. `SseRedisClient` Protocol (`src/apps/sse/helpers/broker.py`)

```python
class SseRedisClient(Protocol):
    async def publish(self, channel: str, message: str) -> int: ...

    def subscribe(self, channel: str) -> AsyncGenerator[str, None]: ...
```

- ডিফল্ট ট্রান্সপোর্ট: `from src.apps.redis import get_redis_manager`।
- কনস্ট্রাক্টর ইনজেকশন (`SseManager(redis_client=...)`) কেবল টেস্ট বা কাস্টম Pub/Sub অ্যাডাপ্টারের জন্য।

---

## ৫. HTTP SSE Wire-Frame Simulation

**Request:**

```http
GET /api/v1/<domain>/events?sources=lifecycle,progress&scope=job_9a7c21 HTTP/1.1
Accept: text/event-stream
```

**Response Headers:**

```http
HTTP/1.1 200 OK
Content-Type: text/event-stream; charset=utf-8
Cache-Control: no-cache
X-Accel-Buffering: no
```

**Frame 1 — Handshake (`connected`):**

```text
event: connected
data: {"channel": "jobs", "sources": ["lifecycle", "progress"], "scope": "job_9a7c21", "ts": "2026-12-03T14:40:00+00:00"}

```

**Frame 2 — Progress Event (`progress.updated`):**

```text
id: 1796304200123-a1b2c3d4
event: progress.updated
data: {"id": "1796304200123-a1b2c3d4", "channel": "jobs", "source": "progress", "event_type": "updated", "entity_id": "job_9a7c21", "scope": "job_9a7c21", "ts": "2026-12-03T14:40:02+00:00", "meta": {"progress": 45, "status": "processing"}}

```

**Frame 3 — User Cancellation Event (`lifecycle.canceled`):**

```text
id: 1796304200999-e5f6a7b8
event: lifecycle.canceled
data: {"id": "1796304200999-e5f6a7b8", "channel": "jobs", "source": "lifecycle", "event_type": "canceled", "entity_id": "job_9a7c21", "scope": "job_9a7c21", "ts": "2026-12-03T14:40:05+00:00", "meta": {"reason": "user_requested", "status": "canceled"}}

```

**Frame 4 — Graceful Shutdown (`shutdown`):**

```text
event: shutdown
data: {"channel": "jobs", "reason": "server_shutdown", "ts": "2026-12-03T14:50:00+00:00"}

```

---

## ৬. Fail-Fast Error Matrix

| অপারেশন | শর্ত | এক্সেপশন / HTTP স্ট্যাটাস |
| :--- | :--- | :--- |
| `register_source` / `publish` / `create_response` | অবৈধ চ্যানেল নাম | `ValidationError` (`422`) |
| `publish` | চ্যানেলে সোর্স রেজিস্টার্ড আছে কিন্তু `source` অজানা | `ValidationError` (`422`) |
| `publish` | Redis Pub/Sub আনরিচেবল | `ExternalServiceError("Redis", ...)` (**Fail-Fast**) |
| `create_response` | `sources`-এ অজানা সোর্স নাম | `ValidationError` (`422`) |
| `create_response` / `broker.subscribe` | `active_connections >= SSE_MAX_CONNECTIONS` | `RateLimitError` (`429`, `Retry-After: 5`) |
| `_redis_listener` | করাপ্ট JSON ফ্রেম | ওয়ার্নিং লগ করে শুধু ওই ফ্রেম ড্রপ, লিসেনার সচল থাকবে |
| `SseSubscriber` কিউ | `sub.queue.full()` | পুরনো এনভেলপ ড্রপ করে নতুন এনভেলপ এনকিউ (ব্যাকপ্রেশার) |
