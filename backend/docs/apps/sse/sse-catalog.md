# SSE Control Plane Catalog (`src/apps/sse/` SSOT)

> **Status:** Draft v2 (Revised — Standalone Frontend Live Event Plane, Always Redis-Backed, Zero Local Bypass)  
> **Scope:** Independent System-Level Frontend Event Streaming Subsystem (`src/apps/sse/`, `src/config/apps/sse.py`, `env/.sse.example`)  
> **Lifecycle Diagram:** [`sse.mdx.md`](./sse.mdx.md)  
> **Companion Payload Spec:** [`sse-payload.mdx.md`](./sse-payload.mdx.md)  
> **Pub/Sub Transport:** [`../redis/redis-catalog.md`](../redis/redis-catalog.md)

---

## ১. আর্কিটেকচারাল অবস্থান (Independent Frontend Live Plane)

`SseManager` হলো স্কেলফোল্ডের ভেতরে **সম্পূর্ণ স্বতন্ত্র একটি সাবজেক্ট** — এর একমাত্র দায়িত্ব যেকোনো `DOMAIN` বা `APP` সোর্স থেকে আসা লাইভ ইভেন্ট যেকোনো `channel="..."`-এর মাধ্যমে ফ্রন্টএন্ডে স্ট্রিম করা:

1. **Plane Isolation:**
   - **Execution & Resource Plane** (`Pub/Sub / Queue → RedisManager → JobManager ↔ SystemManager`) জব এক্সিকিউশন, রিসোর্স বণ্টন ও ক্যান্সেলেশন পরিচালনা করে।
   - **Frontend Live Event Plane** (`SseManager`) সম্পূর্ণ আলাদাভাবে ফ্রন্টএন্ডের জন্য রিয়াল-টাইম `text/event-stream` চ্যানেল পরিচালনা করে। `JobManager` এর ভেতর শুধু আরেকজন সাধারণ পাবলিশার (`channel="jobs"`) — ঠিক যেভাবে `governance` (`channel="governance"`), `system` (`channel="system"`), বা যেকোনো প্রজেক্টের ডোমেইন (`channel="<domain>"`) পাবলিশ করে।
2. **Single Transport Path (No Split-Brain Fallback):**
   - প্রোডাকশনে `SseChannelBroker` সর্বদা `RedisManager` Pub/Sub দিয়ে পাবলিশ ও সাবস্ক্রাইব করে — কোনো "Redis না থাকলে লোকাল ডিসপ্যাচ" বাইপাস নেই।
   - ইউনিট টেস্টের জন্য `SseManager(redis_client=...)` কনস্ট্রাক্টর ইনজেকশনে `SseRedisClient` Protocol-কম্প্যাটিবল ইন-মেমোরি Pub/Sub টেস্ট ডাবল পাস করা যাবে।
3. **Production Stability Guarantees:**
   - গ্লোবাল কানেকশন ক্যাপ (`SSE_MAX_CONNECTIONS`) → ওভারফ্লো হলে `RateLimitError` (`429`, `retry_after=5`)।
   - প্রতি সাবস্ক্রাইবারে বাউন্ডেড `asyncio.Queue(maxsize=SSE_QUEUE_MAXSIZE)` → স্লো ক্লায়েন্টে ড্রপ-ওল্ডেস্ট ব্যাকপ্রেশার।
   - `sse-starlette` (`EventSourceResponse` + `JSONServerSentEvent`) + অ্যান্টি-বাফারিং হেডার (`Cache-Control: no-cache`, `X-Accel-Buffering: no`)।
   - লাস্ট সাবস্ক্রাইবার বের হলে চ্যানেলের Redis লিসেনার অটো ক্যান্সেল হয় (জিরো জম্বি টাস্ক)।
   - গ্রেসফুল শাটডাউন: `SseManager.stop()` প্রতিটি স্ট্রিমে `event: shutdown` পাঠিয়ে ক্লিনলি বন্ধ করে।

---

## ২. প্রস্তাবিত ফাইল ট্রি (Modular Internal Machinery)

```text
backend/
├── env/
│   ├── .sse.example                   # Canonical template (Graft-Safe)
│   └── .sse                           # Local active config (gitignored, auto-seeded)
└── src/
    ├── config/
    │   └── apps/
    │       └── sse.py                 # SseSettings (auto-discovered by settings.py)
    └── apps/
        ├── __init__.py                # Exports SseManager, get_sse_manager
        └── sse/
            ├── __init__.py            # PEP 562 lazy public exports
            ├── manager.py             # SseManager facade + get_sse_manager()
            ├── sse.mdx.md             # Module DOX profile
            ├── schema/
            │   ├── __init__.py
            │   └── models.py          # SseSourceSpec, SseEnvelope, SseStats (Pydantic v2)
            └── helpers/               # Private internal machinery (never imported outside apps/sse)
                ├── __init__.py
                └── broker.py          # SseRedisClient Protocol, SseSubscriber, SseChannelBroker
```

---

## ৩. কনফিগারেশন ও Env কন্ট্রোল প্যানেল (`env/.sse.example` + `src/config/apps/sse.py`)

| Env ভ্যারিয়েবল | `SseSettings` ফিল্ড | Type | ডিফল্ট | রেঞ্জ / ইনভ্যারিয়েন্ট |
| :--- | :--- | :--- | :--- | :--- |
| `SSE_PING_INTERVAL_SEC` | `SSE_PING_INTERVAL_SEC` | `int` | `15` | `ge=1, le=300` (কীপ-অ্যালাইভ পিং ইন্টারভাল) |
| `SSE_SEND_TIMEOUT_SEC` | `SSE_SEND_TIMEOUT_SEC` | `float` | `30.0` | `ge=1.0, le=300.0` (ডেড ক্লায়েন্ট সেন্ড টাইমআউট) |
| `SSE_MAX_CONNECTIONS` | `SSE_MAX_CONNECTIONS` | `int` | `200` | `ge=1, le=10000` (ম্যাক্স কনকারেন্ট SSE কানেকশন) |
| `SSE_QUEUE_MAXSIZE` | `SSE_QUEUE_MAXSIZE` | `int` | `128` | `ge=8, le=4096` (প্রতি সাবস্ক্রাইবারে ব্যাকপ্রেশার কিউ) |
| `SSE_SHUTDOWN_GRACE_SEC` | `SSE_SHUTDOWN_GRACE_SEC` | `float` | `3.0` | `ge=0.1, le=30.0` (শাটডাউন গ্রেস পিরিয়ড) |
| `SSE_REDIS_PREFIX` | `SSE_REDIS_PREFIX` | `str` | `"sse"` | `pattern=r"^[a-z][a-z0-9_-]{0,31}$"` (Redis Pub/Sub চ্যানেল প্রিফিক্স) |

---

## ৪. পাবলিক API ক্যাটালগ (`SseManager`)

| # | মেথড | সিগনেচার | কাজ ও ইনভ্যারিয়েন্ট |
| :---: | :--- | :--- | :--- |
| ১ | **`start()`** | `async def start(self) -> None` | ব্রোকার রিসেট করে `_running = True` মার্ক করে। |
| ২ | **`stop()`** | `async def stop(self) -> None` | সব `anyio.Event` শাটডাউন সিগন্যাল করে, সব সাবস্ক্রাইবারে `None` সেন্টিনেল পাঠায়, সব Redis লিসেনার ক্যান্সেল করে। |
| ৩ | **`register_source(channel, spec)`** | `def register_source(self, channel: str, spec: SseSourceSpec) -> SseSourceSpec` | যেকোনো `channel` (ডোমেইন বা অ্যাপ)-এ `SseSourceSpec` রেজিস্টার করে। |
| ৪ | **`unregister_source(channel, source_name)`** | `def unregister_source(self, channel: str, source_name: str) -> bool` | রেজিস্টার্ড সোর্স রিমুভ করে। |
| ৫ | **`list_sources(channel=None)`** | `def list_sources(self, channel: Optional[str] = None) -> dict[str, list[SseSourceSpec]]` | নির্দিষ্ট চ্যানেল বা সব চ্যানেলের ডিসকভারি তালিকা। |
| ৬ | **`publish(...)`** | `async def publish(self, channel, source, event_type, entity_id="", scope="", meta=None) -> SseEnvelope` | চ্যানেল ও সোর্স ভ্যালিডেট করে `SseEnvelope` তৈরি ও Redis Pub/Sub দিয়ে সব ওয়ার্কারে ফ্যানআউট করে। |
| ৭ | **`create_response(...)`** | `def create_response(self, request: Request, channel: str, sources=None, scope="") -> EventSourceResponse` | ফ্রন্টএন্ডের জন্য `EventSourceResponse` রিটার্ন করে (`connected` → `<source>.<event_type>` → `shutdown`)। |
| ৮ | **`stats()`** | `def stats(self) -> SseStats` | `running`, `active_connections`, `max_connections`, `channels`, `sources` রিটার্ন করে। |
| ৯ | **`get_instance()` / `reset_instance()`** | `@classmethod` | থ্রেড-সেফ সিঙ্গলটন অ্যাক্সেস ও টেস্ট রিসেট। |

---

## ৫. যেকোনো ডোমেইন / অ্যাপ কীভাবে `SseManager` ব্যবহার করবে

`SseManager` নিজে কোনো চ্যানেল হার্ডকোড করবে না — যেকোনো ডোমেইন বা অ্যাপ ৩ ধাপে যুক্ত হবে:

1. **Register (`channel="..."`):**
   ```python
   sse = get_sse_manager()
   sse.register_source("governance", SseSourceSpec(name="audit", description="...", event_types=["recorded"]))
   # অথবা jobs অ্যাপের জন্য:
   sse.register_source("jobs", SseSourceSpec(name="lifecycle", description="...", event_types=["queued", "processing", "complete", "canceled", "failed"]))
   sse.register_source("jobs", SseSourceSpec(name="progress", description="...", event_types=["updated"]))
   ```
2. **Publish:**
   ```python
   await sse.publish("jobs", "lifecycle", "canceled", entity_id=job_id, scope=job_id, meta={"reason": reason})
   ```
3. **Stream to Frontend (Router):**
   ```python
   return get_sse_manager().create_response(request, "jobs", sources=sources, scope=job_id)
   ```

---

## ৬. ইচ্ছাকৃতভাবে বাদ দেওয়া জিনিস (Scope & Safety Guards)

1. **No Local Fallback Bypass:** `if self.redis_backed ... else _dispatch_local()` ব্রাঞ্চ থাকবে না — Redis সর্বদা একমাত্র Pub/Sub ব্যাকবোন।
2. **No Hardcoded Domain Channels Inside `src/apps/sse/`:** `"governance"`, `"jobs"`, `"vidula"` ইত্যাদি `src/apps/sse/`-এর ভেতরে থাকবে না।
3. **No Raw Hand-Rolled SSE Generators:** সর্বদা `sse-starlette`-এর `EventSourceResponse` + `JSONServerSentEvent`।
4. **No Auth Hardcoding Inside `SseManager`:** অথেন্টিকেশন ও ইউজার/প্রজেক্ট স্কোপ যাচাই কলকারী রাউটার বা সার্ভিস লেয়ারে হবে।
