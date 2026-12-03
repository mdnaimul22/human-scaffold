# Redis Control Plane Catalog (`src/apps/redis/` SSOT)

> **Status:** Draft v2 (Revised — Always-On, Zero Fallback Bypass)  
> **Scope:** Mandatory System-Level Async Redis Subsystem (`src/apps/redis/`, `src/config/apps/redis.py`, `env/.redis.example`)  
> **Lifecycle Diagram:** [`redis.mdx.md`](./redis.mdx.md)  
> **Companion Payload Spec:** [`redis-payload.mdx.md`](./redis-payload.mdx.md)

---

## ১. মূল আর্কিটেকচারাল নীতি (Always-On, Single Source of Truth)

1. **Redis কখনো `false` / Disabled হবে না:** Redis হলো `DatabaseManager`-এর মতোই বাধ্যতামূলক কোর ইনফ্রাস্ট্রাকচার। `REDIS_ENABLED` ফ্ল্যাগ দিয়ে সাইলেন্ট লোকাল ফলব্যাক বা বাইপাস চ্যানেল তৈরি করা যাবে না।
2. **Fail-Fast (Tony Hoare Rule):** `RedisManager.start()` ৩ বার `PING` করে ব্যর্থ হলে সরাসরি `ExternalServiceError("Redis", ...)` ছুড়ে বুট আটকে দেবে। রানটাইমেও কোনো সাইলেন্ট `if not client: return (True, value)` বাইপাস থাকবে না।
3. **Test Isolation Without Production Bypass:** ইউনিট টেস্টে লোকাল Redis না থাকলেও `RedisManager` বা ডাউনস্ট্রিম অ্যাপ (`SseManager`, `JobManager`) কনস্ট্রাক্টর ইনজেকশনের মাধ্যমে `Protocol`-কম্প্যাটিবল মক/ইন-মেমোরি টেস্ট ডাবল নেবে — প্রোডাকশন কোডে কোনো ফলব্যাক ব্রাঞ্চ থাকবে না।
4. **দুটো পরিষ্কার প্লেনের কমন ব্যাকবোন:**
   - **Plane 1 (Execution & Resource Pipeline):** `Pub/Sub / Streams → RedisManager → JobManager ↔ SystemManager` (প্রায়োরিটি কিউ, অ্যাটমিক ডিডুপ, জব স্টেট, এবং ক্রস-ওয়ার্কার ক্যান্সেল সিগন্যাল)।
   - **Plane 2 (Frontend Live Events):** `SseManager` (যেকোনো `channel="..."`-এর জন্য স্বাধীন লাইভ স্ট্রিমিং প্লেন, যার একক ট্রান্সপোর্ট হলো `RedisManager` Pub/Sub)।
5. **No Legacy `src/helpers/redis_client.py`:** `src/helpers/` কেবল পিওর সিঙ্ক ইউটিলিটির জন্য; `src/helpers/redis_client.py` সম্পূর্ণ ডিলিট হয়ে `src/apps/redis/`-এ উঠবে।

---

## ২. প্রস্তাবিত ফাইল ট্রি (Modular Internal Machinery)

```text
backend/
├── env/
│   ├── .redis.example                 # Canonical template (Graft-Safe)
│   └── .redis                         # Local active config (gitignored, auto-seeded)
└── src/
    ├── config/
    │   └── apps/
    │       └── redis.py               # RedisSettings (auto-discovered by settings.py)
    └── apps/
        ├── __init__.py                # Exports RedisManager, get_redis_manager
        └── redis/
            ├── __init__.py            # PEP 562 lazy public exports
            ├── manager.py             # RedisManager facade + get_redis_manager()
            ├── redis.mdx.md           # Module DOX profile
            ├── schema/
            │   ├── __init__.py
            │   └── models.py          # RedisStats, RedisHealth (Pydantic v2)
            └── helpers/               # Private internal machinery (never imported outside apps/redis)
                ├── __init__.py
                ├── pool.py            # RedisPool (BlockingConnectionPool, loop-aware, retry ping)
                ├── scripts.py         # RedisScripts (compiled AsyncScript cache + dedup Lua)
                └── pubsub.py          # RedisPubSub (publish, subscribe, psubscribe)
```

---

## ৩. কনফিগারেশন ও Env কন্ট্রোল প্যানেল (`env/.redis.example` + `src/config/apps/redis.py`)

| Env ভ্যারিয়েবল | `RedisSettings` ফিল্ড | Type | ডিফল্ট | রেঞ্জ / ইনভ্যারিয়েন্ট |
| :--- | :--- | :--- | :--- | :--- |
| `REDIS_URL` | `REDIS_URL` | `str` | `"redis://127.0.0.1:6379/0"` | বাধ্যতামূলক `redis://` বা `rediss://` URL (লগে পাসওয়ার্ড মাস্কড থাকবে)। |
| `REDIS_MAX_CONNECTIONS` | `REDIS_MAX_CONNECTIONS` | `int` | `128` | `ge=4, le=2048` (`BlockingConnectionPool` লিমিট)। |
| `REDIS_SOCKET_TIMEOUT` | `REDIS_SOCKET_TIMEOUT` | `float` | `5.0` | `ge=0.5, le=60.0` (সেকেন্ড)। |
| `REDIS_CONNECT_TIMEOUT` | `REDIS_CONNECT_TIMEOUT` | `float` | `5.0` | `ge=0.5, le=60.0` (সেকেন্ড)। |
| `REDIS_POOL_TIMEOUT` | `REDIS_POOL_TIMEOUT` | `float` | `5.0` | `ge=0.5, le=60.0` (`BlockingConnectionPool` wait timeout)। |
| `REDIS_KEY_PREFIX` | `REDIS_KEY_PREFIX` | `str` | `""` | অপশনাল প্রজেক্ট নেমস্পেস প্রিফিক্স (`^[a-zA-Z0-9_-]{0,32}$`)। শেয়ার্ড Redis হোস্টে মাল্টি-প্রজেক্ট আইসোলেশন নিশ্চিত করে। |

*(লক্ষ্যণীয়: `REDIS_ENABLED` ফ্ল্যাগ ইচ্ছাকৃতভাবে বাদ দেওয়া হয়েছে — Redis সর্বদা সক্রিয় থাকবে।)*

---

## ৪. পাবলিক API ক্যাটালগ (`RedisManager`)

### গ্রুপ A: Lifecycle & Observability

| # | মেথড | সিগনেচার | কাজ ও ইনভ্যারিয়েন্ট |
| :---: | :--- | :--- | :--- |
| ১ | **`start()`** | `async def start(self) -> None` | `BlockingConnectionPool` তৈরি করে সর্বোচ্চ ৩ বার `PING` (0.5s ব্যাকঅফ) যাচাই করে। ব্যর্থ হলে পুল ডিসকানেক্ট করে `ExternalServiceError("Redis", ...)` ছোড়ে (**Fail-Fast**)। |
| ২ | **`stop()`** | `async def stop(self) -> None` | স্ক্রিপ্ট ক্যাশ ক্লিয়ার, ক্লায়েন্ট `aclose()`, পুল `disconnect()`, এবং `_ready = False`। |
| ৩ | **`ping()`** | `async def ping(self) -> bool` | সক্রিয় ক্লায়েন্টে `PING` চালিয়ে লাইভ কানেক্টিভিটি যাচাই। |
| ৪ | **`health()`** | `async def health(self) -> RedisHealth` | `PING` লেটেন্সি (ms), `healthy`, ও স্যানিটাইজড `endpoint` সহ টাইপড `RedisHealth`। |
| ৫ | **`stats()`** | `def stats(self) -> RedisStats` | নন-ব্লকিং সিঙ্ক স্ন্যাপশট (`connected`, `max_connections`, `key_prefix`, `cached_scripts`, `endpoint`)। |
| ৬ | **`get_instance()` / `reset_instance()`** | `@classmethod` | থ্রেড-সেফ সিঙ্গলটন অ্যাক্সেস ও টেস্ট রিসেট। |

### গ্রুপ B: Key-Value, JSON & Queue Primitives

| # | মেথড | সিগনেচার | কাজ ও ইনভ্যারিয়েন্ট |
| :---: | :--- | :--- | :--- |
| ৭ | **`get(key)`** | `async def get(self, key: str) -> Optional[str]` | নেমস্পেসড কী রিড (কী না থাকলে `None`; কানেকশন এররে `ExternalServiceError`)। |
| ৮ | **`set_val(key, value, ex=None, nx=False)`** | `async def set_val(...) -> bool` | স্ট্রিং রাইট (TTL `ex` ও `nx` সাপোর্ট সহ)। |
| ৯ | **`get_json(key)`** | `async def get_json(self, key: str) -> Optional[dict[str, JsonValue] \| list[JsonValue]]` | UTF-8 JSON ডিকোড করে রিটার্ন। |
| ১০ | **`set_json(key, value, ex=None, nx=False)`** | `async def set_json(...) -> bool` | `ensure_ascii=False` সহ JSON সিরিয়ালাইজ করে রাইট। |
| ১১ | **`delete(key)`** | `async def delete(self, key: str) -> bool` | নির্দিষ্ট কী ডিলিট। |
| ১২ | **`delete_pattern(pattern)`** | `async def delete_pattern(self, pattern: str) -> int` | নন-ব্লকিং `SCAN` (`count=200`) + ব্যাচ `DEL` (কখনোই `KEYS *` নয়)। |
| ১৩ | **`incr(key)`** | `async def incr(self, key: str) -> int` | অ্যাটমিক কাউন্টার ইনক্রিমেন্ট। |
| ১৪ | **`expire(key, seconds)`** | `async def expire(self, key: str, seconds: int) -> bool` | কী-তে TTL সেট/রিনিউ। |
| ১৫ | **`exists_key(key)`** | `async def exists_key(self, key: str) -> bool` | কী অস্তিত্ব যাচাই। |
| ১৬ | **`lpush(key, *values)` / `rpop(key)` / `llen(key)`** | `async def ...` | `JobManager`-এর সিরিয়াল/প্রায়োরিটি কিউয়িং (`jobs:queue:{tier}`) অপারেশনের জন্য ক্লিন লিস্ট প্রিমিটিভ। |

### গ্রুপ C: Atomic Lua Engine

| # | মেথড | সিগনেচার | কাজ ও ইনভ্যারিয়েন্ট |
| :---: | :--- | :--- | :--- |
| ১৭ | **`eval_int_list(script, keys, args)`** | `async def eval_int_list(...) -> list[int]` | `register_script(script)` দিয়ে SHA-ক্যাশড লুয়া এক্সিকিউশন + `TypeAdapter(list[int])` ভ্যালিডেশন। |
| ১৮ | **`acquire_dedup(key, value, ex=600)`** | `async def acquire_dedup(...) -> tuple[bool, Optional[str]]` | অ্যাটমিক GET-or-SET-EX লক (`(acquired, owner_id)`) — কোনো লোকাল ফলব্যাক বাইপাস ছাড়া। |
| ১৯ | **`release_dedup(key, expected_value)`** | `async def release_dedup(...) -> bool` | অ্যাটমিক ওনার-ভেরিফায়েড রিলিজ। |

### গ্রুপ D: Pub/Sub Transport Engine

| # | মেথড | সিগনেচার | কাজ ও ইনভ্যারিয়েন্ট |
| :---: | :--- | :--- | :--- |
| ২০ | **`publish(channel, message)`** | `async def publish(self, channel: str, message: str) -> int` | নেমস্পেসড চ্যানেলে মেসেজ পাবলিশ, সাবস্ক্রাইবার সংখ্যা রিটার্ন। |
| ২১ | **`subscribe(channel)`** | `async def subscribe(self, channel: str) -> AsyncGenerator[str, None]` | জিরো-বিজি-স্লিপ অ্যাসিঙ্ক জেনারেটর; ক্যান্সেলেশন বা এররে গ্যারান্টিড `unsubscribe` + `aclose()`। |
| ২২ | **`psubscribe(pattern)`** | `async def psubscribe(self, pattern: str) -> AsyncGenerator[tuple[str, str], None]` | প্যাটার্ন-বেসড সাবস্ক্রিপশন (`(channel, payload)` ইয়েল্ড করে)। |

---

## ৫. সিকিউরিটি ও ইচ্ছাকৃতভাবে বাদ দেওয়া জিনিস

1. **No `REDIS_ENABLED` Silent Bypass:** Redis বন্ধ থাকলে সাইলেন্টলি নাল/ট্রু রিটার্ন করে স্প্লিট-ব্রেইন তৈরি করা নিষিদ্ধ।
2. **No `KEYS *` / `FLUSHDB` / `FLUSHALL`:** প্রোডাকশন Redis ব্লক করা বা শেয়ার্ড ক্লাস্টারে অন্য প্রজেক্টের ডেটা মোছা সম্পূর্ণ নিষিদ্ধ।
3. **Credential Sanitization:** লগ, `RedisHealth`, `RedisStats`-এ `REDIS_URL`-এর পাসওয়ার্ড কখনো প্রিন্ট হবে না।
4. **Zero Job/Domain Coupling:** `set_state(job_id)` / `get_state(job_id)` `RedisManager`-এ থাকবে না; `JobManager` নিজে `job:state:{job_id}` ও `job:cancel:{job_id}` কী স্কিমা পরিচালনা করবে।
