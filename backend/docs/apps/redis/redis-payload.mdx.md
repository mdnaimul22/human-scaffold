# Redis Control Plane — Canonical Schemas, Scripts & Payload Contracts

> **Status:** Draft v2 (Revised — Always-On, Zero Fallback Bypass)  
> **Companion Catalog:** [`redis-catalog.md`](./redis-catalog.md)  
> **Lifecycle Diagram:** [`redis.mdx.md`](./redis.mdx.md)  
> **Schema Standard:** Pydantic v2 (`ConfigDict(extra="forbid")`, strict types, zero `Any`, fail-fast)

---

## ১. কমন ভ্যালিডেশন ও নেমস্পেস ইনভ্যারিয়েন্ট

- **`_PREFIX_PATTERN`:** `^[a-zA-Z0-9_-]{0,32}$`
- **Key Namespace Resolution (`qualify_key`):**
  - `REDIS_KEY_PREFIX == ""` → `qualify_key("job:dedup:abc")` = `"job:dedup:abc"`
  - `REDIS_KEY_PREFIX == "vidula"` → `qualify_key("job:dedup:abc")` = `"vidula:job:dedup:abc"`
  - ডাবল-প্রিফিক্স গার্ড: কী ইতিমধ্যে `f"{prefix}:"` দিয়ে শুরু হলে পুনরায় প্রিফিক্স যোগ হবে না।
- **URL Masking Rule (`sanitize_redis_url`):**
  - Input: `redis://user:supersecret@127.0.0.1:6379/0` → Output: `127.0.0.1:6379/0`

---

## ২. Pydantic v2 স্কিমা কন্ট্র্যাক্ট (`src/apps/redis/schema/models.py`)

### 2.1 `RedisStats`

```python
class RedisStats(BaseModel):
    connected: bool
    endpoint: str
    max_connections: int = Field(ge=4, le=2048)
    key_prefix: str = Field(default="")
    cached_scripts: int = Field(default=0, ge=0)

    model_config = ConfigDict(extra="forbid")
```

**Example JSON:**

```json
{
  "connected": true,
  "endpoint": "127.0.0.1:6379/0",
  "max_connections": 128,
  "key_prefix": "vidula",
  "cached_scripts": 2
}
```

### 2.2 `RedisHealth`

```python
class RedisHealth(BaseModel):
    healthy: bool
    endpoint: str
    latency_ms: float | None = Field(default=None, ge=0.0)
    error: str | None = Field(default=None)

    model_config = ConfigDict(extra="forbid")
```

**Example JSON (Healthy):**

```json
{
  "healthy": true,
  "endpoint": "127.0.0.1:6379/0",
  "latency_ms": 0.42,
  "error": null
}
```

**Example JSON (Unhealthy):**

```json
{
  "healthy": false,
  "endpoint": "127.0.0.1:6379/0",
  "latency_ms": null,
  "error": "Connection refused"
}
```

---

## ৩. `RedisSettings` স্কিমা (`src/config/apps/redis.py`)

```python
class RedisSettings(BaseSettings):
    REDIS_URL: str = Field(default="redis://127.0.0.1:6379/0", validation_alias="REDIS_URL")
    REDIS_MAX_CONNECTIONS: int = Field(default=128, ge=4, le=2048, validation_alias="REDIS_MAX_CONNECTIONS")
    REDIS_SOCKET_TIMEOUT: float = Field(default=5.0, ge=0.5, le=60.0, validation_alias="REDIS_SOCKET_TIMEOUT")
    REDIS_CONNECT_TIMEOUT: float = Field(default=5.0, ge=0.5, le=60.0, validation_alias="REDIS_CONNECT_TIMEOUT")
    REDIS_POOL_TIMEOUT: float = Field(default=5.0, ge=0.5, le=60.0, validation_alias="REDIS_POOL_TIMEOUT")
    REDIS_KEY_PREFIX: str = Field(default="", pattern=r"^[a-zA-Z0-9_-]{0,32}$", validation_alias="REDIS_KEY_PREFIX")
```

**Canonical `backend/env/.redis.example`:**

```ini
REDIS_URL=redis://127.0.0.1:6379/0
REDIS_MAX_CONNECTIONS=128
REDIS_SOCKET_TIMEOUT=5.0
REDIS_CONNECT_TIMEOUT=5.0
REDIS_POOL_TIMEOUT=5.0
REDIS_KEY_PREFIX=
```

---

## ৪. Atomic Lua স্ক্রিপ্ট কন্ট্র্যাক্ট (`src/apps/redis/helpers/scripts.py`)

### 4.1 `acquire_dedup(key, value, ex=600)`

```lua
local current = redis.call('GET', KEYS[1])
if current then
    return {0, current}
else
    redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
    return {1, ARGV[1]}
end
```

- নতুন লক অর্জিত হলে: `(True, "<value>")`
- অন্য ওয়ার্কার/জব ইতিমধ্যে ধরে রাখলে: `(False, "<existing_owner>")`
- Redis কানেকশন ব্যর্থ হলে: `ExternalServiceError("Redis", ...)` (কোনো সাইলেন্ট `(True, value)` ফলব্যাক নয়!)

### 4.2 `release_dedup(key, expected_value)`

```lua
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
else
    return 0
end
```

- ওনার মিললে এবং ডিলিট হলে: `True`, নাহলে `False`।

### 4.3 `eval_int_list(script, keys, args)`

- `client.register_script(script)` দিয়ে SHA-ক্যাশড লুয়া এক্সিকিউশন + `TypeAdapter(list[int]).validate_python(raw)`।

---

## ৫. Fail-Fast Error Matrix

| অপারেশন | শর্ত | এক্সেপশন |
| :--- | :--- | :--- |
| `start()` | ৩ বার `PING` ব্যর্থ | `ExternalServiceError("Redis", "Redis connection failed: ...")` + পুল ক্লিনআপ |
| `get` / `set_val` / `publish` / `acquire_dedup` / `lpush` / `rpop` | Redis আনরিচেবল বা কানেকশন এরর | `ExternalServiceError("Redis", ...)` (**Fail-Fast**, জিরো সাইলেন্ট বাইপাস) |
| `eval_int_list(...)` | লুয়া রিটার্ন `list[int]` না হলে | `ValidationError` |
| `RedisSettings` | `REDIS_KEY_PREFIX` অবৈধ ক্যারেক্টার বা বাউন্ডের বাইরে টাইমআউট | বুট-টাইম Pydantic `ValidationError` |
