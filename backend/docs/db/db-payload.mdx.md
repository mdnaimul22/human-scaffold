# PostgreSQL Database Control Plane — Canonical Schemas & Contracts

> **Status:** Draft for Review & Approval  
> **Companion Catalog:** [`db-catalog.md`](./db-catalog.md)  
> **Lifecycle Diagram:** [`db.mdx.md`](./db.mdx.md)  
> **Schema Standard:** Pydantic v2 (`ConfigDict(extra="forbid")`, strict types, zero SQLite, fail-fast)

---

## ১. URL ও টপোলজি ভ্যালিডেশন ইনভ্যারিয়েন্ট

- **Allowed PostgreSQL URL Schemes:**
  - `postgresql+asyncpg://...` (canonical)
  - `postgresql://...` (auto-normalized or accepted only with `asyncpg` async driver — recommended: strictly require `postgresql+asyncpg://` so no driver ambiguity!)
- **Hard-Blocked Schemes:**
  - `sqlite://`, `sqlite+aiosqlite://`, `mysql://`, খালি স্ট্রিং → Fail-Fast `ValidationError("Only PostgreSQL (postgresql+asyncpg://) URLs are supported")`।
- **URL Sanitization (Logs / Health):**
  - Input: `postgresql+asyncpg://app:secret@127.0.0.1:5432/app`
  - Logged / Exposed: `127.0.0.1:5432/app` (কখনো ইউজারনেম বা পাসওয়ার্ড লগ হবে না)।
- **Auxiliary Pool Name Pattern:** `^[a-z][a-z0-9_-]{0,31}$` (যেমন `"audit"`, `"analytics"`, `"billing"` — `"primary"` রিজার্ভড)।

---

## ২. `DatabaseSettings` স্কিমা (`src/config/apps/db.py`)

```python
class DatabaseSettings(BaseSettings):
    DATABASE_URL: str = Field(
        default="postgresql+asyncpg://app:app@127.0.0.1:5432/app",
        validation_alias="DATABASE_URL",
    )
    DATABASE_READ_URLS: str = Field(default="", validation_alias="DATABASE_READ_URLS")
    DATABASE_SHARD_URLS: str = Field(default="", validation_alias="DATABASE_SHARD_URLS")
    DATABASE_POOL_SIZE: int = Field(default=10, ge=1, le=200, validation_alias="DATABASE_POOL_SIZE")
    DATABASE_MAX_OVERFLOW: int = Field(default=20, ge=0, le=400, validation_alias="DATABASE_MAX_OVERFLOW")
    DATABASE_POOL_TIMEOUT_SEC: float = Field(default=30.0, ge=1.0, le=300.0, validation_alias="DATABASE_POOL_TIMEOUT_SEC")
    DATABASE_POOL_RECYCLE_SEC: int = Field(default=1800, ge=60, le=86400, validation_alias="DATABASE_POOL_RECYCLE_SEC")
    DATABASE_STATEMENT_TIMEOUT_MS: int = Field(default=15000, ge=0, le=300000, validation_alias="DATABASE_STATEMENT_TIMEOUT_MS")
    DATABASE_USE_PGBOUNCER: bool = Field(default=False, validation_alias="DATABASE_USE_PGBOUNCER")
```

**Canonical `backend/env/.db.example`:**

```ini
DATABASE_URL=postgresql+asyncpg://app:app@127.0.0.1:5432/app
DATABASE_READ_URLS=
DATABASE_SHARD_URLS=
DATABASE_POOL_SIZE=10
DATABASE_MAX_OVERFLOW=20
DATABASE_POOL_TIMEOUT_SEC=30.0
DATABASE_POOL_RECYCLE_SEC=1800
DATABASE_STATEMENT_TIMEOUT_MS=15000
DATABASE_USE_PGBOUNCER=false
```

---

## ৩. ডোমেইন এক্সটেনশন কন্ট্র্যাক্ট (Zero Governance / Zero Domain Hardcoding)

### 3.1 Horizontal Sharding (`src/db/sharding.py`)

```python
def parse_url_list(raw: str) -> tuple[str, ...]: ...
def compute_shard_index(shard_key: str, shard_count: int) -> int: ...
def clone_standalone_metadata(source_tables: Sequence[Table]) -> MetaData: ...
```

**যেকোনো প্রজেক্টের ব্যবহার (যেমন `gpt-gov` বা `bew-erp`):**

```python
db = get_db_manager()
db.register_shard_tables(("orders", "order_items"))
db.initialize(Settings.DATABASE_URL)
await db.create_tables()

factory = db.shard_session_factory(tenant_id)
async with factory() as session:
    ...
```

### 3.2 Dedicated Auxiliary Pool (যেমন `audit` বা `analytics` আলাদা Postgres-এ)

```python
db = get_db_manager()
db.initialize(Settings.DATABASE_URL)
db.register_aux_pool(
    name="audit",
    database_url=Settings.AUDIT_DATABASE_URL,
    table_names=("audit_events",),
)
await db.create_tables()

audit_factory = db.aux_session_factory("audit")
```

---

## ৪. Health / Ping Payload (`ping_all()`)

```json
{
  "primary": true,
  "read_0": true,
  "shard_0": true,
  "shard_1": true,
  "aux:audit": true
}
```

---

## ৫. Fail-Fast Error Matrix

| অপারেশন | শর্ত | এক্সেপশন |
| :--- | :--- | :--- |
| `initialize(url)` / `register_aux_pool(...)` | SQLite বা নন-`postgresql+asyncpg://` URL | `ValidationError` |
| `engine` / `session_factory` / `migrate` | `initialize()` কল না করে অ্যাক্সেস | `ExternalServiceError("database", ...)` |
| `compute_shard_index("", n)` বা `n < 1` | খালি `shard_key` বা `shard_count < 1` | `ValidationError` |
| `register_aux_pool("primary", ...)` বা অবৈধ নাম | রিজার্ভড বা ইনভ্যালিড পুল নাম | `ValidationError` |
| `SchemaMigrator._build_alter_sql` | অবৈধ টেবিল/কলাম আইডেন্টিফায়ার | `ValidationError` |
