# PostgreSQL Database Control Plane Catalog (`src/db/` SSOT)

> **Status:** Draft for Review & Approval  
> **Scope:** PostgreSQL-Only Async Database Subsystem (`src/db/`, `src/config/apps/db.py`, `env/.db.example`)  
> **Lifecycle Diagram:** [`db.mdx.md`](./db.mdx.md)  
> **Companion Payload Spec:** [`db-payload.mdx.md`](./db-payload.mdx.md)

---

## ১. `gpt-gov/src/db/` অডিট: কী নেওয়া হবে এবং কী ডোমেইন-লিক বাদ দেওয়া হবে

| অংশ (`gpt-gov/src/db/`) | সিদ্ধান্ত | কারণ |
| :--- | :---: | :--- |
| PostgreSQL `asyncpg` পুলিং (`pool_size`, `max_overflow`, `pool_timeout`, `pool_recycle`, `pool_pre_ping`) | ✅ গ্রহণ | প্রোডাকশন-গ্রেড PostgreSQL কানেকশন পুল |
| PgBouncer (`statement_cache_size=0`) ও `statement_timeout` সাপোর্ট | ✅ গ্রহণ | ট্রানজ্যাকশন পুলিং ও রানঅ্যাওয়ে কুয়েরি প্রোটেকশন |
| Read Replicas (`DATABASE_READ_URLS` + রাউন্ড-রবিন `read_session_factory`) | ✅ গ্রহণ | রিড স্কেলিং — ১০০% ডোমেইন-নিরপেক্ষ |
| Horizontal Sharding (`sharding.py`: `parse_url_list`, `blake2b` হ্যাশ রাউটিং, `clone_standalone_metadata`) | ✅ গ্রহণ ও জেনারালাইজ | `project_shard_index(project_id)` → জেনেরিক `compute_shard_index(shard_key, shard_count)` |
| `ping_all()` হেলথ চেক | ✅ গ্রহণ | Primary + Read Replicas + Shards + Aux Pools হেলথ প্রোব |
| `_AUDIT_TABLE_NAMES = {"governance_audit_events"}` এবং `AUDIT_DATABASE_URL` | ❌ রিমুভ → প্লাগেবল `register_aux_pool(name, url, table_names)` | `gpt-gov` ডোমেইন লিক; প্লাগেবল অক্সিলারি পুল দিলে যেকোনো প্রজেক্ট `audit`/`analytics`/`billing` আলাদা Postgres-এ রাখতে পারবে |
| `_TASK_TABLE_PREFIX = "task"`, `_select_task_tables`, `task_session_factory`, `DROP INDEX IF EXISTS uq_tasks_proj_title_active` | ❌ রিমুভ → প্লাগেবল `register_shard_tables(table_names)` + `shard_session_factory(shard_key)` | `gpt-gov` টাস্ক ডোমেইন লিক; যেকোনো প্রজেক্ট নিজের শার্ডেড টেবিল রেজিস্টার করতে পারবে |
| `sqlite` / `aiosqlite` / `_configure_sqlite_pragmas` / `_migrate_legacy_users` / `sqlite_sequence` / `data/app.db` | ❌ সম্পূর্ণ রিমুভ | স্কেলফোল্ড এখন ১০০% PostgreSQL-only (কোনো SQLite কোড বা ফলব্যাক থাকবে না) |
| `gptgov:gptgov@127.0.0.1:5432/gptgov` ডিফল্ট URL | ❌ রিমুভ | নিরপেক্ষ ডিফল্ট `postgresql+asyncpg://app:app@127.0.0.1:5432/app` |

---

## ২. প্রস্তাবিত ফাইল ট্রি (`src/db/` + `src/config/apps/db.py` + `env/.db.example`)

```text
backend/
├── env/
│   ├── .db.example                    # Canonical PostgreSQL env template (Graft-Safe)
│   └── .db                            # Local active config (gitignored, auto-seeded)
└── src/
    ├── config/
    │   └── apps/
    │       └── db.py                  # DatabaseSettings (auto-discovered by settings.py)
    └── db/
        ├── __init__.py                # Public exports + PEP 562 domain symbol delegation
        ├── manager.py                 # DatabaseManager (PostgreSQL-only primary/read/shard/aux pools)
        ├── sharding.py                # parse_url_list, compute_shard_index, clone_standalone_metadata
        ├── db.mdx.md                  # Updated PostgreSQL-only DOX profile
        ├── helpers/                   # Private internal machinery
        │   ├── __init__.py
        │   ├── base.py                # Declarative Base
        │   ├── registry.py            # System + dynamic domain model discovery
        │   ├── migrations.py          # PostgreSQL-only SchemaMigrator (zero sqlite / zero task index drop)
        │   └── store.py               # Generic async BaseStore[T]
        ├── system/                    # Universal system auth/user tables
        │   ├── __init__.py
        │   ├── models.py              # User, UserIdentity, AuthSession, RevokedToken
        │   └── repositories.py        # UserRepository, IdentityRepository, SessionRepository, RevokedTokenRepository
        └── domain/                    # Graft-Safe per-project domain models (untouched by RepoGraft)
            └── __init__.py
```

---

## ৩. কনফিগারেশন ও Env কন্ট্রোল প্যানেল (`env/.db.example` + `src/config/apps/db.py`)

| Env ভ্যারিয়েবল | `DatabaseSettings` ফিল্ড | Type | ডিফল্ট | রেঞ্জ / ইনভ্যারিয়েন্ট |
| :--- | :--- | :--- | :--- | :--- |
| `DATABASE_URL` | `DATABASE_URL` | `str` | `"postgresql+asyncpg://app:app@127.0.0.1:5432/app"` | বাধ্যতামূলক PostgreSQL URL (`postgresql+asyncpg://...`); SQLite URL দিলে Fail-Fast `ValidationError`। |
| `DATABASE_READ_URLS` | `DATABASE_READ_URLS` | `str` | `""` | কমা-সেপারেটেড রিড রেপ্লিকা URL তালিকা। |
| `DATABASE_SHARD_URLS` | `DATABASE_SHARD_URLS` | `str` | `""` | কমা-সেপারেটেড হরাইজন্টাল শার্ড URL তালিকা। |
| `DATABASE_POOL_SIZE` | `DATABASE_POOL_SIZE` | `int` | `10` | `ge=1, le=200` |
| `DATABASE_MAX_OVERFLOW` | `DATABASE_MAX_OVERFLOW` | `int` | `20` | `ge=0, le=400` |
| `DATABASE_POOL_TIMEOUT_SEC` | `DATABASE_POOL_TIMEOUT_SEC` | `float` | `30.0` | `ge=1.0, le=300.0` |
| `DATABASE_POOL_RECYCLE_SEC` | `DATABASE_POOL_RECYCLE_SEC` | `int` | `1800` | `ge=60, le=86400` |
| `DATABASE_STATEMENT_TIMEOUT_MS` | `DATABASE_STATEMENT_TIMEOUT_MS` | `int` | `15000` | `ge=0, le=300000` (`0` = অফ) |
| `DATABASE_USE_PGBOUNCER` | `DATABASE_USE_PGBOUNCER` | `bool` | `False` | `True` হলে `statement_cache_size=0` সেট হবে |

*(নোট: `settings.py`-এর `BaseAppSettings` ও `env/.env.example` থেকে `DATABASE_URL` সরিয়ে `src/config/apps/db.py` ও `env/.db.example`-এ নেওয়া হবে।)*

---

## ৪. পাবলিক API ক্যাটালগ (`DatabaseManager`)

| # | মেথড / প্রপার্টি | কাজ ও ইনভ্যারিয়েন্ট |
| :---: | :--- | :--- |
| ১ | **`initialize(database_url, echo=False, *, read_urls=None, shard_urls=None)`** | PostgreSQL URL গার্ড (`sqlite` রিজেক্ট) → Primary + Read Replicas + Shards অ্যাসিঙ্ক ইঞ্জিন ও `SchemaMigrator` তৈরি। |
| ২ | **`register_shard_tables(table_names)`** | ডোমেইন যেসব টেবিল হরাইজন্টাল শার্ডে রাখতে চায়, সেগুলো রেজিস্টার করবে (কোনো ডোমেইন প্রিফিক্স হার্ডকোড নয়)। |
| ৩ | **`register_aux_pool(name, database_url, table_names=(), echo=False)`** | যেকোনো ডোমেইন নিজস্ব ডেডিকেটেড অক্সিলারি Postgres পুল (যেমন `"audit"`, `"analytics"`) রেজিস্টার করতে পারবে। |
| ৪ | **`aux_session_factory(name)`** | রেজিস্টার্ড অক্সিলারি পুলের সেশন ফ্যাক্টরি (না থাকলে `primary` সেশন ফ্যাক্টরি রিটার্ন বা নির্দিষ্ট চেক `has_aux_pool(name)`)। |
| ৫ | **`read_session_factory` / `read_session_scope()`** | রিড রেপ্লিকা থাকলে রাউন্ড-রবিন রেপ্লিকা সেশন, না থাকলে প্রাইমারি সেশন। |
| ৬ | **`shard_index_for(shard_key)` / `shard_session_factory(shard_key, read_only=False)` / `shard_factories(read_only=False)`** | `blake2b` হ্যাশ-ভিত্তিক শার্ড রাউটিং। |
| ৭ | **`create_tables(domain_root)` / `migrate(domain_root)` / `prune_orphans(domain_root)`** | Primary + registered Shards + registered Aux Pools-এ স্কিমা সিঙ্ক ও অ্যাডিটিভ মাইগ্রেশন। |
| ৮ | **`ping()` / `ping_all()` / `health()`** | সব পুলের (`primary`, `read_*`, `shard_*`, `aux:*`) লাইভ কানেক্টিভিটি প্রোব। |
| ৯ | **`shutdown()`** | সব ইঞ্জিন (Primary + Read + Shard + Aux) ক্লিনলি `dispose()` ও রিসেট। |

---

## ৫. ডিপেন্ডেন্সি ও এনভায়রনমেন্ট নোট (গুরুত্বপূর্ণ!)

1. **`requirements.txt`:** `aiosqlite>=0.19.0` রিমুভ হবে এবং `asyncpg>=0.29.0` যুক্ত হবে।
2. **লিগ্যাসি ফাইল ক্লিনআপ:** `backend/data/app.db` (SQLite ফাইল) ডিলিট হবে।
3. **বর্তমান মেশিন এনভায়রনমেন্ট স্ট্যাটাস:**
   - এই মেশিনে `asyncpg` এখনো ইনস্টল করা নেই (`miniconda3`-এ মিসিং) এবং `127.0.0.1:5432`-এ PostgreSQL চালু নেই।
   - বর্তমানে `tests/db/*`, `tests/conftest.py`, `tests/apps/auth/test_auth_subsystem.py`, এবং `tests/test_scaffold_graft_safety.py` সবগুলো `"sqlite+aiosqlite:///:memory:"` ব্যবহার করে।
   - SQLite পুরোপুরি রিমুভ করলে:
     - `pip install asyncpg` ইনস্টল করতে হবে যাতে `postgresql+asyncpg://` ইঞ্জিন ও ডায়ালেক্ট কাজ করে।
     - ইউনিট টেস্টগুলো (URL গার্ড, ইঞ্জিন পুলিং/PgBouncer/timeout কনফিগ, শার্ডিং রাউটিং, `clone_standalone_metadata`, মাইগ্রেটর SQL বিল্ডার, `ping_all` মক) লাইভ Postgres ছাড়াই চলবে, এবং লাইভ Postgres ইন্টিগ্রেশন টেস্টগুলো `TEST_DATABASE_URL` (অথবা চালু থাকা লোকাল Postgres `127.0.0.1:5432`) থাকলে রিয়েল PostgreSQL-এ রান হবে (না থাকলে ক্লিনলি `pytest.skip` হবে)।
