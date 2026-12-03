# db.py DOX

> *`src/db/` acts as the PostgreSQL-only "Async Persistence, Topology Routing, and Schema Governance Plane":*
> *It manages primary PostgreSQL (`postgresql+asyncpg://`) connection pooling, PgBouncer transaction pooling, statement timeouts, round-robin read replicas, blake2b horizontal sharding, pluggable domain auxiliary pools, additive schema migrations, and dynamic domain model isolation.*

## Purpose

- Enforce strict PostgreSQL-only async persistence (`postgresql+asyncpg://...`) with fail-fast rejection of SQLite or unsupported schemes.
- Provide production pool management (`pool_size`, `max_overflow`, `pool_timeout`, `pool_recycle`, `pool_pre_ping`), PgBouncer (`statement_cache_size=0`), and server `statement_timeout`.
- Support domain-agnostic read replicas (`DATABASE_READ_URLS`), horizontal sharding (`DATABASE_SHARD_URLS` + `register_shard_tables`), and named auxiliary pools (`register_aux_pool`) with zero domain hardcoding.
- Dynamically discover and isolate system models (`src/db/system/`) and per-project domain models (`src/db/domain/`).

## Ownership

- `src/db/manager.py` owns `DatabaseManager`, `AuxPoolEntry`, `sanitize_db_url`, and module lifecycle helpers.
- `src/db/sharding.py` owns `parse_url_list`, `compute_shard_index`, and `clone_standalone_metadata`.
- `src/db/helpers/` owns private ORM base (`base.py`), generic store (`store.py`), branch discovery (`registry.py`), and PostgreSQL-native additive migrations (`migrations.py`).
- `src/db/system/` owns universal auth/user ORM models and repositories.
- `src/db/domain/` owns Graft-Safe per-project domain models (untouched by RepoGraft).
- `src/config/apps/db.py` owns `DatabaseSettings` loaded from `env/.db`.

## Runtime Contracts

- Always configure via `env/.db` (`DATABASE_URL`, `DATABASE_READ_URLS`, `DATABASE_SHARD_URLS`, `DATABASE_POOL_SIZE`, `DATABASE_MAX_OVERFLOW`, `DATABASE_POOL_TIMEOUT_SEC`, `DATABASE_POOL_RECYCLE_SEC`, `DATABASE_STATEMENT_TIMEOUT_MS`, `DATABASE_USE_PGBOUNCER`).
- `DatabaseManager.initialize()` fails fast with `ValidationError` on any non-`postgresql+asyncpg://` URL.
- `DatabaseManager.ping_all()` probes `primary`, all `read_*`, all `shard_*`, and all `aux:*` pools.
- `DatabaseManager.shutdown()` disposes every active engine across the entire topology.
