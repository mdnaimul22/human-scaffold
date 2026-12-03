# db.PostgreSQL Lifecycle and Topology Flow

> **Status:** Draft for Review & Approval  
> **Companion Catalog:** [`db-catalog.md`](./db-catalog.md)  
> **Companion Payload Contracts:** [`db-payload.mdx.md`](./db-payload.mdx.md)

```text
BOOT: main.py (_startup_apps)
     |
     v
1. DockerManager.ensure_all()       (ensures postgres:16-alpine container is running)
     |
     v
2. CONFIG LOADED (env/.db -> src/config/apps/db.py -> DatabaseSettings -> Settings)
     |
     v
3. DatabaseManager.initialize(Settings.DATABASE_URL)
     |
     +----> URL SCHEME GUARD (FAIL-FAST — ZERO SQLITE)
     |        Must start with "postgresql+asyncpg://" (or "postgresql://")
     |        Any "sqlite" / non-PostgreSQL URL -> raise ValidationError
     |
     v
4. BUILD ASYNC POSTGRESQL ENGINE TOPOLOGY
     |
     +---> PRIMARY ENGINE (DATABASE_URL)
     |       pool_size, max_overflow, pool_timeout, pool_recycle, pool_pre_ping
     |       PgBouncer mode -> connect_args["statement_cache_size"] = 0
     |       Statement timeout -> connect_args["server_settings"]["statement_timeout"]
     |
     +---> READ REPLICAS (DATABASE_READ_URLS — optional, round-robin)
     |       read_session_factory / read_session_scope()
     |
     +---> HORIZONTAL SHARDS (DATABASE_SHARD_URLS — optional, blake2b routing)
     |       shard_session_factory(shard_key) / shard_factories()
     |       Domain registers sharded tables via register_shard_tables(...)
     |
     +---> NAMED AUXILIARY POOLS (optional, domain-registered at runtime)
             register_aux_pool(name, url, table_names)
             e.g. any project can isolate high-write audit/analytics tables
             into a dedicated Postgres instance with ZERO scaffold hardcoding
     |
     v
5. SCHEMA VERIFICATION & MIGRATIONS
     |
     +---> DatabaseManager.create_tables(domain_root="src/db/domain")
     |       - Discovers system tables (src/db/system) + active domain tables (src/db/domain/*)
     |       - Creates tables on primary engine
     |       - Clones standalone metadata (clone_standalone_metadata) for shards & aux pools
     |
     +---> DatabaseManager.migrate(domain_root="src/db/domain")
     |       - PostgreSQL-native additive column migration (ALTER TABLE ... ADD COLUMN)
     |       - Orphan domain table detection (excludes system tables + alembic_version)
     |
     v
6. RUNTIME SESSIONS & HEALTH
     - Primary writes/reads:  get_session() / session_scope()
     - Replica reads:         get_read_session() / read_session_scope()
     - Sharded queries:       shard_session_factory(shard_key, read_only=...)
     - Named aux pools:       aux_session_factory(name)
     - Health probe:          ping() / ping_all() -> dict[str, bool]
     |
     v
SHUTDOWN: main.py (_shutdown_apps)
     |
     v
DatabaseManager.shutdown()
     - Disposes primary, all read replicas, all shards, and all aux engines cleanly
```
