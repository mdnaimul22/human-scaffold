from __future__ import annotations
import itertools
import re
import threading
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from sqlalchemy import Table, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from src.config import Settings, setup_logger
from src.db.helpers.base import Base
from src.db.helpers.migrations import SchemaMigrator
from src.db.helpers.registry import active_tables
from src.db.sharding import clone_standalone_metadata, compute_shard_index, parse_url_list
from src.helpers import ExternalServiceError, ValidationError

logger = setup_logger(Settings.LOG_DIR / "db.log", name="db.manager")
_AUX_NAME_RE = re.compile(r"^[a-z][a-z0-9_-]{0,31}$")


def sanitize_db_url(raw_url: str) -> str:
    clean = raw_url.strip()
    if "://" in clean:
        clean = clean.split("://", 1)[1]
    if "@" in clean:
        clean = clean.rsplit("@", 1)[1]
    return clean


def _validate_pg_url(database_url: str) -> str:
    clean = database_url.strip()
    if not clean or not clean.startswith("postgresql+asyncpg://"):
        raise ValidationError(
            "Only PostgreSQL async URLs ('postgresql+asyncpg://...') are supported; SQLite is disabled"
        )
    return clean


def _validate_pool_name(name: str) -> str:
    clean = name.strip().lower()
    if clean == "primary" or not _AUX_NAME_RE.match(clean):
        raise ValidationError(f"Invalid auxiliary database pool name: '{name}'")
    return clean


def _build_pg_engine(database_url: str, echo: bool) -> AsyncEngine:
    valid_url = _validate_pg_url(database_url)
    connect_args: dict[str, int | dict[str, str]] = {}
    if Settings.DATABASE_USE_PGBOUNCER:
        connect_args["statement_cache_size"] = 0
    if Settings.DATABASE_STATEMENT_TIMEOUT_MS > 0:
        connect_args["server_settings"] = {"statement_timeout": str(Settings.DATABASE_STATEMENT_TIMEOUT_MS)}
    if connect_args:
        return create_async_engine(
            valid_url,
            echo=echo,
            pool_pre_ping=True,
            pool_size=Settings.DATABASE_POOL_SIZE,
            max_overflow=Settings.DATABASE_MAX_OVERFLOW,
            pool_timeout=Settings.DATABASE_POOL_TIMEOUT_SEC,
            pool_recycle=Settings.DATABASE_POOL_RECYCLE_SEC,
            connect_args=connect_args,
        )
    return create_async_engine(
        valid_url,
        echo=echo,
        pool_pre_ping=True,
        pool_size=Settings.DATABASE_POOL_SIZE,
        max_overflow=Settings.DATABASE_MAX_OVERFLOW,
        pool_timeout=Settings.DATABASE_POOL_TIMEOUT_SEC,
        pool_recycle=Settings.DATABASE_POOL_RECYCLE_SEC,
    )


def _select_tables(tables: Sequence[Table], names: frozenset[str]) -> list[Table]:
    if not names:
        return []
    return [tbl for tbl in tables if tbl.name in names]


@dataclass
class AuxPoolEntry:
    name: str
    engine: AsyncEngine
    session_factory: async_sessionmaker[AsyncSession]
    table_names: frozenset[str]


class DatabaseManager:
    _instance: DatabaseManager | None = None
    _initialized: bool = False

    def __new__(cls, database_url: str | None = None, echo: bool = False) -> DatabaseManager:
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._initialized = False
        return cls._instance

    def __init__(self, database_url: str | None = None, echo: bool = False) -> None:
        if self._initialized:
            return
        self._lock = threading.Lock()
        self._engine: AsyncEngine | None = None
        self._session_factory: async_sessionmaker[AsyncSession] | None = None
        self._migrator: SchemaMigrator | None = None
        self._read_engines: tuple[AsyncEngine, ...] = ()
        self._read_factories: tuple[async_sessionmaker[AsyncSession], ...] = ()
        self._read_counter = itertools.count()
        self._shard_engines: tuple[AsyncEngine, ...] = ()
        self._shard_factories: tuple[async_sessionmaker[AsyncSession], ...] = ()
        self._shard_table_names: frozenset[str] = frozenset()
        self._aux_pools: dict[str, AuxPoolEntry] = {}
        if database_url is not None:
            self.initialize(database_url, echo=echo)
        self._initialized = True

    @classmethod
    def reset_instance(cls) -> None:
        cls._instance = None

    def initialize(
        self,
        database_url: str,
        echo: bool = False,
        *,
        read_urls: Sequence[str] | None = None,
        shard_urls: Sequence[str] | None = None,
    ) -> None:
        valid_primary = _validate_pg_url(database_url)
        with self._lock:
            use_settings_topology = valid_primary == Settings.DATABASE_URL.strip()
            resolved_reads = (
                tuple(u.strip() for u in read_urls if u.strip())
                if read_urls is not None
                else (parse_url_list(Settings.DATABASE_READ_URLS) if use_settings_topology else ())
            )
            resolved_shards = (
                tuple(u.strip() for u in shard_urls if u.strip())
                if shard_urls is not None
                else (parse_url_list(Settings.DATABASE_SHARD_URLS) if use_settings_topology else ())
            )

            self._engine = _build_pg_engine(valid_primary, echo)
            self._session_factory = async_sessionmaker(
                self._engine, class_=AsyncSession, expire_on_commit=False,
            )
            self._migrator = SchemaMigrator(self._engine)

            read_engines = tuple(_build_pg_engine(url, echo) for url in resolved_reads)
            self._read_engines = read_engines
            self._read_factories = tuple(
                async_sessionmaker(eng, class_=AsyncSession, expire_on_commit=False)
                for eng in read_engines
            )
            self._read_counter = itertools.count()

            shard_engines = tuple(_build_pg_engine(url, echo) for url in resolved_shards)
            self._shard_engines = shard_engines
            self._shard_factories = tuple(
                async_sessionmaker(eng, class_=AsyncSession, expire_on_commit=False)
                for eng in shard_engines
            )
            logger.info(
                f"PostgreSQL engine initialized (endpoint={sanitize_db_url(valid_primary)}, "
                f"read_replicas={len(self._read_factories)}, shards={len(self._shard_factories)}, "
                f"pgbouncer={Settings.DATABASE_USE_PGBOUNCER})"
            )

    def register_shard_tables(self, table_names: Sequence[str]) -> frozenset[str]:
        cleaned = frozenset(name.strip() for name in table_names if name.strip())
        with self._lock:
            self._shard_table_names = self._shard_table_names | cleaned
            return self._shard_table_names

    def register_aux_pool(
        self,
        name: str,
        database_url: str,
        table_names: Sequence[str] = (),
        echo: bool = False,
    ) -> AuxPoolEntry:
        clean_name = _validate_pool_name(name)
        valid_url = _validate_pg_url(database_url)
        eng = _build_pg_engine(valid_url, echo)
        factory = async_sessionmaker(eng, class_=AsyncSession, expire_on_commit=False)
        entry = AuxPoolEntry(
            name=clean_name,
            engine=eng,
            session_factory=factory,
            table_names=frozenset(t.strip() for t in table_names if t.strip()),
        )
        with self._lock:
            self._aux_pools[clean_name] = entry
        logger.info(f"Registered auxiliary PostgreSQL pool '{clean_name}' ({sanitize_db_url(valid_url)})")
        return entry

    def has_aux_pool(self, name: str) -> bool:
        return name.strip().lower() in self._aux_pools

    def aux_session_factory(self, name: str) -> async_sessionmaker[AsyncSession]:
        entry = self._aux_pools.get(name.strip().lower())
        if entry is not None:
            return entry.session_factory
        return self.session_factory

    @property
    def is_initialized(self) -> bool:
        return self._session_factory is not None

    @property
    def engine(self) -> AsyncEngine:
        if self._engine is None:
            raise ExternalServiceError("database", "Database engine not initialized")
        return self._engine

    @property
    def session_factory(self) -> async_sessionmaker[AsyncSession]:
        if self._session_factory is None:
            raise ExternalServiceError("database", "Database session factory not initialized")
        return self._session_factory

    @property
    def has_read_replicas(self) -> bool:
        return bool(self._read_factories)

    @property
    def read_session_factory(self) -> async_sessionmaker[AsyncSession]:
        if not self._read_factories:
            return self.session_factory
        idx = next(self._read_counter) % len(self._read_factories)
        return self._read_factories[idx]

    @property
    def has_shards(self) -> bool:
        return bool(self._shard_factories)

    @property
    def shard_count(self) -> int:
        return len(self._shard_factories)

    def shard_index_for(self, shard_key: str) -> int:
        if not self._shard_factories:
            return 0
        return compute_shard_index(shard_key, len(self._shard_factories))

    def shard_session_factory(
        self,
        shard_key: str | None = None,
        *,
        read_only: bool = False,
    ) -> async_sessionmaker[AsyncSession]:
        if self._shard_factories and shard_key is not None:
            return self._shard_factories[self.shard_index_for(shard_key)]
        if read_only:
            return self.read_session_factory
        return self.session_factory

    def shard_factories(
        self,
        *,
        read_only: bool = False,
    ) -> tuple[async_sessionmaker[AsyncSession], ...]:
        if self._shard_factories:
            return self._shard_factories
        return (self.read_session_factory if read_only else self.session_factory,)

    @property
    def orphans(self) -> list[str]:
        return list(self._migrator.last_orphans) if self._migrator is not None else []

    async def create_tables(self, domain_root: str = "src/db/domain") -> None:
        tables = active_tables(domain_root)
        async with self.engine.begin() as conn:
            await conn.run_sync(lambda sync_conn: Base.metadata.create_all(sync_conn, tables=tables))
        for aux in list(self._aux_pools.values()):
            selected = _select_tables(tables, aux.table_names)
            if not selected:
                continue
            aux_meta = clone_standalone_metadata(selected)
            async with aux.engine.begin() as conn:
                await conn.run_sync(aux_meta.create_all)
        if self._shard_engines and self._shard_table_names:
            selected_shards = _select_tables(tables, self._shard_table_names)
            if selected_shards:
                shard_meta = clone_standalone_metadata(selected_shards)
                for shard_engine in self._shard_engines:
                    async with shard_engine.begin() as conn:
                        await conn.run_sync(shard_meta.create_all)
        logger.info("PostgreSQL tables verified & created")

    async def migrate(self, domain_root: str = "src/db/domain") -> dict[str, list[str]]:
        if self._migrator is None:
            raise ExternalServiceError("database", "Database migrator not initialized")
        results = await self._migrator.run(domain_root=domain_root)
        logger.info(f"Database schema migrations complete: {results}")
        return results

    async def prune_orphans(self, domain_root: str = "src/db/domain") -> list[str]:
        if self._migrator is None:
            raise ExternalServiceError("database", "Database migrator not initialized")
        return await self._migrator.prune_orphans(domain_root=domain_root)

    async def get_session(self) -> AsyncGenerator[AsyncSession, None]:
        factory = self.session_factory
        async with factory() as session:
            try:
                yield session
            except Exception:
                await session.rollback()
                raise

    @asynccontextmanager
    async def session_scope(self) -> AsyncGenerator[AsyncSession, None]:
        factory = self.session_factory
        async with factory() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    @asynccontextmanager
    async def read_session_scope(self) -> AsyncGenerator[AsyncSession, None]:
        factory = self.read_session_factory
        async with factory() as session:
            yield session

    async def _ping_engine(self, eng: AsyncEngine) -> bool:
        try:
            async with eng.connect() as conn:
                res = await conn.execute(text("SELECT 1"))
                return res.scalar_one() == 1
        except Exception as err:
            logger.warning(f"Database ping failed: {err}")
            return False

    async def ping(self) -> bool:
        if self._engine is None:
            return False
        return await self._ping_engine(self._engine)

    async def ping_all(self) -> dict[str, bool]:
        status: dict[str, bool] = {"primary": await self.ping()}
        for idx, eng in enumerate(self._read_engines):
            status[f"read_{idx}"] = await self._ping_engine(eng)
        for idx, eng in enumerate(self._shard_engines):
            status[f"shard_{idx}"] = await self._ping_engine(eng)
        for name, entry in sorted(self._aux_pools.items()):
            status[f"aux:{name}"] = await self._ping_engine(entry.engine)
        return status

    async def shutdown(self) -> None:
        with self._lock:
            engines: list[AsyncEngine] = []
            if self._engine is not None:
                engines.append(self._engine)
            engines.extend(self._read_engines)
            engines.extend(self._shard_engines)
            engines.extend(entry.engine for entry in self._aux_pools.values())
            self._engine = None
            self._session_factory = None
            self._migrator = None
            self._read_engines = ()
            self._read_factories = ()
            self._shard_engines = ()
            self._shard_factories = ()
            self._shard_table_names = frozenset()
            self._aux_pools.clear()
        for eng in engines:
            await eng.dispose()
        if engines:
            logger.info(f"PostgreSQL engines gracefully shut down (count={len(engines)})")


def get_db_manager() -> DatabaseManager:
    return DatabaseManager()


async def get_session() -> AsyncGenerator[AsyncSession, None]:
    mgr = get_db_manager()
    async for session in mgr.get_session():
        yield session


@asynccontextmanager
async def session_scope() -> AsyncGenerator[AsyncSession, None]:
    mgr = get_db_manager()
    async with mgr.session_scope() as session:
        yield session


def init_db(database_url: str, echo: bool = False) -> None:
    get_db_manager().initialize(database_url, echo=echo)


async def shutdown_db() -> None:
    await get_db_manager().shutdown()


async def create_tables(domain_root: str = "src/db/domain") -> None:
    await get_db_manager().create_tables(domain_root=domain_root)


async def ensure_schema_migrations(domain_root: str = "src/db/domain") -> dict[str, list[str]]:
    return await get_db_manager().migrate(domain_root=domain_root)
