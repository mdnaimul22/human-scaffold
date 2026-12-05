from __future__ import annotations
from unittest.mock import AsyncMock, MagicMock, patch
import pytest
from sqlalchemy import Column, ForeignKey, Index, Integer, MetaData, String, Table, UniqueConstraint
from sqlalchemy.dialects import postgresql
from src.config import Settings
from src.db import (
    DatabaseManager,
    SchemaMigrator,
    clone_standalone_metadata,
    compute_shard_index,
    parse_url_list,
    sanitize_db_url,
)
from src.db.helpers.migrations import _INTERNAL_TABLES, _quote_sql_default
from src.helpers import ExternalServiceError, ValidationError


@pytest.fixture(autouse=True)
def _reset_db_singleton() -> None:
    DatabaseManager.reset_instance()
    yield
    DatabaseManager.reset_instance()


def test_postgres_settings_loaded_and_zero_sqlite() -> None:
    assert Settings.DATABASE_URL.startswith("postgresql+asyncpg://")
    assert "sqlite" not in Settings.DATABASE_URL.lower()
    assert "gptgov" not in Settings.DATABASE_URL.lower()
    assert Settings.DATABASE_POOL_SIZE >= 1
    assert Settings.DATABASE_MAX_OVERFLOW >= 0
    assert Settings.DATABASE_POOL_TIMEOUT_SEC >= 1.0
    assert Settings.DATABASE_POOL_RECYCLE_SEC >= 60
    assert Settings.DATABASE_STATEMENT_TIMEOUT_MS >= 0
    assert isinstance(Settings.DATABASE_USE_PGBOUNCER, bool)


@pytest.mark.asyncio
async def test_strict_postgres_url_guard_and_sanitization() -> None:
    assert sanitize_db_url("postgresql+asyncpg://app:secret@127.0.0.1:5432/app") == "127.0.0.1:5432/app"
    assert sanitize_db_url("postgresql+asyncpg://127.0.0.1:5432/mydb") == "127.0.0.1:5432/mydb"

    mgr = DatabaseManager()
    for bad_url in (
        "",
        "sqlite+aiosqlite:///./data/app.db",
        "sqlite+aiosqlite:///:memory:",
        "sqlite:///test.db",
        "mysql+aiomysql://root:pass@localhost/db",
        "postgresql://user:pass@localhost/db",
    ):
        with pytest.raises(ValidationError):
            await mgr.start(bad_url)


@pytest.mark.asyncio
async def test_postgres_engine_topology_read_replicas_shards_and_aux_pools() -> None:
    mgr = DatabaseManager()
    await mgr.start(
        "postgresql+asyncpg://app:secret@127.0.0.1:5432/primary_db",
        read_urls=(
            "postgresql+asyncpg://app:secret@127.0.0.1:5433/read_0",
            "postgresql+asyncpg://app:secret@127.0.0.1:5434/read_1",
        ),
        shard_urls=(
            "postgresql+asyncpg://app:secret@127.0.0.1:5440/shard_0",
            "postgresql+asyncpg://app:secret@127.0.0.1:5441/shard_1",
        ),
    )
    assert mgr.engine.dialect.name == "postgresql"
    assert mgr.engine.dialect.driver == "asyncpg"
    assert mgr.has_read_replicas is True
    assert mgr.has_shards is True
    assert mgr.shard_count == 2

    f1 = mgr.read_session_factory
    f2 = mgr.read_session_factory
    f3 = mgr.read_session_factory
    assert f1 is not f2
    assert f1 is f3

    idx_a = mgr.shard_index_for("tenant-alpha")
    assert 0 <= idx_a < 2
    assert mgr.shard_index_for("tenant-alpha") == idx_a
    assert mgr.shard_session_factory("tenant-alpha") in mgr.shard_factories()

    tables = mgr.register_shard_tables(("orders", "order_items"))
    assert tables == frozenset({"orders", "order_items"})

    aux = mgr.register_aux_pool(
        "audit",
        "postgresql+asyncpg://app:secret@127.0.0.1:5435/audit_db",
        table_names=("audit_events",),
    )
    assert aux.name == "audit"
    assert mgr.has_aux_pool("audit") is True
    assert mgr.aux_session_factory("audit") is aux.session_factory
    assert mgr.aux_session_factory("unknown_pool") is mgr.session_factory

    with pytest.raises(ValidationError):
        mgr.register_aux_pool("primary", "postgresql+asyncpg://app:app@127.0.0.1:5435/x")
    with pytest.raises(ValidationError):
        mgr.register_aux_pool("BAD POOL!", "postgresql+asyncpg://app:app@127.0.0.1:5435/x")

    with patch.object(mgr, "_ping_engine", new_callable=AsyncMock, return_value=True):
        status = await mgr.ping_all()
    assert status == {
        "primary": True,
        "read_0": True,
        "read_1": True,
        "shard_0": True,
        "shard_1": True,
        "aux:audit": True,
    }

    await mgr.stop()
    with pytest.raises(ExternalServiceError):
        _ = mgr.engine
    assert mgr.has_read_replicas is False
    assert mgr.has_shards is False
    assert mgr.has_aux_pool("audit") is False


@pytest.mark.asyncio
async def test_pgbouncer_and_statement_timeout_connect_args(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(Settings, "DATABASE_USE_PGBOUNCER", True)
    monkeypatch.setattr(Settings, "DATABASE_STATEMENT_TIMEOUT_MS", 12000)

    captured_kwargs: dict[str, object] = {}

    def _fake_create_engine(url: str, **kwargs: object) -> MagicMock:
        captured_kwargs.update(kwargs)
        eng = MagicMock()
        eng.dialect.name = "postgresql"
        return eng

    with patch("src.db.manager.create_async_engine", side_effect=_fake_create_engine):
        mgr = DatabaseManager()
        await mgr.start("postgresql+asyncpg://app:app@127.0.0.1:6432/app")

    connect_args = captured_kwargs.get("connect_args")
    assert connect_args == {
        "statement_cache_size": 0,
        "server_settings": {"statement_timeout": "12000"},
    }
    assert captured_kwargs.get("pool_size") == Settings.DATABASE_POOL_SIZE
    assert captured_kwargs.get("max_overflow") == Settings.DATABASE_MAX_OVERFLOW
    assert captured_kwargs.get("pool_recycle") == Settings.DATABASE_POOL_RECYCLE_SEC


def test_sharding_helpers_and_standalone_metadata_cloning() -> None:
    assert parse_url_list(" a , , b , c ") == ("a", "b", "c")
    assert parse_url_list("") == ()

    assert compute_shard_index("Alpha", 4) == compute_shard_index(" alpha ", 4)
    with pytest.raises(ValidationError):
        compute_shard_index("   ", 4)
    with pytest.raises(ValidationError):
        compute_shard_index("alpha", 0)

    src_meta = MetaData()
    users = Table("users", src_meta, Column("id", String(32), primary_key=True))
    orders = Table(
        "orders",
        src_meta,
        Column("id", String(32), primary_key=True),
        Column("user_id", String(32), ForeignKey("users.id"), nullable=False),
        Column("code", String(32), nullable=False),
        UniqueConstraint("code", name="uq_orders_code"),
    )
    items = Table(
        "order_items",
        src_meta,
        Column("id", String(32), primary_key=True),
        Column("order_id", String(32), ForeignKey("orders.id", ondelete="CASCADE"), nullable=False),
        Column("qty", Integer, nullable=False),
    )
    Index("ix_order_items_order_id", items.c.order_id)

    cloned = clone_standalone_metadata((orders, items))
    assert set(cloned.tables.keys()) == {"orders", "order_items"}
    assert "users" not in cloned.tables
    assert len(cloned.tables["orders"].foreign_key_constraints) == 0
    assert len(cloned.tables["order_items"].foreign_key_constraints) == 1
    assert any(idx.name == "ix_order_items_order_id" for idx in cloned.tables["order_items"].indexes)


def test_schema_migrator_postgres_ddl_and_zero_sqlite_internals() -> None:
    assert "sqlite_sequence" not in _INTERNAL_TABLES
    assert "alembic_version" in _INTERNAL_TABLES

    assert _quote_sql_default("NOW()") == "CURRENT_TIMESTAMP"
    assert _quote_sql_default("CURRENT_TIMESTAMP") == "CURRENT_TIMESTAMP"
    assert _quote_sql_default("42") == "42"
    assert _quote_sql_default("active") == "'active'"

    migrator = SchemaMigrator(MagicMock())
    pg_type = String(20).compile(dialect=postgresql.dialect())
    sql = migrator._build_alter_sql("users", "tier", str(pg_type), "'registered'")
    assert sql == 'ALTER TABLE "users" ADD COLUMN "tier" VARCHAR(20) DEFAULT \'registered\''

    drop_sql = migrator._build_drop_sql("old_domain_table")
    assert drop_sql == 'DROP TABLE IF EXISTS "old_domain_table"'

    with pytest.raises(ValidationError):
        migrator._build_alter_sql("users; DROP TABLE x;--", "col", "TEXT", "")
    with pytest.raises(ValidationError):
        migrator._build_drop_sql("bad-table-name!")


def test_test_db_safety_guard_protects_original_database() -> None:
    from tests.conftest import validate_safe_test_pg_url

    primary = "postgresql+asyncpg://app:app@127.0.0.1:5432/app"
    with pytest.raises(ValueError):
        validate_safe_test_pg_url("", primary_url=primary)
    with pytest.raises(ValueError):
        validate_safe_test_pg_url(primary, primary_url=primary)
    with pytest.raises(ValueError):
        validate_safe_test_pg_url("postgresql+asyncpg://app:app@127.0.0.1:5432/production", primary_url=primary)

    safe = validate_safe_test_pg_url("postgresql+asyncpg://app:app@127.0.0.1:5432/app_test", primary_url=primary)
    assert safe.endswith("/app_test")

