import uuid
import pytest
import pytest_asyncio
from sqlalchemy import Column, MetaData, String, Table
from sqlalchemy.ext.asyncio import create_async_engine
from src.db.helpers.migrations import SchemaMigrator
from src.helpers import ValidationError
from tests.conftest import ensure_live_postgres


@pytest_asyncio.fixture
async def async_engine():
    pg_url = await ensure_live_postgres()
    engine = create_async_engine(pg_url, pool_pre_ping=True)
    yield engine
    await engine.dispose()


@pytest.mark.asyncio
async def test_schema_migrator_adds_missing_columns(async_engine):
    table_name = f"test_users_{uuid.uuid4().hex[:8]}"
    init_meta = MetaData()
    Table(
        table_name,
        init_meta,
        Column("id", String(32), primary_key=True),
        Column("username", String(50), nullable=False),
    )
    try:
        async with async_engine.begin() as conn:
            await conn.run_sync(init_meta.create_all)
            await conn.exec_driver_sql(f'INSERT INTO "{table_name}" (id, username) VALUES (\'u1\', \'alice\')')

        upgraded_meta = MetaData()
        Table(
            table_name,
            upgraded_meta,
            Column("id", String(32), primary_key=True),
            Column("username", String(50), nullable=False),
            Column("avatar_url", String(255), nullable=True),
            Column("tier", String(20), server_default="registered"),
        )

        migrator = SchemaMigrator(async_engine)
        applied = await migrator.run(upgraded_meta)

        assert table_name in applied
        assert f"{table_name}.avatar_url" in applied[table_name]
        assert f"{table_name}.tier" in applied[table_name]

        async with async_engine.connect() as conn:
            res = await conn.exec_driver_sql(
                f'SELECT id, username, avatar_url, tier FROM "{table_name}" WHERE id=\'u1\''
            )
            row = res.fetchone()
            assert row is not None
            assert row[0] == "u1"
            assert row[1] == "alice"
            assert row[2] is None
            assert row[3] == "registered"

        applied_again = await migrator.run(upgraded_meta)
        assert applied_again == {}
    finally:
        async with async_engine.begin() as conn:
            await conn.exec_driver_sql(f'DROP TABLE IF EXISTS "{table_name}"')


@pytest.mark.asyncio
async def test_schema_migrator_rejects_invalid_identifier(async_engine):
    migrator = SchemaMigrator(async_engine)
    with pytest.raises(ValidationError):
        migrator._build_alter_sql("users; DROP TABLE x;--", "col", "TEXT", "")
