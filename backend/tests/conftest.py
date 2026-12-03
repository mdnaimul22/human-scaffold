from __future__ import annotations
import os
import sys
from pathlib import Path
from urllib.parse import urlparse
import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

INITIALIZE_DIR = Path(__file__).resolve().parent.parent
if str(INITIALIZE_DIR) not in sys.path:
    sys.path.insert(0, str(INITIALIZE_DIR))

os.environ["APP_ENV"] = "testing"
os.environ["JWT_SECRET"] = "test-secret-key-for-automated-tests"

_PG_PROBE_CACHE: dict[str, bool] = {}


def _extract_db_name(url: str) -> str:
    parsed = urlparse(url.strip())
    return parsed.path.lstrip("/").strip()


def validate_safe_test_pg_url(raw_url: str, primary_url: str = "") -> str:
    clean = raw_url.strip()
    if not clean:
        raise ValueError("TEST_DATABASE_URL is not set; refusing to touch primary DATABASE_URL")
    if not clean.startswith("postgresql+asyncpg://"):
        raise ValueError("TEST_DATABASE_URL must use postgresql+asyncpg://")
    if primary_url and clean == primary_url.strip():
        raise ValueError("Refusing to run destructive DB tests against primary Settings.DATABASE_URL")
    db_name = _extract_db_name(clean).lower()
    if not db_name or "test" not in db_name:
        raise ValueError(
            f"Refusing to run destructive DB tests on non-test database '{db_name}' (database name must include 'test')"
        )
    return clean


def get_test_postgres_url() -> str:
    return os.environ.get("TEST_DATABASE_URL", "").strip()


async def ensure_live_postgres(url: str | None = None) -> str:
    from src.config import Settings
    raw = (url if url is not None else get_test_postgres_url()).strip()
    if not raw:
        pytest.skip("TEST_DATABASE_URL not set — refusing to touch primary DATABASE_URL")
    try:
        target = validate_safe_test_pg_url(raw, primary_url=Settings.DATABASE_URL)
    except ValueError as err:
        pytest.fail(str(err))
    if target in _PG_PROBE_CACHE:
        if not _PG_PROBE_CACHE[target]:
            pytest.skip(f"PostgreSQL test DB unavailable at {target.rsplit('@', 1)[-1]}")
        return target
    engine = create_async_engine(target, pool_pre_ping=True, connect_args={"timeout": 2})
    try:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        _PG_PROBE_CACHE[target] = True
        return target
    except Exception:
        _PG_PROBE_CACHE[target] = False
        pytest.skip(f"PostgreSQL test DB unavailable at {target.rsplit('@', 1)[-1]}")
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def setup_test_database():
    pg_url = await ensure_live_postgres()
    try:
        from src.routers.auth import _register_limiter, _login_limiter, _reset_limiter
        _register_limiter.reset()
        _login_limiter.reset()
        _reset_limiter.reset()
    except (ImportError, ModuleNotFoundError):
        pass

    from src.db import Base, DatabaseManager, create_tables, init_db, shutdown_db

    DatabaseManager.reset_instance()
    init_db(pg_url)
    mgr = DatabaseManager()
    async with mgr.engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await create_tables()
    yield
    async with mgr.engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await shutdown_db()
    DatabaseManager.reset_instance()


@pytest_asyncio.fixture
async def client(setup_test_database):
    from httpx import AsyncClient, ASGITransport
    from main import app
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://testserver") as ac:
        yield ac


@pytest_asyncio.fixture
async def db_session(setup_test_database):
    from src.db import get_session
    async for session in get_session():
        yield session
