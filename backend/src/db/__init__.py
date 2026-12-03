from __future__ import annotations
from typing import TypeVar
from .domain import resolve_domain_symbol
from .helpers import (
    Base, BaseStore, SchemaBranch, SchemaMigrator,
    active_tables, discover_branches, load_metadata, system_table_names,
)
from .manager import (
    DatabaseManager, create_tables, ensure_schema_migrations,
    get_db_manager, get_session, init_db, session_scope, shutdown_db,
)
from .system import (
    AuthSession, IdentityRepository, RevokedToken, RevokedTokenRecord,
    RevokedTokenRepository, SessionRepository, User, UserIdentity, UserRepository,
)

T = TypeVar("T")

__all__ = [
    # helpers
    "Base", "BaseStore", "SchemaBranch", "SchemaMigrator",
    "active_tables", "discover_branches", "load_metadata", "system_table_names",
    # manager.py
    "DatabaseManager", "create_tables", "ensure_schema_migrations",
    "get_db_manager", "get_session", "init_db", "session_scope", "shutdown_db",
    # system
    "AuthSession", "IdentityRepository", "RevokedToken", "RevokedTokenRecord",
    "RevokedTokenRepository", "SessionRepository", "User", "UserIdentity", "UserRepository",
]

def __getattr__(name: str) -> T:
    try:
        return resolve_domain_symbol(name)
    except AttributeError as exc:
        raise AttributeError(f"module 'src.db' has no attribute '{name}'") from exc
