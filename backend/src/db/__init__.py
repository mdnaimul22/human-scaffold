from __future__ import annotations
from typing import TypeVar
from .domain import resolve_domain_symbol
from .helpers import (
    Base,
    BaseStore,
    SchemaBranch,
    SchemaMigrator,
    active_tables,
    discover_branches,
    load_metadata,
    system_table_names,
)
from .manager import (
    AuxPoolEntry,
    DatabaseManager,
    create_tables,
    ensure_schema_migrations,
    get_db_manager,
    get_session,
    init_db,
    sanitize_db_url,
    session_scope,
    shutdown_db,
)
from .sharding import clone_standalone_metadata, compute_shard_index, parse_url_list
from .system import (
    AuthSession,
    IdentityRepository,
    Job,
    JobRepository,
    RevokedToken,
    RevokedTokenRecord,
    RevokedTokenRepository,
    SessionRepository,
    User,
    UserIdentity,
    UserRepository,
)

T = TypeVar("T")

__all__ = [
    # helpers
    "Base",
    "BaseStore",
    "SchemaBranch",
    "SchemaMigrator",
    "active_tables",
    "discover_branches",
    "load_metadata",
    "system_table_names",
    # manager.py
    "AuxPoolEntry",
    "DatabaseManager",
    "create_tables",
    "ensure_schema_migrations",
    "get_db_manager",
    "get_session",
    "init_db",
    "sanitize_db_url",
    "session_scope",
    "shutdown_db",
    # sharding.py
    "clone_standalone_metadata",
    "compute_shard_index",
    "parse_url_list",
    # system
    "AuthSession",
    "IdentityRepository",
    "Job",
    "JobRepository",
    "RevokedToken",
    "RevokedTokenRecord",
    "RevokedTokenRepository",
    "SessionRepository",
    "User",
    "UserIdentity",
    "UserRepository",
]


def __getattr__(name: str) -> T:
    try:
        return resolve_domain_symbol(name)
    except AttributeError as exc:
        raise AttributeError(f"module 'src.db' has no attribute '{name}'") from exc
