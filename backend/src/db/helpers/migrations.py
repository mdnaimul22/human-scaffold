from __future__ import annotations
import re
from typing import Protocol, cast
from sqlalchemy import MetaData, Table, inspect
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from src.config import Settings, setup_logger
from src.db.helpers.base import Base
from src.db.helpers.registry import active_tables, system_table_names
from src.helpers import ValidationError

logger = setup_logger(Settings.LOG_DIR / "db.log", name="db.migrations")
_IDENTIFIER_PATTERN = re.compile(r"^[a-zA-Z0-9_]+$")
_INTERNAL_TABLES: frozenset[str] = frozenset({"alembic_version"})
_SQL_LITERALS: frozenset[str] = frozenset(
    {"CURRENT_TIMESTAMP", "CURRENT_DATE", "CURRENT_TIME", "NULL", "TRUE", "FALSE"}
)


def _quote_sql_default(raw: str) -> str:
    stripped = raw.strip()
    if stripped.upper() == "NOW()":
        return "CURRENT_TIMESTAMP"
    if stripped.upper() in _SQL_LITERALS:
        return stripped
    if len(stripped) >= 2 and stripped[0] == "'" and stripped[-1] == "'":
        return stripped
    if stripped and (stripped.isdigit() or (stripped[0] == "-" and stripped[1:].isdigit())):
        return stripped
    escaped = raw.replace("'", "''")
    return f"'{escaped}'"


class InspectorProtocol(Protocol):
    def has_table(self, table_name: str) -> bool: ...
    def get_table_names(self) -> list[str]: ...
    def get_columns(self, table_name: str) -> list[dict[str, str]]: ...


class SchemaMigrator:
    def __init__(self, engine: AsyncEngine) -> None:
        self.engine = engine
        self.last_orphans: list[str] = []

    def _get_existing_columns(self, sync_conn: Connection, table_name: str) -> set[str]:
        insp = cast(InspectorProtocol, inspect(sync_conn))
        if not insp.has_table(table_name):
            return set()
        return {col["name"] for col in insp.get_columns(table_name)}

    def _get_existing_tables(self, sync_conn: Connection) -> set[str]:
        insp = cast(InspectorProtocol, inspect(sync_conn))
        return set(insp.get_table_names())

    def _resolve_default_clause(self, table: Table, col_name: str) -> str:
        col = table.columns[col_name]
        if col.server_default is not None:
            return _quote_sql_default(str(col.server_default.arg))
        if col.default is not None and col.default.is_scalar:
            val = col.default.arg
            if type(val) is str:
                return _quote_sql_default(val)
            if type(val) is bool:
                return "TRUE" if val else "FALSE"
            return str(val)
        return ""

    def _build_alter_sql(
        self,
        table_name: str,
        col_name: str,
        col_type: str,
        default_clause: str,
    ) -> str:
        if not _IDENTIFIER_PATTERN.match(table_name) or not _IDENTIFIER_PATTERN.match(col_name):
            raise ValidationError(f"Invalid identifier: {table_name}.{col_name}")
        tokens = ["ALTER", "TABLE", f'"{table_name}"', "ADD", "COLUMN", f'"{col_name}"', col_type]
        if default_clause:
            tokens.extend(["DEFAULT", default_clause])
        return " ".join(tokens)

    def _build_drop_sql(self, table_name: str) -> str:
        if not _IDENTIFIER_PATTERN.match(table_name):
            raise ValidationError(f"Invalid table identifier: {table_name}")
        tokens = ["DROP", "TABLE", "IF", "EXISTS", f'"{table_name}"']
        return " ".join(tokens)

    async def migrate_table(self, conn: AsyncConnection, table: Table) -> list[str]:
        applied: list[str] = []
        table_name = table.name
        existing_cols = await conn.run_sync(self._get_existing_columns, table_name)
        if not existing_cols:
            return applied
        dialect = conn.dialect
        for col in table.columns:
            if col.name in existing_cols:
                continue
            col_type = col.type.compile(dialect)
            default_clause = self._resolve_default_clause(table, col.name)
            sql = self._build_alter_sql(table_name, col.name, col_type, default_clause)
            await conn.exec_driver_sql(sql)
            applied.append(f"{table_name}.{col.name}")
            logger.info(f"Schema migration applied: {table_name}.{col.name} ({col_type})")
        return applied

    async def detect_orphans(self, conn: AsyncConnection, active_names: set[str]) -> list[str]:
        existing = await conn.run_sync(self._get_existing_tables)
        sys_names = system_table_names()
        orphans = sorted(existing - active_names - sys_names - _INTERNAL_TABLES)
        self.last_orphans = orphans
        if orphans:
            logger.warning(f"Orphan domain tables detected (domain removed from disk): {orphans}")
        return orphans

    async def prune_orphans(self, domain_root: str = "src/db/domain") -> list[str]:
        tables = active_tables(domain_root)
        active_names = {t.name for t in tables}
        dropped: list[str] = []
        async with self.engine.begin() as conn:
            orphans = await self.detect_orphans(conn, active_names)
            for table_name in orphans:
                sql = self._build_drop_sql(table_name)
                await conn.exec_driver_sql(sql)
                dropped.append(table_name)
                logger.info(f"Pruned orphan domain table: {table_name}")
            self.last_orphans = []
        return dropped

    async def run(
        self,
        metadata: MetaData | None = None,
        domain_root: str = "src/db/domain",
    ) -> dict[str, list[str]]:
        results: dict[str, list[str]] = {}
        custom_meta = metadata is not None and metadata is not Base.metadata
        async with self.engine.begin() as conn:
            if custom_meta and metadata is not None:
                for table_name, table in metadata.tables.items():
                    applied = await self.migrate_table(conn, table)
                    if applied:
                        results[table_name] = applied
                return results
            tables = active_tables(domain_root)
            existing_before = await conn.run_sync(self._get_existing_tables)
            await conn.run_sync(lambda sync_conn: Base.metadata.create_all(sync_conn, tables=tables))
            for table in tables:
                if table.name not in existing_before:
                    results[table.name] = [f"{table.name}.__created__"]
            for table in tables:
                applied = await self.migrate_table(conn, table)
                if applied:
                    results.setdefault(table.name, []).extend(applied)
            await self.detect_orphans(conn, {t.name for t in tables})
        return results
