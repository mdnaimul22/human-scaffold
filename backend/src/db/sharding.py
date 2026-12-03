from __future__ import annotations
import hashlib
from collections.abc import Sequence
from typing import TypeVar
from sqlalchemy import Column, ForeignKeyConstraint, Index, MetaData, Table, UniqueConstraint
from sqlalchemy.sql.elements import ColumnElement
from src.helpers import ValidationError

_T = TypeVar("_T")


def parse_url_list(raw: str) -> tuple[str, ...]:
    items = [part.strip() for part in raw.split(",") if part.strip()]
    return tuple(items)


def compute_shard_index(shard_key: str, shard_count: int) -> int:
    clean = shard_key.strip().lower()
    if not clean:
        raise ValidationError("Shard key is required for shard routing")
    if shard_count < 1:
        raise ValidationError("Shard count must be at least 1")
    digest = hashlib.blake2b(clean.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big") % shard_count


def _remap_index_expr(expr: ColumnElement[_T], table_cols: dict[str, Column[_T]]) -> ColumnElement[_T]:
    match expr:
        case Column():
            mapped = table_cols.get(expr.name)
            return mapped if mapped is not None else expr
        case _:
            return expr


def clone_standalone_metadata(source_tables: Sequence[Table]) -> MetaData:
    target_meta = MetaData()
    included_names = {tbl.name for tbl in source_tables}
    cloned_tables: dict[str, Table] = {}

    for src in source_tables:
        cols = [
            Column(
                col.name,
                col.type,
                primary_key=col.primary_key,
                nullable=col.nullable,
                default=col.default,
                server_default=col.server_default,
                unique=col.unique,
                index=False,
                autoincrement=col.autoincrement,
            )
            for col in src.columns
        ]
        cloned_tables[src.name] = Table(src.name, target_meta, *cols)

    for src in source_tables:
        dst = cloned_tables[src.name]
        for fkc in src.foreign_key_constraints:
            ref_table = fkc.referred_table.name
            if ref_table not in included_names:
                continue
            local_cols = [elem.parent.name for elem in fkc.elements]
            remote_cols = [f"{ref_table}.{elem.column.name}" for elem in fkc.elements]
            dst.append_constraint(
                ForeignKeyConstraint(
                    local_cols,
                    remote_cols,
                    name=fkc.name,
                    ondelete=fkc.ondelete,
                    onupdate=fkc.onupdate,
                )
            )
        for constraint in src.constraints:
            match constraint:
                case UniqueConstraint():
                    col_names = [col.name for col in constraint.columns]
                    if col_names:
                        dst.append_constraint(UniqueConstraint(*col_names, name=constraint.name))
                case _:
                    continue
        col_map = {col.name: col for col in dst.columns}
        for idx in src.indexes:
            if idx.name is None:
                continue
            remapped = [_remap_index_expr(expr, col_map) for expr in idx.expressions]
            dialect_opts = dict(idx.dialect_kwargs)
            Index(idx.name, *remapped, unique=bool(idx.unique), **dialect_opts)

    return target_meta
