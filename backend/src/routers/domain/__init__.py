from __future__ import annotations
import importlib
from typing import TypeVar
from fastapi import APIRouter
from src.config import is_dir, is_file, list_files

T = TypeVar("T")
_DOMAIN_PACKAGE = "src.routers.domain"
_DOMAIN_ROOT = "src/routers/domain"


def domain_routers(domain_root: str = _DOMAIN_ROOT) -> list[APIRouter]:
    if not is_dir(domain_root):
        return []
    routers: list[APIRouter] = []
    seen: set[int] = set()
    for entry in sorted(list_files(domain_root, "*"), key=lambda e: e.name):
        if entry.name.startswith("_"):
            continue
        rel = f"{domain_root}/{entry.name}"
        mod = None
        if is_file(rel) and entry.suffix == ".py":
            mod = importlib.import_module(f"{_DOMAIN_PACKAGE}.{entry.stem}")
        elif is_dir(rel) and is_file(f"{rel}/__init__.py"):
            mod = importlib.import_module(f"{_DOMAIN_PACKAGE}.{entry.name}")
        if mod is None:
            continue
        direct = mod.__dict__.get("router")
        match direct:
            case APIRouter() as r if id(r) not in seen:
                seen.add(id(r))
                routers.append(r)
                continue
            case _:
                pass
        for val in mod.__dict__.values():
            match val:
                case APIRouter() as r if id(r) not in seen:
                    seen.add(id(r))
                    routers.append(r)
                case _:
                    pass
    return routers


def resolve_domain_symbol(name: str, domain_root: str = _DOMAIN_ROOT) -> T:
    if not is_dir(domain_root):
        raise AttributeError(f"module '{_DOMAIN_PACKAGE}' has no attribute '{name}'")
    for entry in sorted(list_files(domain_root, "*"), key=lambda e: e.name):
        if entry.name.startswith("_"):
            continue
        rel = f"{domain_root}/{entry.name}"
        if is_file(rel) and entry.suffix == ".py":
            mod = importlib.import_module(f"{_DOMAIN_PACKAGE}.{entry.stem}")
            if entry.stem == name:
                res_mod: T = mod
                return res_mod
            if name in mod.__dict__:
                res: T = mod.__dict__[name]
                return res
        elif is_dir(rel) and is_file(f"{rel}/__init__.py"):
            pkg = importlib.import_module(f"{_DOMAIN_PACKAGE}.{entry.name}")
            if entry.name == name:
                res_pkg: T = pkg
                return res_pkg
            if name in pkg.__dict__:
                res_val: T = pkg.__dict__[name]
                return res_val
    raise AttributeError(f"module '{_DOMAIN_PACKAGE}' has no attribute '{name}'")


def __getattr__(name: str) -> T:
    return resolve_domain_symbol(name)


__all__ = ["domain_routers", "resolve_domain_symbol"]
