from __future__ import annotations
import importlib
from typing import TypeVar
from src.config import is_dir, is_file, list_files

T = TypeVar("T")
_DOMAIN_PACKAGE = "src.providers.domain"
_DOMAIN_ROOT = "src/providers/domain"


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
