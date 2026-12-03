from __future__ import annotations
import importlib
from pydantic_settings import BaseSettings
from src.config.files import is_dir, is_file, list_files

_DOMAIN_PACKAGE = "src.config.domain"
_DOMAIN_ROOT = "src/config/domain"


def discover_domain_settings(domain_root: str = _DOMAIN_ROOT) -> list[type[BaseSettings]]:
    if not is_dir(domain_root):
        return []
    discovered: list[type[BaseSettings]] = []
    seen: set[type[BaseSettings]] = set()
    for entry in sorted(list_files(domain_root, "*.py"), key=lambda e: e.name):
        if entry.name.startswith("_") or not is_file(f"{domain_root}/{entry.name}"):
            continue
        mod = importlib.import_module(f"{_DOMAIN_PACKAGE}.{entry.stem}")
        for val in mod.__dict__.values():
            match val:
                case type() as cls if BaseSettings in cls.__mro__ and cls is not BaseSettings and cls not in seen:
                    seen.add(cls)
                    discovered.append(cls)
                case _:
                    pass
    return discovered


__all__ = ["discover_domain_settings"]

