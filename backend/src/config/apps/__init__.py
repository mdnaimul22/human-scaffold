from __future__ import annotations
import importlib
from pydantic_settings import BaseSettings
from src.config.files import is_dir, is_file, list_files

_APPS_PACKAGE = "src.config.apps"
_APPS_ROOT = "src/config/apps"


def discover_app_settings(apps_root: str = _APPS_ROOT) -> list[type[BaseSettings]]:
    if not is_dir(apps_root):
        return []
    discovered: list[type[BaseSettings]] = []
    seen: set[type[BaseSettings]] = set()
    for entry in sorted(list_files(apps_root, "*.py"), key=lambda e: e.name):
        if entry.name.startswith("_") or not is_file(f"{apps_root}/{entry.name}"):
            continue
        mod = importlib.import_module(f"{_APPS_PACKAGE}.{entry.stem}")
        for val in mod.__dict__.values():
            match val:
                case type() as cls if BaseSettings in cls.__mro__ and cls is not BaseSettings and cls not in seen:
                    seen.add(cls)
                    discovered.append(cls)
                case _:
                    pass
    return discovered


__all__ = ["discover_app_settings"]
