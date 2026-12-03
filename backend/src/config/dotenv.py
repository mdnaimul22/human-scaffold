from __future__ import annotations
import os
import re
from pathlib import Path

from . import files
from .paths import PROJECT_ROOT

_DEFAULT_ENV_DIR: str = "env"
_DEFAULT_DOTENV_PATH: str = "env/.env"
_DEFAULT_DOTENV_EXAMPLE_PATH: str = "env/.env.example"
_IGNORED_ENV_NAMES: frozenset[str] = frozenset({".git", ".gitignore", ".gitkeep", ".DS_Store"})


def _env_root(env_dir: str | Path | None = None) -> Path:
    if env_dir is None:
        return PROJECT_ROOT / _DEFAULT_ENV_DIR
    match env_dir:
        case Path():
            return env_dir
        case str():
            return PROJECT_ROOT.safe_resolve(env_dir)


def discover_env_files(env_dir: str | Path | None = None) -> tuple[str, ...]:
    root = _env_root(env_dir)
    if not root.is_dir():
        return ()
    entries = [
        entry for entry in sorted(root.iterdir(), key=lambda p: p.name)
        if entry.is_file() and not entry.name.endswith(".example") and entry.name not in _IGNORED_ENV_NAMES
    ]
    ordered = sorted(entries, key=lambda p: (0 if p.name == ".env" else 1, p.name))
    return tuple(str(entry) for entry in ordered)


def seed_env_files(env_dir: str | Path | None = None) -> list[str]:
    root = _env_root(env_dir)
    if not root.is_dir():
        return []
    seeded: list[str] = []
    for entry in sorted(root.iterdir(), key=lambda p: p.name):
        if not entry.is_file() or not entry.name.endswith(".example"):
            continue
        target_name = entry.name.removesuffix(".example")
        if not target_name or target_name in _IGNORED_ENV_NAMES:
            continue
        target_path = root / target_name
        if target_path.exists():
            continue
        try:
            target_path.write_text(entry.read_text(encoding="utf-8"), encoding="utf-8")
            seeded.append(str(target_path))
        except OSError:
            continue
    return seeded


def parse_env_dict(path: str) -> dict[str, str]:
    if not files.exists(path):
        return {}
    result: dict[str, str] = {}
    for line in files.read_text(path).splitlines():
        clean = line.strip()
        if not clean or clean.startswith("#") or "=" not in clean:
            continue
        key, _, val = clean.partition("=")
        k = key.strip()
        v = val.strip().strip('"').strip("'")
        if k:
            result[k] = v
    return result


def load_dotenv(*paths: str, override: bool = False) -> None:
    merged: dict[str, str] = {}
    if paths:
        for p in paths:
            if files.exists(p):
                merged.update(parse_env_dict(p))
            elif p == _DEFAULT_DOTENV_PATH and files.exists(_DEFAULT_DOTENV_EXAMPLE_PATH):
                try:
                    files.write_text(p, files.read_text(_DEFAULT_DOTENV_EXAMPLE_PATH))
                    merged.update(parse_env_dict(p))
                except OSError:
                    pass
    else:
        seed_env_files()
        for p in discover_env_files():
            merged.update(parse_env_dict(p))
    for key, value in merged.items():
        if override:
            os.environ[key] = value
        else:
            os.environ.setdefault(key, value)


def set_value(key: str, value: str, path: str = _DEFAULT_DOTENV_PATH) -> None:
    content = files.read_text(path) if files.exists(path) else ""
    lines = content.splitlines()
    found = False
    new_lines: list[str] = []
    for line in lines:
        if re.match(rf"^\s*{re.escape(key)}\s*=", line):
            new_lines.append(f"{key}={value}")
            found = True
        else:
            new_lines.append(line)
    if not found:
        new_lines.append(f"{key}={value}")
    files.write_text(path, "\n".join(new_lines) + "\n")
    os.environ[key] = value


def get_value(key: str, default: str = "") -> str:
    return os.environ.get(key, default)


def sync_process_env(key: str, value: str) -> None:
    os.environ[key] = value


def remove_value(key: str, path: str = _DEFAULT_DOTENV_PATH) -> None:
    if not files.exists(path):
        return
    lines = files.read_text(path).splitlines()
    new_lines = [l for l in lines if not re.match(rf"^\s*{re.escape(key)}\s*=", l)]
    files.write_text(path, "\n".join(new_lines) + "\n")
    os.environ.pop(key, None)
