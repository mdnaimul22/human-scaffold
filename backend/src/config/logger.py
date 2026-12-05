from __future__ import annotations

import json
import logging
import math
import os
import re
import sys
import threading
import time
import traceback
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler as FileHandler
from pathlib import Path
from typing import Any, Iterator

from .files import ensure_dir
from .paths import PROJECT_ROOT

_NOISY_LOGGERS: tuple[str, ...] = (
    "httpx", "openai", "anthropic", "httpcore",
    "urllib3", "asyncio", "multipart",
)

_RESERVED_ATTRS: frozenset[str] = frozenset({
    "name", "msg", "args", "levelname", "levelno",
    "pathname", "filename", "module", "exc_info",
    "exc_text", "stack_info", "lineno", "funcName",
    "created", "msecs", "relativeCreated", "thread",
    "threadName", "processName", "process", "message",
    "asctime", "taskName",
})
_TELEMETRY_FIELDS: frozenset[str] = frozenset({
    "request_id", "job_id", "user_id", "client_ip",
    "service", "endpoint", "duration_ms",
})
_RECORD_ATTRS: frozenset[str] = _RESERVED_ATTRS | _TELEMETRY_FIELDS

_lock = threading.Lock()
_registry: dict[str, logging.Logger] = {}
_file_handlers: dict[str, FileHandler] = {}
_configured_dirs: set[Path] = set()

request_id_ctx: ContextVar[str] = ContextVar("request_id", default="-")
telemetry_ctx: ContextVar[dict[str, Any]] = ContextVar("telemetry_ctx", default={})


class LogSanitizer:
    def __init__(self) -> None:
        self._rules = self._compile_rules()

    @staticmethod
    def _compile_rules() -> tuple[tuple[re.Pattern[str], str], ...]:
        prefix_guard = r"(?<![A-Za-z0-9_.\-])"
        boundary = r"(?=$|[/\\\s\"',;:)\]}])"
        raw_entries: list[tuple[str, str]] = []
        seen: set[str] = set()

        for candidate in (PROJECT_ROOT, PROJECT_ROOT.resolve()):
            text = str(candidate).rstrip("/\\")
            if text and text != "/" and text not in seen:
                seen.add(text)
                raw_entries.append((text, "<PROJECT_ROOT>"))

        try:
            home_path = Path.home()
            home_candidates = [home_path, home_path.resolve()]
        except RuntimeError:
            home_candidates = []

        for candidate in home_candidates:
            text = str(candidate).rstrip("/\\")
            if text and text != "/" and text not in seen:
                seen.add(text)
                raw_entries.append((text, "<HOME>"))

        raw_entries.sort(key=lambda item: len(item[0]), reverse=True)
        rules: list[tuple[re.Pattern[str], str]] = [
            (re.compile(rf"{prefix_guard}{re.escape(path_str)}{boundary}"), token)
            for path_str, token in raw_entries
        ]
        user_segment = r"[^/\s\"'\\,:;)\]}]+"
        rules.append((re.compile(rf"{prefix_guard}/(?:home|Users)/{user_segment}{boundary}"), "<HOME>"))
        return tuple(rules)

    def text(self, raw: str) -> str:
        if "/" not in raw and "\\" not in raw:
            return raw
        result = raw
        for pattern, replacement in self._rules:
            result = pattern.sub(replacement, result)
        return result

    def safe_str(self, val: Any) -> str:
        try:
            return str(val)
        except Exception:
            try:
                return repr(val)
            except Exception:
                return f"<{type(val).__name__} at {hex(id(val))}>"

    def key(self, raw_key: Any) -> str:
        match raw_key:
            case str():
                return self.text(raw_key)
            case _:
                return self.text(self.safe_str(raw_key))

    def value(self, val: Any) -> Any:
        match val:
            case str():
                return self.text(val)
            case Path():
                return self.text(str(val))
            case dict():
                return {self.key(k): self.value(v) for k, v in val.items()}
            case list() | tuple() | set() | frozenset():
                return [self.value(item) for item in val]
            case _:
                return val

    def json_default(self, val: Any) -> Any:
        match val:
            case Path():
                return self.text(str(val))
            case set() | frozenset():
                return [self.value(item) for item in val]
            case _:
                if hasattr(val, "isoformat"):
                    try:
                        return val.isoformat()
                    except Exception:
                        return self.text(self.safe_str(val))
                if hasattr(val, "value"):
                    raw_val = val.value
                    match raw_val:
                        case str():
                            return self.text(raw_val)
                        case _:
                            return raw_val
                return self.text(self.safe_str(val))

    def store(self, target: dict[str, Any], raw_key: Any, val: Any) -> None:
        safe_k = self.key(raw_key)
        try:
            json.dumps(val, default=self.json_default)
            target[safe_k] = self.value(val)
        except (TypeError, OverflowError, ValueError):
            target[safe_k] = self.text(self.safe_str(val))

    def __call__(self, raw: Any) -> Any:
        match raw:
            case str():
                return self.text(raw)
            case Path():
                return self.text(str(raw))
            case _:
                return self.value(raw)


sanitize_log = LogSanitizer()


@contextmanager
def job_context(job_id: str) -> Iterator[str]:
    token = request_id_ctx.set(job_id)
    token_tel = set_telemetry(job_id=job_id, request_id=job_id)
    try:
        yield job_id
    finally:
        request_id_ctx.reset(token)
        reset_telemetry(token_tel)


def get_telemetry() -> dict[str, Any]:
    return dict(telemetry_ctx.get())


def set_telemetry(**kwargs: Any) -> Any:
    if "request_id" in kwargs:
        raw_req = kwargs["request_id"]
        request_id_ctx.set("-" if raw_req is None else str(raw_req))
    current = dict(telemetry_ctx.get())
    for k, v in kwargs.items():
        if v is None:
            current.pop(k, None)
        else:
            current[k] = v
    return telemetry_ctx.set(current)


def reset_telemetry(token: Any) -> None:
    if token is not None:
        try:
            telemetry_ctx.reset(token)
        except (ValueError, RuntimeError):
            pass


class IdFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        for key, val in telemetry_ctx.get().items():
            if key not in _RESERVED_ATTRS and not hasattr(record, key):
                setattr(record, key, val)
        if not hasattr(record, "request_id"):
            record.request_id = request_id_ctx.get()
        return True


class Sanitizing(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return sanitize_log.text(super().format(record))


class Colored(Sanitizing):
    COLORS = {
        "DEBUG": "\033[36m",
        "INFO": "\033[32m",
        "WARNING": "\033[33m",
        "ERROR": "\033[31m",
        "CRITICAL": "\033[1;31m",
    }
    RESET = "\033[0m"

    def format(self, record: logging.LogRecord) -> str:
        orig = record.levelname
        padded = f"{orig:<5}"
        color = self.COLORS.get(orig)
        record.levelname = f"{color}{padded}{self.RESET}" if color else padded
        try:
            return super().format(record)
        finally:
            record.levelname = orig


class JsonFormatter(logging.Formatter):
    def _extract_metadata(self, record: logging.LogRecord) -> dict[str, Any]:
        metadata: dict[str, Any] = {}
        if hasattr(record, "metadata") and isinstance(record.metadata, dict):
            for k, v in record.metadata.items():
                sanitize_log.store(metadata, k, v)

        for key, val in record.__dict__.items():
            if key not in _RECORD_ATTRS and not key.startswith("_"):
                sanitize_log.store(metadata, key, val)
        return metadata

    def format(self, record: logging.LogRecord) -> str:
        try:
            msg = record.getMessage()
        except Exception:
            msg = str(record.msg)
        safe_msg = sanitize_log.text(msg)

        req_id = getattr(record, "request_id", None)
        if req_id == "-":
            req_id = None
        job_id = getattr(record, "job_id", None)
        if not job_id and req_id:
            job_id = req_id

        duration_ms = getattr(record, "duration_ms", None)
        if isinstance(duration_ms, (int, float)):
            if math.isnan(duration_ms) or math.isinf(duration_ms):
                duration_ms = None
            else:
                duration_ms = round(float(duration_ms), 3)
        else:
            duration_ms = None

        meta = self._extract_metadata(record)

        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "epoch": record.created,
            "level": record.levelname,
            "logger": record.name,
            "message": safe_msg,
            "request_id": req_id,
            "job_id": job_id,
            "user_id": getattr(record, "user_id", None),
            "client_ip": getattr(record, "client_ip", None),
            "service": getattr(record, "service", None),
            "endpoint": getattr(record, "endpoint", None),
            "duration_ms": duration_ms,
            "error": self._extract_error(record),
            "metadata": meta,
        }

        try:
            return json.dumps(payload, ensure_ascii=False, default=sanitize_log.json_default)
        except (TypeError, OverflowError, ValueError) as dump_err:
            fallback_payload = {
                "timestamp": payload["timestamp"],
                "epoch": record.created,
                "level": record.levelname,
                "logger": record.name,
                "message": sanitize_log.text(sanitize_log.safe_str(safe_msg)),
                "request_id": sanitize_log.safe_str(req_id) if req_id else None,
                "job_id": sanitize_log.safe_str(job_id) if job_id else None,
                "user_id": sanitize_log.safe_str(getattr(record, "user_id", None)) if getattr(record, "user_id", None) else None,
                "client_ip": sanitize_log.safe_str(getattr(record, "client_ip", None)) if getattr(record, "client_ip", None) else None,
                "service": sanitize_log.safe_str(getattr(record, "service", None)) if getattr(record, "service", None) else None,
                "endpoint": sanitize_log.safe_str(getattr(record, "endpoint", None)) if getattr(record, "endpoint", None) else None,
                "duration_ms": duration_ms,
                "error": {"type": "SerializationError", "message": sanitize_log.text(sanitize_log.safe_str(dump_err))},
                "metadata": {"raw_metadata": sanitize_log.text(sanitize_log.safe_str(record.__dict__.get("metadata")))},
            }
            return json.dumps(fallback_payload, ensure_ascii=False, default=sanitize_log.safe_str)

    def _extract_error(self, record: logging.LogRecord) -> dict[str, Any] | None:
        if record.exc_info:
            exc_type, exc_val, exc_tb = record.exc_info
            return {
                "type": getattr(exc_type, "__name__", "Exception") if exc_type else "Exception",
                "message": sanitize_log.text(sanitize_log.safe_str(exc_val)),
                "stack": sanitize_log.text("".join(traceback.format_exception(exc_type, exc_val, exc_tb))) if exc_tb else None,
            }
        if record.levelno >= logging.ERROR:
            try:
                msg = record.getMessage()
            except Exception:
                msg = str(record.msg)
            return {
                "type": record.levelname,
                "message": sanitize_log.text(msg),
                "stack": None,
            }
        return None


def _color_fmt() -> logging.Formatter:
    return Colored(
        fmt="%(asctime)s %(levelname)s [%(request_id)s] %(name)s %(message)s",
        datefmt="%d-%m-%y %H:%M:%S",
    )


def _plain_fmt() -> logging.Formatter:
    return Sanitizing(
        fmt="%(asctime)s %(levelname)-5s [%(request_id)s] %(name)s %(message)s",
        datefmt="%d-%m-%y %H:%M:%S",
    )


def _safe_symlink(target_name: str, link_path: Path) -> None:
    try:
        if link_path.is_symlink() or link_path.exists():
            return
        link_path.symlink_to(target_name)
    except OSError:
        pass


def _resolve_path(spec: str, root_log_dir: Path, default_base: str = "main.txt") -> tuple[Path, str, str, str]:
    raw = spec.strip()
    if raw.endswith(".txt") or raw.endswith(".log"):
        ext = raw[raw.rfind(".") :]
        stem = raw[: raw.rfind(".")]
    else:
        ext = ".txt"
        stem = raw
        raw = f"{stem}{ext}"

    mod_stem = stem
    for prefix in ("app.", "src.", "myproject."):
        if mod_stem.startswith(prefix):
            mod_stem = mod_stem[len(prefix) :]
            break

    if mod_stem.startswith("agent."):
        mod_stem = f"core.agents.{mod_stem[6:]}"

    parts = [p for p in mod_stem.split(".") if p]
    if len(parts) <= 1:
        dir_path = root_log_dir
        file_name = default_base if not parts else f"{parts[0]}{ext}"
        short_alias = file_name
        return dir_path, file_name, short_alias, stem

    dir_parts = parts[:-1]
    dir_path = root_log_dir
    for dp in dir_parts:
        dir_path = dir_path / dp

    full_filename = f"{'.'.join(dir_parts)}.{parts[-1]}{ext}"
    short_alias = f"{parts[-1]}{ext}"
    return dir_path, full_filename, short_alias, stem


def uvicorn_logging() -> None:
    try:
        import uvicorn.config

        fmt = "%(asctime)s %(levelname)s %(name)s %(message)s"
        datefmt = "%d-%m-%y %H:%M:%S"

        uv_cfg = uvicorn.config.LOGGING_CONFIG
        if "formatters" in uv_cfg:
            formatter_dict = {
                "()": "src.config.logger.Colored",
                "fmt": fmt,
                "datefmt": datefmt,
            }
            if "default" in uv_cfg["formatters"]:
                uv_cfg["formatters"]["default"] = dict(formatter_dict)
            if "access" in uv_cfg["formatters"]:
                uv_cfg["formatters"]["access"] = dict(formatter_dict)

        color_formatter = Colored(fmt=fmt, datefmt=datefmt)
        for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
            uv_logger = logging.getLogger(name)
            for handler in uv_logger.handlers:
                handler.setFormatter(color_formatter)
    except Exception as err:
        _ = str(err)


def _init_root(log_dir: Path, is_production: bool) -> None:
    if log_dir in _configured_dirs:
        return

    root = logging.getLogger()
    root.setLevel(logging.INFO if is_production else logging.DEBUG)

    for name in _NOISY_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)

    uvicorn_logging()
    ensure_dir(str(log_dir))
    _configured_dirs.add(log_dir)


class RotatingHandler(FileHandler):
    def __init__(
        self,
        file_path: Path | str,
        max_lines: int,
        threshold_lines: int | None = None,
        check_interval: int | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(str(file_path), **kwargs)
        self.max_lines = max_lines
        self.threshold_lines = threshold_lines if threshold_lines is not None else (max_lines + max(200, int(max_lines * 0.15)))
        self.check_interval = check_interval if check_interval is not None else min(50, max(1, (self.threshold_lines - self.max_lines) // 2))
        self._write_count = 0
        self.prune()

    def update_limits(self, max_lines: int, threshold_lines: int | None = None) -> None:
        self.max_lines = max_lines
        self.threshold_lines = threshold_lines if threshold_lines is not None else (max_lines + max(200, int(max_lines * 0.15)))
        self.check_interval = min(50, max(1, (self.threshold_lines - self.max_lines) // 2))
        self.prune()

    def emit(self, record: logging.LogRecord) -> None:
        super().emit(record)
        self._write_count += 1
        if self._write_count >= self.check_interval:
            self._write_count = 0
            self.prune()

    def prune(self) -> None:
        try:
            self.acquire()
            self.flush()
            if not os.path.exists(self.baseFilename):
                return
            with open(self.baseFilename, "r+", encoding="utf-8", errors="replace") as f:
                lines = f.readlines()
                if len(lines) >= self.threshold_lines:
                    keep = lines[-self.max_lines :]
                    f.seek(0)
                    f.writelines(keep)
                    f.truncate()
        except Exception as err:
            _ = str(err)
        finally:
            self.release()


def _create_handler(
    file_path: Path,
    is_prod: bool,
    formatter: logging.Formatter,
    max_bytes: int = 10 * 1024 * 1024,
    backup_count: int = 5,
    limit: int | None = None,
    threshold: int | None = None,
) -> FileHandler:
    key = str(file_path.resolve())
    if key in _file_handlers:
        existing = _file_handlers[key]
        if limit is not None:
            if isinstance(existing, RotatingHandler):
                existing.update_limits(limit, threshold)
                return existing
            bounded = RotatingHandler(
                file_path,
                max_lines=limit,
                threshold_lines=threshold,
                maxBytes=existing.maxBytes,
                backupCount=existing.backupCount,
                encoding="utf-8",
            )
            bounded.setLevel(existing.level)
            bounded.setFormatter(existing.formatter)
            for reg in _registry.values():
                if existing in reg.handlers:
                    idx = reg.handlers.index(existing)
                    reg.handlers[idx] = bounded
            existing.close()
            _file_handlers[key] = bounded
            return bounded
        return existing

    ensure_dir(str(file_path.parent))
    if limit is not None:
        handler: FileHandler = RotatingHandler(
            file_path,
            max_lines=limit,
            threshold_lines=threshold,
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
        )
    else:
        handler = FileHandler(
            file_path,
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
        )
    handler.setLevel(logging.INFO if is_prod else logging.DEBUG)
    handler.setFormatter(formatter)
    _file_handlers[key] = handler
    return handler


def setup_logger(
    boss_name: Path | str | None = None,
    his_name: str | None = None,
    *,
    log_path: Path | str | None = None,
    name: str | None = None,
    telemetry: bool = True,
    max_bytes: int = 10 * 1024 * 1024,
    backup_count: int = 5,
    limit: int | None = None,
    threshold: int | None = None,
) -> logging.Logger:
    if limit is not None and limit <= 0:
        raise ValueError("limit must be a positive integer")
    if threshold is not None:
        if limit is None:
            raise ValueError("threshold requires limit to be set")
        if threshold < limit:
            raise ValueError("threshold must be >= limit")

    if boss_name is None:
        if log_path is not None:
            boss_name = log_path
        elif name:
            boss_name = f"{name}.log"
        else:
            boss_name = "main.txt"

    if name:
        logger_key = str(name)
    elif his_name is not None:
        logger_key = _resolve_path(str(his_name), Path("logs"))[3]
    elif isinstance(boss_name, str) and not ("/" in boss_name or "\\" in boss_name):
        logger_key = _resolve_path(boss_name, Path("logs"))[3]
    else:
        logger_key = Path(str(boss_name)).stem

    if logger_key in _registry:
        return _registry[logger_key]

    with _lock:
        if logger_key in _registry:
            return _registry[logger_key]

        from .settings import Settings

        is_prod: bool = Settings.is_production
        log_dir: Path = Settings.LOG_DIR

        _init_root(log_dir, is_prod)

        logger = logging.getLogger(logger_key)
        logger.setLevel(logging.DEBUG)
        logger.propagate = False
        if not any(isinstance(f, IdFilter) for f in logger.filters):
            logger.addFilter(IdFilter())

        if logger.handlers:
            _registry[logger_key] = logger
            return logger

        plain_fmt = _plain_fmt()

        is_nested = his_name is not None or (
            isinstance(boss_name, str)
            and "/" not in boss_name
            and "\\" not in boss_name
            and (boss_name.strip() == "main.txt" or boss_name.strip().count(".") >= 2)
        )

        if is_nested:
            boss_dir, boss_file, _, _ = _resolve_path(str(boss_name), log_dir, default_base="main.txt")
            boss_path = boss_dir / "main.txt"
            boss_handler = _create_handler(
                boss_path,
                is_prod,
                plain_fmt,
                max_bytes=max_bytes,
                backup_count=backup_count,
                limit=limit if his_name is None else None,
                threshold=threshold if his_name is None else None,
            )
            if boss_handler not in logger.handlers:
                logger.addHandler(boss_handler)

            if his_name is not None:
                his_dir, sub_file, sub_alias, _ = _resolve_path(str(his_name), log_dir, default_base="main.txt")
                his_path = his_dir / sub_file
                if his_path.resolve() != boss_path.resolve():
                    his_handler = _create_handler(
                        his_path,
                        is_prod,
                        plain_fmt,
                        max_bytes=max_bytes,
                        backup_count=backup_count,
                        limit=limit,
                        threshold=threshold,
                    )
                    if his_handler not in logger.handlers:
                        logger.addHandler(his_handler)
                if sub_file != sub_alias:
                    _safe_symlink(sub_file, his_dir / sub_alias)

            _safe_symlink("main.txt", boss_dir / boss_file)
            target_path = boss_path
        else:
            target_path = Path(boss_name) if isinstance(boss_name, (str, Path)) else log_dir / "app.log"
            if not target_path.is_absolute():
                target_path = log_dir / target_path
            target_handler = _create_handler(
                target_path,
                is_prod,
                plain_fmt,
                max_bytes=max_bytes,
                backup_count=backup_count,
                limit=limit,
                threshold=threshold,
            )
            if target_handler not in logger.handlers:
                logger.addHandler(target_handler)

        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setLevel(logging.WARNING if is_prod else logging.DEBUG)
        console_handler.setFormatter(_color_fmt())
        logger.addHandler(console_handler)

        if telemetry and limit is None:
            tel_dir = target_path.parent if target_path.is_absolute() else log_dir
            tel_path = tel_dir / "telemetry.jsonl"
            if target_path.resolve() != tel_path.resolve():
                tel_handler = _create_handler(
                    tel_path,
                    is_prod,
                    JsonFormatter(),
                    max_bytes=max_bytes,
                    backup_count=backup_count,
                )
                if tel_handler not in logger.handlers:
                    logger.addHandler(tel_handler)

        _registry[logger_key] = logger
        return logger


@contextmanager
def measure_latency(
    operation: str,
    *,
    logger: logging.Logger | None = None,
    extra: dict[str, Any] | None = None,
    level: int = logging.INFO,
) -> Iterator[dict[str, Any]]:
    start = time.perf_counter()
    metrics: dict[str, Any] = {"operation": operation}
    if extra:
        metrics.update(extra)
    try:
        yield metrics
    finally:
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        metrics["duration_ms"] = round(elapsed_ms, 3)
        if logger is not None:
            log_extra = dict(metrics)
            logger.log(
                level,
                f"Completed {operation} in {elapsed_ms:.2f}ms",
                extra=log_extra,
            )


def shutdown_logger() -> None:
    with _lock:
        for logger in _registry.values():
            for handler in logger.handlers[:]:
                handler.flush()
                logger.removeHandler(handler)
        for handler in _file_handlers.values():
            handler.flush()
            handler.close()
        _registry.clear()
        _file_handlers.clear()
        _configured_dirs.clear()
    logging.shutdown()
