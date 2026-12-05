import json
import logging
import os
import sys
import uuid
from src.config.paths import PROJECT_ROOT
from src.config.files import read_text, exists, delete, get_abs_path
from src.config.logger import (
    sanitize_log_text,
    setup_logger,
    shutdown_logger,
    job_context,
    get_telemetry,
    set_telemetry,
    reset_telemetry,
    measure_latency,
    SanitizingFormatter,
    ColorFormatter,
    JsonLinesFormatter,
)


def _make_record(msg: str, exc_info: object = None, extra: dict[str, object] | None = None) -> logging.LogRecord:
    record = logging.LogRecord(
        name="tests.logger",
        level=logging.ERROR,
        pathname=get_abs_path("src/config/logger.py"),
        lineno=42,
        msg=msg,
        args=(),
        exc_info=exc_info,  # type: ignore[arg-type]
    )
    if extra:
        for k, v in extra.items():
            setattr(record, k, v)
    return record


def test_sanitize_log_text_masks_root_and_home() -> None:
    root_str = str(PROJECT_ROOT)
    home_str = os.path.expanduser("~")

    raw = f"Loaded {root_str}/src/config/logger.py from {home_str}/user_data"
    sanitized = sanitize_log_text(raw)
    assert "<PROJECT_ROOT>/src/config/logger.py" in sanitized
    assert "<HOME>/user_data" in sanitized
    assert root_str not in sanitized
    assert home_str not in sanitized


def test_sanitizing_and_color_formatters() -> None:
    root_str = str(PROJECT_ROOT)
    home_str = os.path.expanduser("~")

    plain = SanitizingFormatter(fmt="%(levelname)s %(message)s")
    color = ColorFormatter(fmt="%(levelname)s %(message)s")

    try:
        raise RuntimeError(f"crash at {root_str}/src/fail.py and {home_str}/tool")
    except RuntimeError:
        exc_info = sys.exc_info()

    rec = _make_record(f"error in {root_str}/core and {home_str}/bin", exc_info=exc_info)
    for fmt in (plain, color):
        formatted = fmt.format(rec)
        assert root_str not in formatted
        assert home_str not in formatted
        assert "<PROJECT_ROOT>" in formatted
        assert "<HOME>" in formatted


def test_json_lines_formatter_sanitization() -> None:
    root_str = str(PROJECT_ROOT)
    home_str = os.path.expanduser("~")
    formatter = JsonLinesFormatter()

    rec = _make_record(
        f"job failed at {root_str}/data",
        extra={
            "metadata": {
                "bin": f"{home_str}/bin/python",
                "nested": [f"{root_str}/output.json", 100],
            }
        },
    )
    raw_line = formatter.format(rec)
    assert root_str not in raw_line
    assert home_str not in raw_line

    payload = json.loads(raw_line)
    assert "<PROJECT_ROOT>/data" in payload["message"]
    assert payload["metadata"]["bin"] == "<HOME>/bin/python"
    assert payload["metadata"]["nested"][0] == "<PROJECT_ROOT>/output.json"


def test_setup_logger_with_boss_and_his_name() -> None:
    test_id = uuid.uuid4().hex[:6]
    boss = f"routers.main_{test_id}.txt"
    his = f"routers.agent_{test_id}.txt"

    test_logger = setup_logger(boss_name=boss, his_name=his)
    test_logger.info("Message through boss-his logger")

    for h in test_logger.handlers:
        h.flush()

    boss_path = f"logs/routers/main.txt"
    assert exists(boss_path)


def test_telemetry_lifecycle() -> None:
    assert get_telemetry() == {}
    token = set_telemetry(tenant_id="tenant_1", request_id="req_999")
    current = get_telemetry()
    assert current["tenant_id"] == "tenant_1"
    assert current["request_id"] == "req_999"

    reset_telemetry(token)
    assert get_telemetry() == {}


def test_job_context() -> None:
    with job_context("job_abc_123") as j_id:
        assert j_id == "job_abc_123"
        tel = get_telemetry()
        assert tel["job_id"] == "job_abc_123"

    assert get_telemetry() == {}


def test_measure_latency() -> None:
    logger = logging.getLogger("tests.latency")
    with measure_latency("benchmark_task", logger=logger) as metrics:
        total = sum(i for i in range(1000))
        assert total > 0

    assert "duration_ms" in metrics
    assert metrics["duration_ms"] >= 0.0


def test_setup_logger_telemetry_flag_and_context_propagation(monkeypatch) -> None:
    import src.config.logger as cfg_logger
    from src.config import Settings

    uid = uuid.uuid4().hex[:6]
    rel_dir = f"tmp/test_tmp/logger_ctx_{os.getpid()}_{uid}"
    monkeypatch.setattr(Settings, "RAW_LOG_DIR", rel_dir)

    plain_only_name = f"tests.no_tel_{uid}"
    with_tel_name = f"tests.with_tel_{uid}"
    worker_name = f"worker_{uid}"
    created_loggers: list[tuple[str, logging.Logger]] = []
    try:
        l_no_tel = setup_logger(f"no_tel_{uid}.log", name=plain_only_name, telemetry=False)
        created_loggers.append((plain_only_name, l_no_tel))
        l_no_tel.info("no telemetry file expected")
        for h in l_no_tel.handlers:
            h.flush()
        assert exists(f"{rel_dir}/no_tel_{uid}.log")
        assert not exists(f"{rel_dir}/telemetry.jsonl")

        l_tel = setup_logger(f"with_tel_{uid}.log", name=with_tel_name, telemetry=True)
        created_loggers.append((with_tel_name, l_tel))
        with job_context(f"job_{uid}"):
            tok = set_telemetry(
                request_id=f"req_{uid}",
                user_id="usr_42",
                client_ip="127.0.0.1",
                service="jobs",
                endpoint="/jobs/run",
                tenant="acme",
            )
            try:
                l_tel.info("context injected event")
            finally:
                reset_telemetry(tok)

        for h in l_tel.handlers:
            h.flush()

        plain_text = read_text(f"{rel_dir}/with_tel_{uid}.log")
        assert f"[req_{uid}]" in plain_text

        tel_lines = [line for line in read_text(f"{rel_dir}/telemetry.jsonl").splitlines() if line.strip()]
        assert tel_lines
        payload = json.loads(tel_lines[-1])
        assert payload["request_id"] == f"req_{uid}"
        assert payload["job_id"] == f"job_{uid}"
        assert payload["user_id"] == "usr_42"
        assert payload["client_ip"] == "127.0.0.1"
        assert payload["service"] == "jobs"
        assert payload["endpoint"] == "/jobs/run"
        assert payload["metadata"]["tenant"] == "acme"

        worker_logger = setup_logger(boss_name=f"{worker_name}.txt")
        created_loggers.append((worker_name, worker_logger))
        worker_logger.info("isolated worker line")
        for h in worker_logger.handlers:
            h.flush()
        assert exists(f"{rel_dir}/{worker_name}.txt")
        assert not exists(f"{rel_dir}/main.txt")
    finally:
        target_files = {
            get_abs_path(f"{rel_dir}/no_tel_{uid}.log"),
            get_abs_path(f"{rel_dir}/with_tel_{uid}.log"),
            get_abs_path(f"{rel_dir}/telemetry.jsonl"),
            get_abs_path(f"{rel_dir}/{worker_name}.txt"),
        }
        with cfg_logger._lock:
            for key_name, lg in created_loggers:
                cfg_logger._registry.pop(key_name, None)
                for h in lg.handlers[:]:
                    h.flush()
                    lg.removeHandler(h)
            for key in list(cfg_logger._file_handlers.keys()):
                if key in target_files:
                    h = cfg_logger._file_handlers.pop(key)
                    h.flush()
                    h.close()
        cfg_logger.request_id_ctx.set("-")
        delete(rel_dir)


def test_setup_logger_limit_auto_prunes_and_skips_telemetry(monkeypatch) -> None:
    import pytest
    import src.config.logger as cfg_logger
    from src.config import Settings

    uid = uuid.uuid4().hex[:6]
    rel_dir = f"tmp/test_tmp/logger_limit_{os.getpid()}_{uid}"
    monkeypatch.setattr(Settings, "RAW_LOG_DIR", rel_dir)

    with pytest.raises(ValueError):
        setup_logger(boss_name=f"bad_zero_{uid}.log", limit=0)
    with pytest.raises(ValueError):
        setup_logger(boss_name=f"bad_thresh_only_{uid}.log", threshold=10)
    with pytest.raises(ValueError):
        setup_logger(boss_name=f"bad_order_{uid}.log", limit=10, threshold=5)

    logger_name = f"bounded_{uid}"
    log_file = f"{logger_name}.log"
    bounded_logger = None
    try:
        bounded_logger = setup_logger(boss_name=log_file, name=logger_name, telemetry=True, limit=5, threshold=8)
        for i in range(10):
            bounded_logger.info(f"tick-{i}")
        for h in bounded_logger.handlers:
            h.flush()

        assert not exists(f"{rel_dir}/telemetry.jsonl")
        lines = [line for line in read_text(f"{rel_dir}/{log_file}").splitlines() if line.strip()]
        assert len(lines) <= 7
        assert len(lines) >= 5
        assert "tick-9" in lines[-1]
        assert not any("tick-0" in line for line in lines)
    finally:
        target_files = {get_abs_path(f"{rel_dir}/{log_file}"), get_abs_path(f"{rel_dir}/telemetry.jsonl")}
        with cfg_logger._lock:
            cfg_logger._registry.pop(logger_name, None)
            if bounded_logger is not None:
                for h in bounded_logger.handlers[:]:
                    h.flush()
                    bounded_logger.removeHandler(h)
            for key in list(cfg_logger._file_handlers.keys()):
                if key in target_files:
                    h = cfg_logger._file_handlers.pop(key)
                    h.flush()
                    h.close()
        delete(rel_dir)
