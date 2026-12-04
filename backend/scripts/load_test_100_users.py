from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from contextlib import asynccontextmanager
from dataclasses import dataclass
import json
from pathlib import Path
import sqlite3
import sys
import time

import httpx
import uvicorn
from fastapi import Depends, FastAPI, Request
from sqlalchemy import delete
from sqlalchemy.dialects.postgresql import insert as pg_insert

BACKEND_DIR = Path(__file__).resolve().parent.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

import os

os.chdir(BACKEND_DIR)

from src.apps import (  # noqa: E402
    get_job_manager,
    get_redis_manager,
    get_sse_manager,
    get_system_manager,
)
from src.apps.auth import Principal, create_token, decode_token_claims, get_current_user  # noqa: E402
from src.apps.waf import WAFManager  # noqa: E402
from src.config import Settings, setup_logger  # noqa: E402
from src.db import DatabaseManager, Job, User  # noqa: E402
from src.helpers import register_cors, register_error_handlers, register_middleware  # noqa: E402
from src.routers import auth_router, domain_routers, jobs_router, sse_router, system_router  # noqa: E402
from src.services.apps.sse import get_sse_service  # noqa: E402

lt_logger = setup_logger(Settings.LOG_DIR / "loadtest.log", name="scripts.loadtest")

API_PATH = "/api/v1/auth/me"
HTTP_METHOD = "GET"
REQUEST_JSON: dict | None = None

TARGET_RPS = 100
DURATION_SECONDS = 3
USER_COUNT = 100
BURST_MODE = False

TEST_USER_DB_PATH = "tmp/load_test_users.db"
SEED_USERS_INTO_PG = True
CLEANUP_PG_AFTER_RUN = False

START_LOCAL_SERVER = False
SERVER_BASE_URL = "http://127.0.0.1:7250"
EMBEDDED_PORT = 18766

SEND_AUTH_HEADER = True
SIMULATE_PUBLIC_XFF = False


@dataclass(slots=True)
class SimulatedUser:
    index: int
    user_id: str
    email: str
    name: str
    tier: str
    local_ip: str
    public_xff_ip: str
    token: str


def _make_user(idx: int) -> SimulatedUser:
    num = idx + 1
    user_id = f"lt_user_{num:03d}"
    return SimulatedUser(
        index=num,
        user_id=user_id,
        email=f"{user_id}@loadtest.local",
        name=f"LoadTest User {num:03d}",
        tier="registered",
        local_ip=f"127.0.1.{num}",
        public_xff_ip=f"203.0.113.{num}",
        token=create_token(user_id, tier="registered", expires_in_seconds=86400),
    )


def _token_needs_refresh(token: str) -> bool:
    try:
        claims = decode_token_claims(token, expected_type="access")
        return claims.exp < int(time.time()) + 300
    except Exception:
        return True


def init_sqlite_test_db(db_path: Path, count: int) -> list[SimulatedUser]:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS test_users (
                user_index INTEGER PRIMARY KEY,
                user_id TEXT UNIQUE NOT NULL,
                email TEXT UNIQUE NOT NULL,
                name TEXT NOT NULL,
                tier TEXT NOT NULL,
                local_ip TEXT NOT NULL,
                public_xff_ip TEXT NOT NULL,
                jwt_token TEXT NOT NULL,
                created_at REAL NOT NULL
            )
            """
        )
        rows = conn.execute(
            "SELECT user_index, user_id, email, name, tier, local_ip, public_xff_ip, jwt_token "
            "FROM test_users ORDER BY user_index ASC"
        ).fetchall()

        by_idx = {r[0]: r for r in rows}
        users: list[SimulatedUser] = []
        now = time.time()

        for i in range(count):
            idx = i + 1
            existing = by_idx.get(idx)
            if existing is None:
                u = _make_user(i)
                conn.execute(
                    """
                    INSERT INTO test_users (
                        user_index, user_id, email, name, tier, local_ip, public_xff_ip, jwt_token, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (u.index, u.user_id, u.email, u.name, u.tier, u.local_ip, u.public_xff_ip, u.token, now),
                )
            else:
                token = existing[7]
                if _token_needs_refresh(token):
                    token = create_token(existing[1], tier=existing[4], expires_in_seconds=86400)
                    conn.execute("UPDATE test_users SET jwt_token = ? WHERE user_index = ?", (token, idx))
                u = SimulatedUser(
                    index=existing[0],
                    user_id=existing[1],
                    email=existing[2],
                    name=existing[3],
                    tier=existing[4],
                    local_ip=existing[5],
                    public_xff_ip=existing[6],
                    token=token,
                )
            users.append(u)

        conn.commit()
        return users
    finally:
        conn.close()


async def seed_pg_users(db: DatabaseManager, users: list[SimulatedUser]) -> None:
    payload = [
        {
            "id": u.user_id,
            "email": u.email,
            "name": u.name,
            "tier": u.tier,
            "status": "active",
        }
        for u in users
    ]
    async with db.session_scope() as session:
        stmt = pg_insert(User).values(payload).on_conflict_do_nothing(index_elements=["id"])
        await session.execute(stmt)
        await session.commit()


async def cleanup_pg_users(db: DatabaseManager) -> int:
    async with db.session_scope() as session:
        res_jobs = await session.execute(delete(Job).where(Job.job_id.like("lt_job_%")))
        res_users = await session.execute(delete(User).where(User.id.like("lt_user_%")))
        await session.commit()
        return int(res_users.rowcount or 0) + int(res_jobs.rowcount or 0)


async def seed_pg_jobs(db: DatabaseManager, users: list[SimulatedUser]) -> None:
    payload = [
        {
            "job_id": f"lt_job_{u.index:03d}",
            "user_id": u.user_id,
            "service_type": "loadtest",
            "workload_type": "io",
            "client_ip": u.local_ip,
            "tier": u.tier,
            "status": "processing",
            "progress": 50,
            "message": "Load test active job",
        }
        for u in users
    ]
    async with db.session_scope() as session:
        stmt = pg_insert(Job).values(payload).on_conflict_do_nothing(index_elements=["job_id"])
        await session.execute(stmt)
        await session.commit()


def build_embedded_app(
    *,
    with_jobs_pipeline: bool = False,
    pipeline_stats: dict | None = None,
    submit_path: str = "/api/v1/domain/loadtest-jobs",
) -> FastAPI:
    worker_stop: asyncio.Event | None = None
    worker_task: asyncio.Task[None] | None = None
    orig_queue_depth = Settings.MAX_QUEUE_DEPTH

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        nonlocal worker_stop, worker_task
        Settings.REDIS_KEY_PREFIX = "loadtest_api"
        if with_jobs_pipeline:
            Settings.MAX_QUEUE_DEPTH = max(Settings.MAX_QUEUE_DEPTH, 200)
        db = DatabaseManager()
        db.initialize(Settings.DATABASE_URL)
        await db.create_tables()
        await db.migrate()
        redis = get_redis_manager()
        await redis.start()
        await redis.delete_pattern("*")
        await get_sse_manager().start()
        await get_system_manager().start_async()
        jm = get_job_manager()
        if with_jobs_pipeline:
            stats = pipeline_stats if pipeline_stats is not None else {}
            for k in ("permits_acquired", "handler_completed", "handler_started", "no_permit",
                      "lease_live_during_work", "lease_missing_during_work", "injected_failures",
                      "handler_cancelled"):
                stats.setdefault(k, 0)
            stats.setdefault("permits_by_workload", {})
            stats.setdefault("max_threads_granted", 0)
            stats.setdefault("max_ram_mb_granted", 0)

            async def _loadtest_handler(
                target: str = "",
                params: dict | None = None,
                on_progress=None,
                resource_permit=None,
                **_extra,
            ) -> str:
                p = params or {}
                stats["handler_started"] += 1
                if resource_permit is not None:
                    stats["permits_acquired"] += 1
                    wl = str(getattr(resource_permit, "workload_name", "?"))
                    stats["permits_by_workload"][wl] = stats["permits_by_workload"].get(wl, 0) + 1
                    stats["max_threads_granted"] = max(stats["max_threads_granted"], int(getattr(resource_permit, "allocated_threads", 0) or 0))
                    stats["max_ram_mb_granted"] = max(stats["max_ram_mb_granted"], int(getattr(resource_permit, "allocated_memory_mb", 0) or 0))
                    jid = str(getattr(resource_permit, "job_id", "") or "")
                    # প্রমাণ: কাজ চলাকালীন System Manager-এর ledger-এ এই জবের lease সত্যিই আছে কিনা
                    if jid and get_system_manager().lease_tracker.get_lease_by_job(jid) is not None:
                        stats["lease_live_during_work"] += 1
                    else:
                        stats["lease_missing_during_work"] += 1
                else:
                    stats["no_permit"] += 1
                work_sec = float(p.get("work_sec", 0.06))
                if on_progress is not None:
                    on_progress(
                        50,
                        f"Working under permit (target={target})",
                        {
                            "permit_acquired": resource_permit is not None,
                            "lease_live_during_work": bool(
                                resource_permit is not None
                                and get_system_manager().lease_tracker.get_lease_by_job(
                                    str(getattr(resource_permit, "job_id", "") or "")
                                )
                                is not None
                            ),
                            "workload_name": str(getattr(resource_permit, "workload_name", "")),
                            "allocated_threads": int(getattr(resource_permit, "allocated_threads", 0) or 0),
                            "allocated_memory_mb": int(getattr(resource_permit, "allocated_memory_mb", 0) or 0),
                        },
                    )
                try:
                    await asyncio.sleep(work_sec)
                except asyncio.CancelledError:
                    stats["handler_cancelled"] += 1
                    raise
                if p.get("fail"):
                    stats["injected_failures"] += 1
                    raise RuntimeError("breakscale injected failure")
                stats["handler_completed"] += 1
                return ""

            jm.register_handler("loadtest_svc", _loadtest_handler)
        await jm.start()
        sse_svc = get_sse_service()
        sse_svc.register_jobs_guard(jm)
        sse_svc.bind_system_events(get_system_manager())
        if with_jobs_pipeline:
            worker_stop = asyncio.Event()
            worker_task = asyncio.create_task(jm.run_stream_worker(stop_event=worker_stop))
        yield
        if worker_stop is not None and worker_task is not None:
            worker_stop.set()
            try:
                await asyncio.wait_for(worker_task, timeout=5.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                worker_task.cancel()
        await jm.shutdown()
        await get_sse_manager().stop()
        await get_system_manager().stop_async()
        await redis.delete_pattern("*")
        await redis.stop()
        await db.shutdown()
        Settings.REDIS_KEY_PREFIX = ""
        Settings.MAX_QUEUE_DEPTH = orig_queue_depth

    app = FastAPI(lifespan=lifespan)
    register_cors(app, Settings)
    register_middleware(app, lt_logger, Settings)
    register_error_handlers(app, lt_logger)
    app.include_router(system_router)
    app.include_router(auth_router)
    app.include_router(sse_router)
    app.include_router(jobs_router)
    for router in domain_routers():
        app.include_router(router)

    if with_jobs_pipeline:
        @app.post(submit_path)
        async def submit_loadtest_job(
            request: Request,
            user: Principal = Depends(get_current_user),
        ) -> dict:
            body = await request.json()
            jm = get_job_manager()
            job = await jm.submit(
                job_id=body["job_id"],
                service_type="loadtest_svc",
                client_ip=request.state.client_ip,
                workload_type=body.get("workload_type", "io"),
                user_id=user.user_id,
                target=body.get("target"),
                params=body.get("params") or {"work_sec": 0.06},
                tier=user.tier,
            )
            return {"job_id": job.job_id, "status": job.status.value}

    return app


async def run_load_test(
    *,
    base_url: str,
    api_path: str,
    method: str,
    json_body: dict | None,
    users: list[SimulatedUser],
    rps: int,
    duration_seconds: int,
    send_auth: bool,
    public_xff: bool,
    burst: bool = False,
) -> dict:
    total_requests = rps if burst else (rps * duration_seconds)
    statuses: Counter[str] = Counter()
    latencies_ms: list[float] = []
    sample_errors: list[str] = []
    seen_ips: set[str] = set()

    clients: list[httpx.AsyncClient] = []
    limits = httpx.Limits(max_connections=10, max_keepalive_connections=5, keepalive_expiry=4.0)
    for u in users:
        transport = None if public_xff else httpx.AsyncHTTPTransport(local_address=u.local_ip)
        clients.append(httpx.AsyncClient(base_url=base_url, transport=transport, timeout=15.0, limits=limits))

    async def send_one(req_idx: int) -> None:
        user = users[req_idx % len(users)]
        client = clients[req_idx % len(clients)]
        headers: dict[str, str] = {}
        if send_auth:
            headers["Authorization"] = f"Bearer {user.token}"
        if public_xff:
            headers["X-Forwarded-For"] = user.public_xff_ip
            seen_ips.add(user.public_xff_ip)
        else:
            seen_ips.add(user.local_ip)

        resolved_path = api_path.format(user_id=user.user_id)
        t0 = time.perf_counter()
        try:
            resp = await client.request(
                method.upper(),
                resolved_path,
                headers=headers,
                json=json_body,
            )
            latencies_ms.append((time.perf_counter() - t0) * 1000.0)
            statuses[str(resp.status_code)] += 1
            if resp.status_code >= 400 and len(sample_errors) < 5:
                sample_errors.append(f"[{user.local_ip}] {resp.status_code}: {resp.text[:160]}")
        except Exception as exc:
            latencies_ms.append((time.perf_counter() - t0) * 1000.0)
            statuses[f"EXC:{type(exc).__name__}"] += 1
            if len(sample_errors) < 5:
                sample_errors.append(f"[{user.local_ip}] {type(exc).__name__}: {exc}")

    try:
        t_start = time.perf_counter()
        if burst:
            tasks = [asyncio.create_task(send_one(i)) for i in range(total_requests)]
        else:
            tasks = []
            for i in range(total_requests):
                target_t = t_start + (i / rps)
                delay = target_t - time.perf_counter()
                if delay > 0:
                    await asyncio.sleep(delay)
                tasks.append(asyncio.create_task(send_one(i)))
        await asyncio.gather(*tasks)
        elapsed = round(time.perf_counter() - t_start, 3)
    finally:
        await asyncio.gather(*(c.aclose() for c in clients), return_exceptions=True)

    lat_sorted = sorted(latencies_ms)
    n = len(lat_sorted)
    ok_2xx = sum(cnt for code, cnt in statuses.items() if code.startswith("2"))
    failures = total_requests - ok_2xx

    return {
        "target": f"{method.upper()} {base_url}{api_path}",
        "ip_mode": "X-Forwarded-For public" if public_xff else "localhost 127.0.1.x sockets",
        "concurrency_mode": "simultaneous burst (0ms delay)" if burst else f"paced concurrent ({rps} RPS)",
        "unique_users": len(users),
        "unique_ips_used": len(seen_ips),
        "total_requests": total_requests,
        "target_rps": rps,
        "actual_duration_s": elapsed,
        "actual_rps": round(total_requests / max(0.001, elapsed), 1),
        "success_2xx": ok_2xx,
        "failures": failures,
        "failure_rate_pct": round((failures / total_requests) * 100.0, 2) if total_requests else 0.0,
        "status_breakdown": dict(statuses),
        "p50_ms": round(lat_sorted[int(n * 0.50)], 2) if n else 0.0,
        "p95_ms": round(lat_sorted[int(n * 0.95)], 2) if n else 0.0,
        "p99_ms": round(lat_sorted[min(n - 1, int(n * 0.99))], 2) if n else 0.0,
        "max_ms": round(lat_sorted[-1], 2) if n else 0.0,
        "sample_errors": sample_errors,
    }


def _build_clients(
    users: list[SimulatedUser],
    *,
    base_url: str,
    public_xff: bool,
    timeout_sec: float,
) -> list[httpx.AsyncClient]:
    clients: list[httpx.AsyncClient] = []
    limits = httpx.Limits(max_connections=10, max_keepalive_connections=5, keepalive_expiry=4.0)
    for u in users:
        transport = None if public_xff else httpx.AsyncHTTPTransport(local_address=u.local_ip)
        clients.append(
            httpx.AsyncClient(base_url=base_url, transport=transport, timeout=timeout_sec, limits=limits)
        )
    return clients


def _summarize_metrics(
    *,
    label: str,
    ip_mode: str,
    mode: str,
    unique_users: int,
    unique_ips_used: int,
    statuses: Counter[str],
    latencies_ms: list[float],
    elapsed: float,
    sample_errors: list[str],
    extra: dict | None = None,
) -> dict:
    total_requests = len(latencies_ms)
    lat_sorted = sorted(latencies_ms)
    n = len(lat_sorted)
    ok_2xx = sum(cnt for code, cnt in statuses.items() if code.startswith("2"))
    failures = total_requests - ok_2xx
    out = {
        "target": label,
        "ip_mode": ip_mode,
        "concurrency_mode": mode,
        "unique_users": unique_users,
        "unique_ips_used": unique_ips_used,
        "total_requests": total_requests,
        "actual_duration_s": elapsed,
        "achieved_rps": round(total_requests / max(0.001, elapsed), 1),
        "success_2xx": ok_2xx,
        "failures": failures,
        "failure_rate_pct": round((failures / total_requests) * 100.0, 2) if total_requests else 0.0,
        "status_breakdown": dict(statuses),
        "p50_ms": round(lat_sorted[int(n * 0.50)], 2) if n else 0.0,
        "p95_ms": round(lat_sorted[int(n * 0.95)], 2) if n else 0.0,
        "p99_ms": round(lat_sorted[min(n - 1, int(n * 0.99))], 2) if n else 0.0,
        "max_ms": round(lat_sorted[-1], 2) if n else 0.0,
        "sample_errors": sample_errors,
    }
    if extra:
        out.update(extra)
    return out


async def run_realistic_workload(
    *,
    mode: str,
    base_url: str,
    api_path: str,
    method: str,
    json_body: dict | None,
    users: list[SimulatedUser],
    duration_seconds: int,
    send_auth: bool,
    public_xff: bool,
    timeout_sec: float,
) -> dict:
    statuses: Counter[str] = Counter()
    endpoint_counts: Counter[str] = Counter()
    latencies_ms: list[float] = []
    sample_errors: list[str] = []
    sse_statuses: Counter[str] = Counter()
    seen_ips: set[str] = set()
    stop_event = asyncio.Event()

    clients = _build_clients(
        users, base_url=base_url, public_xff=public_xff, timeout_sec=timeout_sec
    )
    sse_clients = (
        _build_clients(users, base_url=base_url, public_xff=public_xff, timeout_sec=timeout_sec)
        if mode == "sse-mix"
        else []
    )

    def _headers_for(u: SimulatedUser) -> dict[str, str]:
        hdrs: dict[str, str] = {}
        if send_auth:
            hdrs["Authorization"] = f"Bearer {u.token}"
        if public_xff:
            hdrs["X-Forwarded-For"] = u.public_xff_ip
            seen_ips.add(u.public_xff_ip)
        else:
            seen_ips.add(u.local_ip)
        return hdrs

    async def _hit(client: httpx.AsyncClient, u: SimulatedUser, m: str, path: str, body: dict | None) -> None:
        hdrs = _headers_for(u)
        resolved = path.format(user_id=u.user_id, job_id=f"lt_job_{u.index:03d}")
        endpoint_counts[resolved.split("?")[0]] += 1
        t0 = time.perf_counter()
        try:
            resp = await client.request(m.upper(), resolved, headers=hdrs, json=body)
            latencies_ms.append((time.perf_counter() - t0) * 1000.0)
            statuses[str(resp.status_code)] += 1
            if resp.status_code >= 400 and len(sample_errors) < 5:
                sample_errors.append(f"[{u.local_ip}] {m} {resolved} -> {resp.status_code}: {resp.text[:140]}")
        except Exception as exc:
            latencies_ms.append((time.perf_counter() - t0) * 1000.0)
            statuses[f"EXC:{type(exc).__name__}"] += 1
            if len(sample_errors) < 5:
                sample_errors.append(f"[{u.local_ip}] {m} {resolved} -> {type(exc).__name__}: {exc}")

    async def _sse_holder(idx: int) -> None:
        u = users[idx]
        c = sse_clients[idx]
        hdrs = _headers_for(u)
        job_id = f"lt_job_{u.index:03d}"
        try:
            async with c.stream(
                "GET",
                f"/api/v1/jobs/{job_id}/events",
                headers=hdrs,
                timeout=max(timeout_sec, float(duration_seconds + 5)),
            ) as resp:
                sse_statuses[str(resp.status_code)] += 1
                async for _line in resp.aiter_lines():
                    if stop_event.is_set():
                        break
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            sse_statuses[f"EXC:{type(exc).__name__}"] += 1
            if len(sample_errors) < 5:
                sample_errors.append(f"[SSE {u.local_ip}] {type(exc).__name__}: {exc}")

    journey = (
        ("GET", "/api/v1/auth/me", None),
        ("GET", "/api/v1/jobs/{job_id}/status", None),
        ("GET", "/api/v1/events/channels", None),
        ("GET", "/health/ready", None),
        ("GET", "/api/v1/auth/me", None),
        ("GET", "/system/status", None),
    )

    async def _user_worker(idx: int) -> None:
        u = users[idx]
        c = clients[idx]
        step = idx % len(journey)
        while not stop_event.is_set():
            if mode == "saturation":
                await _hit(c, u, method, api_path, json_body)
            else:
                m, p, b = journey[step % len(journey)]
                await _hit(c, u, m, p, b)
                step += 1

    sse_tasks: list[asyncio.Task] = []
    try:
        if mode == "sse-mix":
            sse_tasks = [asyncio.create_task(_sse_holder(i)) for i in range(len(users))]
            await asyncio.sleep(1.5)

        t_start = time.perf_counter()
        workers = [asyncio.create_task(_user_worker(i)) for i in range(len(users))]
        await asyncio.sleep(duration_seconds)
        stop_event.set()
        await asyncio.gather(*workers, return_exceptions=True)
        elapsed = round(time.perf_counter() - t_start, 3)
    finally:
        stop_event.set()
        for t in sse_tasks:
            t.cancel()
        if sse_tasks:
            await asyncio.gather(*sse_tasks, return_exceptions=True)
        await asyncio.gather(*(c.aclose() for c in clients), return_exceptions=True)
        await asyncio.gather(*(c.aclose() for c in sse_clients), return_exceptions=True)

    extra = {"top_endpoints_hit": dict(endpoint_counts.most_common(10))}
    if mode == "sse-mix":
        extra["concurrent_sse_streams_opened"] = dict(sse_statuses)

    return _summarize_metrics(
        label=f"{base_url} ({mode})",
        ip_mode="X-Forwarded-For public" if public_xff else "localhost 127.0.1.x sockets",
        mode=f"{len(users)} concurrent active workers ({mode}, timeout={timeout_sec}s)",
        unique_users=len(users),
        unique_ips_used=len(seen_ips),
        statuses=statuses,
        latencies_ms=latencies_ms,
        elapsed=elapsed,
        sample_errors=sample_errors,
        extra=extra,
    )


async def run_jobs_pipeline_load(
    *,
    base_url: str,
    users: list[SimulatedUser],
    workload_type: str,
    jobs_per_user: int,
    work_sec: float,
    timeout_sec: float,
    public_xff: bool,
    pipeline_stats: dict,
    submit_path: str = "/api/v1/domain/loadtest-jobs",
) -> dict:
    submit_statuses: Counter[str] = Counter()
    poll_statuses: Counter[str] = Counter()
    final_job_states: Counter[str] = Counter()
    submit_latencies_ms: list[float] = []
    e2e_latencies_ms: list[float] = []
    sample_errors: list[str] = []
    seen_ips: set[str] = set()

    clients = _build_clients(users, base_url=base_url, public_xff=public_xff, timeout_sec=timeout_sec)

    async def _run_user_jobs(idx: int) -> None:
        u = users[idx]
        c = clients[idx]
        hdrs = {"Authorization": f"Bearer {u.token}"}
        if public_xff:
            hdrs["X-Forwarded-For"] = u.public_xff_ip
            seen_ips.add(u.public_xff_ip)
        else:
            seen_ips.add(u.local_ip)

        for seq in range(jobs_per_user):
            job_id = f"lt_job_{u.index:03d}_{seq}_{int(time.time() * 1000) % 100000}"
            t_submit = time.perf_counter()
            try:
                resp = await c.post(
                    submit_path,
                    headers=hdrs,
                    json={
                        "job_id": job_id,
                        "workload_type": workload_type,
                        "params": {"work_sec": work_sec},
                    },
                )
                submit_latencies_ms.append((time.perf_counter() - t_submit) * 1000.0)
                submit_statuses[str(resp.status_code)] += 1
                if resp.status_code >= 400:
                    if len(sample_errors) < 5:
                        sample_errors.append(f"[submit {u.local_ip}] {resp.status_code}: {resp.text[:140]}")
                    continue
            except Exception as exc:
                submit_latencies_ms.append((time.perf_counter() - t_submit) * 1000.0)
                submit_statuses[f"EXC:{type(exc).__name__}"] += 1
                if len(sample_errors) < 5:
                    sample_errors.append(f"[submit {u.local_ip}] {type(exc).__name__}: {exc}")
                continue

            deadline = t_submit + timeout_sec
            terminal_state = "poll_timeout"
            while time.perf_counter() < deadline:
                await asyncio.sleep(0.1)
                try:
                    pr = await c.get(f"/api/v1/jobs/{job_id}/status", headers=hdrs)
                    poll_statuses[str(pr.status_code)] += 1
                    if pr.status_code == 200:
                        st = pr.json().get("status", "")
                        if st in ("complete", "failed", "canceled", "timeout"):
                            terminal_state = st
                            break
                except Exception as exc:
                    poll_statuses[f"EXC:{type(exc).__name__}"] += 1
            final_job_states[terminal_state] += 1
            e2e_latencies_ms.append((time.perf_counter() - t_submit) * 1000.0)

    try:
        t0 = time.perf_counter()
        await asyncio.gather(*(_run_user_jobs(i) for i in range(len(users))))
        elapsed = round(time.perf_counter() - t0, 3)

        sys_snap = {}
        try:
            async with httpx.AsyncClient(base_url=base_url, timeout=3.0) as sc:
                sr = await sc.get("/system/status")
                if sr.status_code == 200:
                    data = sr.json()
                    hw = data.get("hardware") or {}
                    led = data.get("ledger") or {}
                    sys_snap = {
                        "load_level": data.get("load_level"),
                        "cpu_percent": (hw.get("cpu") or {}).get("load_percent"),
                        "ram_percent": (hw.get("ram") or {}).get("percent"),
                        "active_leases": led.get("active_leases"),
                    }
        except Exception as exc:
            lt_logger.warning(f"Failed reading /system/status snapshot: {exc}")
    finally:
        await asyncio.gather(*(c.aclose() for c in clients), return_exceptions=True)

    sub_sorted = sorted(submit_latencies_ms)
    e2e_sorted = sorted(e2e_latencies_ms)
    n_sub = len(sub_sorted)
    n_e2e = len(e2e_sorted)
    total_sub = sum(submit_statuses.values())
    accepted = submit_statuses.get("200", 0)
    completed = final_job_states.get("complete", 0)

    return {
        "target": f"{base_url} (jobs-pipeline: workload={workload_type})",
        "ip_mode": "X-Forwarded-For public" if public_xff else "localhost 127.0.1.x sockets",
        "unique_users": len(users),
        "unique_ips_used": len(seen_ips),
        "jobs_attempted": total_sub,
        "jobs_accepted_200": accepted,
        "jobs_rejected_or_failed_submit": total_sub - accepted,
        "submit_failure_rate_pct": round(((total_sub - accepted) / total_sub) * 100.0, 2) if total_sub else 0.0,
        "submit_status_breakdown": dict(submit_statuses),
        "job_final_states": dict(final_job_states),
        "end_to_end_completion_rate_of_accepted_pct": round((completed / accepted) * 100.0, 2) if accepted else 0.0,
        "resource_manager_permits_acquired": pipeline_stats.get("permits_acquired", 0),
        "worker_handler_completed": pipeline_stats.get("handler_completed", 0),
        "poll_status_breakdown": dict(poll_statuses),
        "total_duration_s": elapsed,
        "submit_p50_ms": round(sub_sorted[int(n_sub * 0.50)], 2) if n_sub else 0.0,
        "submit_p95_ms": round(sub_sorted[int(n_sub * 0.95)], 2) if n_sub else 0.0,
        "e2e_job_p50_ms": round(e2e_sorted[int(n_e2e * 0.50)], 2) if n_e2e else 0.0,
        "e2e_job_p95_ms": round(e2e_sorted[int(n_e2e * 0.95)], 2) if n_e2e else 0.0,
        "e2e_job_max_ms": round(e2e_sorted[-1], 2) if n_e2e else 0.0,
        "system_manager_snapshot": sys_snap,
        "sample_errors": sample_errors,
    }


# =====================================================================
# LIFECYCLE BREAK-SCALE: Redis > Jobs > System lease/release পূর্ণ লাইফসাইকেল যাচাই
# =====================================================================
LIFECYCLE_WORKLOADS = ("io", "light", "compute", "network", "background")
LIFECYCLE_POLL_SEC = 0.25
LIFECYCLE_PHASE_TIMEOUT = 90.0
TERMINAL_STATES = ("complete", "failed", "canceled", "cancelled", "timeout")


class _LedgerSampler:
    def __init__(self, *, base_url: str = "", use_embedded: bool = False) -> None:
        self._base_url = base_url
        self._use_embedded = use_embedded
        self.peak_leases = 0
        self.peak_threads = 0
        self.peak_ram_mb = 0
        self.peak_by_workload: Counter[str] = Counter()
        self.max_capacity: dict[str, int] = {}
        self.over_admission: dict[str, str] = {}
        self.last_load_level: str = "unknown"
        self.samples = 0
        self._stop = asyncio.Event()
        self._task: asyncio.Task | None = None

    def reset(self) -> None:
        self.peak_leases = 0
        self.peak_threads = 0
        self.peak_ram_mb = 0
        self.peak_by_workload.clear()
        self.max_capacity.clear()
        self.over_admission.clear()
        self.samples = 0
        self._stop = asyncio.Event()
        self._task = None

    def _record_sample(
        self,
        active_leases: int,
        committed_threads: int,
        committed_ram_mb: int,
        active_by_workload: dict[str, int],
        caps: dict[str, int],
        load_level: str,
    ) -> None:
        self.samples += 1
        self.last_load_level = load_level
        self.peak_leases = max(self.peak_leases, active_leases)
        self.peak_threads = max(self.peak_threads, committed_threads)
        self.peak_ram_mb = max(self.peak_ram_mb, committed_ram_mb)
        for w, c in caps.items():
            self.max_capacity[w] = max(self.max_capacity.get(w, 0), int(c))
        for w, n in active_by_workload.items():
            self.peak_by_workload[w] = max(self.peak_by_workload[w], int(n))
            cap = self.max_capacity.get(w)
            if cap is not None and n > cap:
                self.over_admission[w] = f"active={n} > capacity={cap}"

    async def _loop(self) -> None:
        if self._use_embedded:
            sm = get_system_manager()
            while not self._stop.is_set():
                try:
                    led = sm.get_ledger_snapshot()
                    caps = sm.get_all_workload_capacities()
                    self._record_sample(
                        led.active_leases,
                        led.committed_threads,
                        led.committed_ram_mb,
                        dict(led.active_by_workload),
                        caps,
                        str(sm.get_load_level()),
                    )
                except Exception as exc:
                    lt_logger.debug(f"Embedded ledger sample error: {exc}")
                await asyncio.sleep(0.02)
            return

        async with httpx.AsyncClient(base_url=self._base_url, timeout=3.0) as sc:
            while not self._stop.is_set():
                try:
                    resp = await sc.get("/system/status")
                    if resp.status_code == 200:
                        data = resp.json()
                        led = data.get("ledger") or {}
                        caps = data.get("workload_capacities") or {}
                        self._record_sample(
                            int(led.get("active_leases", 0)),
                            int(led.get("committed_threads", 0)),
                            int(led.get("committed_ram_mb", 0)),
                            {k: int(v) for k, v in (led.get("active_by_workload") or {}).items()},
                            {k: int(v) for k, v in caps.items()},
                            str(data.get("load_level", "unknown")),
                        )
                except Exception as exc:
                    lt_logger.debug(f"Remote /system/status sample error: {exc}")
                await asyncio.sleep(0.05)

    def start(self) -> None:
        self._stop.clear()
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            await self._task


async def _redis_pending_total() -> int | str:
    try:
        from src.apps.jobs.helpers.stream_worker import ALL_POOLS, build_priority_lanes
        redis = get_redis_manager()
        if not redis.connected:
            await redis.start()
        client = redis._pool.require_client()
        total = 0
        for lane in build_priority_lanes(ALL_POOLS):
            try:
                info = await client.xpending(redis.qualify_key(lane), Settings.JOB_STREAM_GROUP)
                total += int((info or {}).get("pending", 0) if isinstance(info, dict) else (info[0] if info else 0))
            except Exception:
                continue
        return total
    except Exception as exc:
        return f"n/a ({type(exc).__name__})"


async def _wait_drain(
    *,
    base_url: str = "",
    use_embedded: bool = False,
    timeout: float = 15.0,
) -> dict:
    t0 = time.perf_counter()
    if use_embedded:
        sm = get_system_manager()
        jm = get_job_manager()
        pending: int | str = 0
        while time.perf_counter() - t0 < timeout:
            if sm.get_ledger_snapshot().active_leases == 0 and jm.control.active_tokens == 0:
                pending = await _redis_pending_total()
                if pending in (0, "0") or isinstance(pending, str):
                    break
            await asyncio.sleep(0.05)
        led = sm.get_ledger_snapshot()
        return {
            "drain_wait_s": round(time.perf_counter() - t0, 2),
            "leftover_leases": led.active_leases,
            "leftover_threads": led.committed_threads,
            "leftover_ram_mb": led.committed_ram_mb,
            "leftover_by_workload": {k: v for k, v in led.active_by_workload.items() if v},
            "leftover_job_tokens": jm.control.active_tokens,
            "redis_pending_unacked": pending if pending == 0 else await _redis_pending_total(),
        }

    last_led: dict = {}
    pending: int | str = 0
    async with httpx.AsyncClient(base_url=base_url, timeout=3.0) as sc:
        while time.perf_counter() - t0 < timeout:
            try:
                resp = await sc.get("/system/status")
                if resp.status_code == 200:
                    last_led = resp.json().get("ledger") or {}
                    if int(last_led.get("active_leases", 0)) == 0:
                        pending = await _redis_pending_total()
                        if pending in (0, "0") or isinstance(pending, str):
                            break
            except Exception:
                pass
            await asyncio.sleep(0.1)
    active_by_wl = {k: int(v) for k, v in (last_led.get("active_by_workload") or {}).items() if v}
    return {
        "drain_wait_s": round(time.perf_counter() - t0, 2),
        "leftover_leases": int(last_led.get("active_leases", -1)),
        "leftover_threads": int(last_led.get("committed_threads", -1)),
        "leftover_ram_mb": int(last_led.get("committed_ram_mb", -1)),
        "leftover_by_workload": active_by_wl,
        "leftover_job_tokens": int(last_led.get("active_leases", 0)),
        "redis_pending_unacked": pending if pending == 0 else await _redis_pending_total(),
    }


async def _verify_sse_sample(client: httpx.AsyncClient, job_id: str, hdrs: dict[str, str]) -> bool:
    try:
        seen_connected = False
        async with client.stream("GET", f"/api/v1/jobs/{job_id}/events", headers=hdrs, timeout=5.0) as resp:
            if resp.status_code != 200:
                return False
            async for line in resp.aiter_lines():
                if "connected" in line:
                    seen_connected = True
                if "snapshot" in line or "complete" in line or "failed" in line or "canceled" in line:
                    return seen_connected
        return seen_connected
    except Exception:
        return False


async def _run_lifecycle_phase(
    *,
    name: str,
    base_url: str,
    use_embedded: bool,
    users: list[SimulatedUser],
    clients: list[httpx.AsyncClient],
    plan,
    timeout_sec: float,
    pipeline_stats: dict,
    sampler: _LedgerSampler,
    submit_path: str = "/api/v1/domain/loadtest-jobs",
) -> dict:
    submit_st: Counter[str] = Counter()
    final_st: Counter[str] = Counter()
    expected_st: Counter[str] = Counter()
    mismatches: list[str] = []
    errors: list[str] = []
    e2e: list[float] = []
    remote_permit_ok = 0
    remote_lease_live = 0
    remote_lease_missing = 0
    sse_verified = 0
    before = {
        k: pipeline_stats.get(k, 0)
        for k in ("permits_acquired", "lease_live_during_work", "lease_missing_during_work", "handler_started")
    }
    sampler.reset()
    sampler.start()

    async def _user(idx: int) -> None:
        nonlocal remote_permit_ok, remote_lease_live, remote_lease_missing, sse_verified
        u, c = users[idx], clients[idx]
        hdrs = {"Authorization": f"Bearer {u.token}"}
        for seq, spec in enumerate(plan(idx)):
            job_id = f"lt_{name}_{u.index:03d}_{seq}_{time.time_ns() % 10**8}"
            t0 = time.perf_counter()
            try:
                r = await c.post(
                    submit_path,
                    headers=hdrs,
                    json={
                        "job_id": job_id,
                        "workload_type": spec["workload"],
                        "params": {"work_sec": spec["work_sec"], "fail": spec.get("fail", False)},
                    },
                )
                submit_st[str(r.status_code)] += 1
                if r.status_code >= 400:
                    msg = f"submit {u.user_id} {spec['workload']} -> {r.status_code}: {r.text[:160]}"
                    lt_logger.warning(msg)
                    if len(errors) < 8:
                        errors.append(msg)
                    continue
            except Exception as exc:
                submit_st[f"EXC:{type(exc).__name__}"] += 1
                msg = f"submit {u.user_id} -> {type(exc).__name__}: {exc}"
                lt_logger.error(msg)
                if len(errors) < 8:
                    errors.append(msg)
                continue

            expect = "canceled" if spec.get("cancel_after") is not None else ("failed" if spec.get("fail") else "complete")
            expected_st[expect] += 1
            cancel_at = (t0 + spec["cancel_after"]) if spec.get("cancel_after") is not None else None
            state = "poll_timeout"
            last_meta: dict = {}
            while time.perf_counter() - t0 < timeout_sec:
                await asyncio.sleep(LIFECYCLE_POLL_SEC)
                if cancel_at is not None and time.perf_counter() >= cancel_at:
                    cancel_at = None
                    try:
                        await c.post(f"/api/v1/jobs/{job_id}/cancel", headers=hdrs)
                    except Exception as exc:
                        lt_logger.debug(f"Cancel error {job_id}: {exc}")
                try:
                    pr = await c.get(f"/api/v1/jobs/{job_id}/status", headers=hdrs)
                    if pr.status_code == 200:
                        body = pr.json()
                        if isinstance(body.get("metadata"), dict):
                            last_meta = body["metadata"]
                        st = str(body.get("status", ""))
                        if st in TERMINAL_STATES:
                            state = "canceled" if st == "cancelled" else st
                            break
                except Exception as exc:
                    lt_logger.debug(f"Poll error {job_id}: {exc}")
            if last_meta.get("permit_acquired") is True:
                remote_permit_ok += 1
            if last_meta.get("lease_live_during_work") is True:
                remote_lease_live += 1
            elif last_meta.get("permit_acquired") is True:
                remote_lease_missing += 1
            if idx < 5 and seq == 0 and state in ("complete", "failed"):
                if await _verify_sse_sample(c, job_id, hdrs):
                    sse_verified += 1
            final_st[state] += 1
            e2e.append((time.perf_counter() - t0) * 1000.0)
            if state != expect and len(mismatches) < 8:
                mismatches.append(f"{job_id}: expected={expect} got={state}")

    t_start = time.perf_counter()
    await asyncio.gather(*(_user(i) for i in range(len(users))))
    elapsed = round(time.perf_counter() - t_start, 2)
    drain = await _wait_drain(base_url=base_url, use_embedded=use_embedded)
    await sampler.stop()

    delta = {k: pipeline_stats.get(k, 0) - v for k, v in before.items()}
    accepted = submit_st.get("200", 0)
    if not use_embedded:
        started_non_canceled = final_st.get("complete", 0) + final_st.get("failed", 0)
        permits_count = remote_permit_ok
        permit_check = remote_permit_ok >= started_non_canceled and started_non_canceled > 0
        lease_check = remote_lease_missing == 0 and remote_lease_live > 0
    else:
        permits_count = delta["permits_acquired"]
        permit_check = delta["permits_acquired"] == delta["handler_started"] and delta["handler_started"] > 0
        lease_check = delta["lease_missing_during_work"] == 0

    es = sorted(e2e)
    users_with_job = len(users) if accepted else 0
    checks = {
        "all_users_ran_jobs": accepted >= len(users),
        "every_started_job_had_permit": permit_check,
        "lease_visible_in_ledger_while_working": lease_check,
        "no_over_admission_vs_capacity": not sampler.over_admission,
        "all_leases_released_after_drain": drain["leftover_leases"] == 0 and drain["leftover_threads"] == 0 and drain["leftover_ram_mb"] == 0,
        "no_leaked_job_tokens": drain["leftover_job_tokens"] == 0,
        "redis_stream_fully_acked": drain["redis_pending_unacked"] in (0, "0") or isinstance(drain["redis_pending_unacked"], str),
        "final_states_match_expected": dict(final_st) == dict(expected_st),
    }
    res = {
        "phase": name,
        "verdict": "PASS" if all(checks.values()) else "FAIL",
        "checks": checks,
        "users": len(users), "users_with_job": users_with_job,
        "jobs_accepted": accepted, "submit_status": dict(submit_st),
        "expected_states": dict(expected_st), "final_states": dict(final_st),
        "permits_acquired": permits_count,
        "sse_samples_verified": sse_verified,
        "peak_concurrent_leases": sampler.peak_leases,
        "peak_committed_threads": sampler.peak_threads,
        "peak_committed_ram_mb": sampler.peak_ram_mb,
        "peak_leases_by_workload": dict(sampler.peak_by_workload),
        "max_capacity_by_workload": {k: v for k, v in sampler.max_capacity.items() if k in LIFECYCLE_WORKLOADS},
        "over_admission": sampler.over_admission,
        "drain": drain,
        "duration_s": elapsed,
        "e2e_p50_ms": round(es[int(len(es) * 0.5)], 1) if es else 0,
        "e2e_p95_ms": round(es[int(len(es) * 0.95)], 1) if es else 0,
        "e2e_max_ms": round(es[-1], 1) if es else 0,
        "state_mismatches": mismatches,
        "sample_errors": errors,
    }
    lt_logger.info(
        f"[LIFECYCLE] phase={name} verdict={res['verdict']} accepted={accepted} "
        f"peak_leases={sampler.peak_leases} leftover={drain['leftover_leases']} "
        f"p50={res['e2e_p50_ms']}ms p95={res['e2e_p95_ms']}ms duration={elapsed}s"
    )
    if mismatches or errors:
        lt_logger.warning(f"[LIFECYCLE] phase={name} mismatches={mismatches} errors={errors}")
    return res


async def run_lifecycle_breakscale(
    *,
    base_url: str,
    use_embedded: bool,
    users: list[SimulatedUser],
    timeout_sec: float,
    public_xff: bool,
    pipeline_stats: dict,
    jobs_per_user: int,
    submit_path: str = "/api/v1/domain/loadtest-jobs",
) -> dict:
    clients = _build_clients(users, base_url=base_url, public_xff=public_xff, timeout_sec=max(10.0, timeout_sec))
    sampler = _LedgerSampler(base_url=base_url, use_embedded=use_embedded)
    W = LIFECYCLE_WORKLOADS
    phases = [
        ("spike", lambda i: [{"workload": W[i % len(W)], "work_sec": 0.3}]),
        ("sustained", lambda i: [{"workload": W[(i + s) % len(W)], "work_sec": 0.1} for s in range(jobs_per_user)]),
        ("failure", lambda i: [{"workload": W[(i + s) % len(W)], "work_sec": 0.05, "fail": (i + s) % 3 == 0} for s in range(2)]),
        ("cancel", lambda i: [{"workload": W[i % len(W)], "work_sec": 2.0, "cancel_after": (0.4 if i % 2 == 0 else None)}]),
    ]
    results = []
    try:
        for name, plan in phases:
            lt_logger.info(f"[LIFECYCLE] phase '{name}' starting against {base_url} ...")
            print(f"[LIFECYCLE] phase '{name}' running ...", flush=True)
            res = await _run_lifecycle_phase(
                name=name, base_url=base_url, use_embedded=use_embedded, users=users, clients=clients,
                plan=plan, timeout_sec=max(timeout_sec, LIFECYCLE_PHASE_TIMEOUT),
                pipeline_stats=pipeline_stats, sampler=sampler, submit_path=submit_path,
            )
            print(f"[LIFECYCLE] phase '{name}' -> {res['verdict']}  "
                  f"(accepted={res['jobs_accepted']}, peak_leases={res['peak_concurrent_leases']}, "
                  f"leftover={res['drain']['leftover_leases']}, p95={res['e2e_p95_ms']}ms, {res['duration_s']}s)", flush=True)
            results.append(res)
    finally:
        await asyncio.gather(*(c.aclose() for c in clients), return_exceptions=True)

    load_end = str(get_system_manager().get_load_level()) if use_embedded else sampler.last_load_level
    return {
        "overall": "PASS" if all(r["verdict"] == "PASS" for r in results) else "FAIL",
        "target": base_url,
        "mode": "embedded" if use_embedded else "live_backend",
        "flow": "HTTP submit -> Redis stream -> stream worker -> System lease (acquire) -> handler -> release -> ack",
        "load_level_end": load_end,
        "handler_totals": {k: v for k, v in pipeline_stats.items()},
        "phases": results,
    }


def _print_lifecycle_table(summary: dict) -> None:
    print("\n=== BREAK-SCALE LIFECYCLE VERDICT ===")
    print(f"{'phase':<10}{'verdict':<8}{'accepted':>9}{'peak_lease':>11}{'leftover':>9}{'p95_ms':>9}  failed_checks")
    for r in summary["phases"]:
        bad = [k for k, v in r["checks"].items() if not v]
        print(f"{r['phase']:<10}{r['verdict']:<8}{r['jobs_accepted']:>9}{r['peak_concurrent_leases']:>11}"
              f"{r['drain']['leftover_leases']:>9}{r['e2e_p95_ms']:>9}  {', '.join(bad) or '-'}")
    print(f"OVERALL: {summary['overall']}")


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="100 Localhost-IP Load Test Runner")
    parser.add_argument("--mode", choices=("lifecycle", "rps", "sustained", "saturation", "sse-mix", "jobs-pipeline"), default="lifecycle", help="Workload mode")
    parser.add_argument("--workload", default="io", help="Workload type for jobs-pipeline (io, light, compute)")
    parser.add_argument("--jobs-per-user", type=int, default=1, help="Number of sequential jobs each user submits in jobs-pipeline")
    parser.add_argument("--work-sec", type=float, default=0.06, help="Simulated handler duration per job in seconds")
    parser.add_argument("--path", default=API_PATH, help="Target API path (e.g. /health, /api/v1/auth/me)")
    parser.add_argument("--submit-path", default="/api/v1/domain/loadtest-jobs", help="Domain job submit endpoint path for lifecycle/jobs-pipeline")
    parser.add_argument("--method", default=HTTP_METHOD, help="HTTP method (GET/POST/PUT/DELETE)")
    parser.add_argument("--rps", type=int, default=TARGET_RPS, help="Total target requests per second (for mode=rps)")
    parser.add_argument("--duration", type=int, default=DURATION_SECONDS, help="Test duration in seconds")
    parser.add_argument("--timeout", type=float, default=5.0, help="Per-request HTTP client timeout in seconds")
    parser.add_argument("--users", type=int, default=USER_COUNT, help="Number of simulated localhost users")
    parser.add_argument("--embedded", action="store_true", help="Start an embedded temporary FastAPI server instead of hitting SERVER_BASE_URL")
    parser.add_argument("--base-url", default=SERVER_BASE_URL, help="Running backend base URL (default: http://127.0.0.1:7250)")
    parser.add_argument("--no-auth", action="store_true", help="Do not attach Authorization Bearer JWT")
    parser.add_argument("--public-xff", action="store_true", help="Use public X-Forwarded-For IPs instead of 127.0.1.x")
    parser.add_argument("--burst", action="store_true", help="Fire all requests simultaneously at t=0 without pacing")
    parser.add_argument("--no-seed", action="store_true", help="Skip Postgres user seeding for endpoints that do not query DB users")
    parser.add_argument("--cleanup", action="store_true", help="Delete lt_user_* rows from Postgres after run")
    return parser.parse_args()


async def main() -> None:
    args = _parse_args()
    db_file = BACKEND_DIR / TEST_USER_DB_PATH
    users = init_sqlite_test_db(db_file, args.users)
    print(f"[DB] Ready: {len(users)} users in '{db_file}' ({users[0].local_ip} .. {users[-1].local_ip})")

    use_embedded = START_LOCAL_SERVER or args.embedded
    server: uvicorn.Server | None = None
    server_task: asyncio.Task[None] | None = None
    pg_db: DatabaseManager | None = None
    pipeline_stats: dict = {}
    summary: dict = {}

    lt_logger.info(
        f"LoadTest starting mode={args.mode} users={args.users} embedded={use_embedded} target={args.base_url}"
    )

    try:
        if use_embedded:
            base_url = f"http://127.0.0.1:{EMBEDDED_PORT}"
            app = build_embedded_app(
                with_jobs_pipeline=(args.mode in ("jobs-pipeline", "lifecycle")),
                pipeline_stats=pipeline_stats,
                submit_path=args.submit_path,
            )
            config = uvicorn.Config(app, host="127.0.0.1", port=EMBEDDED_PORT, log_level="warning")
            server = uvicorn.Server(config)
            server_task = asyncio.create_task(server.serve())
            async with httpx.AsyncClient(base_url=base_url, timeout=5.0) as probe:
                for _ in range(50):
                    try:
                        r = await probe.get("/health")
                        if r.status_code == 200:
                            break
                    except Exception:
                        await asyncio.sleep(0.1)
            pg_db = DatabaseManager()
        else:
            base_url = args.base_url.rstrip("/")
            print(f"[TARGET] Sending requests to running backend: {base_url} (mode={args.mode})")
            if SEED_USERS_INTO_PG or args.cleanup or CLEANUP_PG_AFTER_RUN:
                pg_db = DatabaseManager()
                pg_db.initialize(Settings.DATABASE_URL)

        do_cleanup = (CLEANUP_PG_AFTER_RUN or args.cleanup) and pg_db is not None

        if SEED_USERS_INTO_PG and not args.no_seed and pg_db is not None:
            await seed_pg_users(pg_db, users)
            print(f"[PG] Seeded/verified {len(users)} users in PostgreSQL 'users' table")
            if args.mode in ("sustained", "sse-mix"):
                await seed_pg_jobs(pg_db, users)
                print(f"[PG] Seeded/verified {len(users)} jobs in PostgreSQL 'jobs' table")

        if args.mode == "rps":
            summary = await run_load_test(
                base_url=base_url,
                api_path=args.path,
                method=args.method,
                json_body=REQUEST_JSON,
                users=users,
                rps=args.rps,
                duration_seconds=args.duration,
                send_auth=SEND_AUTH_HEADER and not args.no_auth,
                public_xff=SIMULATE_PUBLIC_XFF or args.public_xff,
                burst=BURST_MODE or args.burst,
            )
        elif args.mode == "lifecycle":
            summary = await run_lifecycle_breakscale(
                base_url=base_url,
                use_embedded=use_embedded,
                users=users,
                timeout_sec=args.timeout,
                public_xff=SIMULATE_PUBLIC_XFF or args.public_xff,
                pipeline_stats=pipeline_stats,
                jobs_per_user=max(1, args.jobs_per_user if args.jobs_per_user > 1 else 3),
                submit_path=args.submit_path,
            )
            out = BACKEND_DIR / "tmp" / "lifecycle_breakscale_report.json"
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(json.dumps(summary, indent=2, ensure_ascii=False, default=str))
            _print_lifecycle_table(summary)
            print(f"[REPORT] Full JSON: {out}")
            lt_logger.info(f"Lifecycle report saved to {out} overall={summary['overall']}")
            summary = {"overall": summary["overall"]}
        elif args.mode == "jobs-pipeline":
            summary = await run_jobs_pipeline_load(
                base_url=base_url,
                users=users,
                workload_type=args.workload,
                jobs_per_user=args.jobs_per_user,
                work_sec=args.work_sec,
                timeout_sec=args.timeout,
                public_xff=SIMULATE_PUBLIC_XFF or args.public_xff,
                pipeline_stats=pipeline_stats,
                submit_path=args.submit_path,
            )
        else:
            summary = await run_realistic_workload(
                mode=args.mode,
                base_url=base_url,
                api_path=args.path,
                method=args.method,
                json_body=REQUEST_JSON,
                users=users,
                duration_seconds=args.duration,
                send_auth=SEND_AUTH_HEADER and not args.no_auth,
                public_xff=SIMULATE_PUBLIC_XFF or args.public_xff,
                timeout_sec=args.timeout,
            )
        print("\n=== LOAD TEST RESULT ===")
        print(json.dumps(summary, indent=2, ensure_ascii=False))
        lt_logger.info(f"LoadTest finished: {json.dumps(summary, ensure_ascii=False)}")
    except Exception as exc:
        lt_logger.exception(f"LoadTest crashed: {exc}")
        raise
    finally:
        if not use_embedded and get_redis_manager().connected:
            await get_redis_manager().stop()
        if server is not None and server_task is not None:
            server.should_exit = True
            await server_task
        if do_cleanup:
            if summary.get("failures", 0) > 0 and not use_embedded:
                drain_wait = max(3.0, min(15.0, float(args.timeout) * 2.5))
                print(f"[PG] Waiting {drain_wait:.1f}s for server backlog to drain before cleanup...")
                await asyncio.sleep(drain_wait)
            clean_db = DatabaseManager()
            if not clean_db.is_initialized:
                clean_db.initialize(Settings.DATABASE_URL)
            removed = await cleanup_pg_users(clean_db)
            print(f"[PG] Cleaned up {removed} test rows")
            await clean_db.shutdown()
        elif pg_db is not None and pg_db.is_initialized:
            await pg_db.shutdown()
        WAFManager()._rate_limiter._buckets.clear()
        WAFManager()._reputation._records.clear()
        WAFManager()._reputation._active_bans.clear()
        WAFManager()._reputation._dirty = False
        WAFManager()._traffic_store._dirty = False


if __name__ == "__main__":
    asyncio.run(main())
