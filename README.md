# Human Scaffold

A domain-adaptable FastAPI backend scaffold where core infrastructure (`auth`, `system` resource governance, `jobs` priority queues, `redis`, `sse`, `db`, `waf`, `docker`, `nginx`, `certbot`, `tunnel`, `git`) lives under `src/apps/` as reusable, domain-agnostic modules, and your application's business features plug cleanly into dedicated `domain/` slots with automatic discovery.

---

## Table of Contents

1. [Architecture Overview](#1-architecture-overview)
2. [Directory Map: Core vs. Domain](#2-directory-map-core-vs-domain)
3. [Quick Start & Running](#3-quick-start--running)
4. [Step-by-Step Domain Development Guide](#4-step-by-step-domain-development-guide)
   - [4.1 Config Parameters (`env/` + `src/config/domain/`)](#41-config-parameters-env--srcconfigdomain)
   - [4.2 Request/Response Schemas (`src/schema/domain/`)](#42-requestresponse-schemas-srcschemadomain)
   - [4.3 Database Models & Repositories (`src/db/domain/`)](#43-database-models--repositories-srcdbdomain)
   - [4.4 Core Logic, Validators & AI Agents (`src/core/`)](#44-core-logic-validators--ai-agents-srccore)
   - [4.5 Services (`src/services/domain/`)](#45-services-srcservicesdomain)
   - [4.6 Routers & Auth Guards (`src/routers/domain/` + `src/apps/auth`)](#46-routers--auth-guards-srcroutersdomain--srcappsauth)
   - [4.7 Background Jobs & Workers (`JobManager` + `main.py` + `worker.py`)](#47-background-jobs--workers-jobmanager--mainpy--workerpy)
   - [4.8 SSE (Server-Sent Events) Configuration & Streaming](#48-sse-server-sent-events-configuration--streaming)
5. [Infrastructure Modules (`src/apps/`) Documentation](#5-infrastructure-modules-srcapps-documentation)
6. [Complete End-to-End Example (`reports` Feature)](#6-complete-end-to-end-example-reports-feature)
7. [Testing & Break-Scale Load Verification](#7-testing--break-scale-load-verification)
8. [`.gitignore` & Multi-Server Deployment Rules](#8-gitignore--multi-server-deployment-rules)

---

## 1. Architecture Overview

```mermaid
flowchart LR
    Client["Client / Frontend"] --> Nginx["Nginx / WAF"]
    Nginx --> API["FastAPI (main.py)\nRouters + Redis-Cached Auth"]
    API -->|"Reads / Writes"| DB["PostgreSQL\n(DatabaseManager)"]
    API -->|"Enqueue Priority Lane"| RedisStream["Redis Streams\n(premium > registered > guest)"]
    RedisStream -->|"Pull & WFQ"| Worker["Stream Worker (worker.py)"]
    Worker -->|"Acquire Lease (CPU/RAM/GPU)"| SysMgr["SystemManager\nResource Governor"]
    Worker -->|"Update Hot State + Terminal Sync"| DB
    Worker -->|"Publish Updates"| PubSub["Redis Pub/Sub"]
    PubSub -->|"Fanout"| SSE["SSE Manager\n(/api/v1/events & /jobs/{id}/events)"]
    SSE --> Client
```

### Golden Rules of This Scaffold

1. **Never put business logic in `src/apps/`**: `src/apps/*` is universal infrastructure. Subsystems inside `src/apps/` never import from `src/core/`, `src/services/`, or `src/routers/`.
2. **Use `*/domain/` plug-in slots**: Every extensible layer (`config`, `schema`, `db`, `helpers`, `providers`, `services`, `routers`) has a `domain/` directory with automatic discovery (`importlib`). Adding a feature rarely requires editing framework boilerplate.
3. **Separate API (`main.py`) and heavy workers (`worker.py`)**: By default (`JOB_EXECUTION_MODE=redis_stream`, `JOB_EMBEDDED_WORKER=false`), `main.py` accepts HTTP requests and pushes jobs to Redis Streams while `worker.py` executes them under `SystemManager` resource leases.

---

## 2. Directory Map: Core vs. Domain

| Layer | Infrastructure / Core (Don't Hardcode Domain Here) | Where You Build Your Domain Feature |
|---|---|---|
| **Environment templates** | `env/.env.example`, `env/.db.example`, ... | Add `env/.<feature>.example` (and local `env/.<feature>`) |
| **Settings** | `src/config/settings.py`, `src/config/apps/*` | `src/config/domain/<feature>.py` (auto-merged into `Settings`) |
| **Pydantic Schemas** | `src/schema/auth.py`, `jobs.py`, `system.py` | `src/schema/domain/<feature>.py` |
| **Database** | `src/db/system/`, `src/db/manager.py` | `src/db/domain/<feature>/models.py` & `repositories.py` |
| **Pure Core / Agents** | `src/core/agents/base.py`, `factory.py` | `src/core/<feature>/` & `data/agents/*.yaml` |
| **Helpers / Providers** | `src/helpers/`, `src/providers/` | `src/helpers/domain/`, `src/providers/domain/` |
| **Business Services** | `src/services/apps/*` | `src/services/domain/<feature>.py` |
| **HTTP Routes** | `src/routers/apps/*` | `src/routers/domain/<feature>.py` (auto-mounted by `main.py`) |
| **Job Handlers** | `src/apps/jobs/` | Register in `_startup_domain()` (`main.py`) & `_startup_domain_worker()` (`worker.py`) |
| **Live SSE Channels** | `src/apps/sse/`, `src/services/apps/sse.py` | `data/apps/sse/channels.json` + `EventStreamService` |

---

## 3. Quick Start & Running

### Prerequisites
- Python 3.11+ (tested on Python 3.13)
- Docker (for automatic `app-postgres` & `app-redis` containers via `data/apps/docker/containers.json`)

### 1) Install dependencies
```bash
cd backend
pip install -r requirements.txt
```

### 2) Environment files
You do **not** need to copy `.example` files manually unless customizing before first run:
- `src/config/dotenv.py` runs `seed_env_files()` on import, creating any missing `env/.*` file from its `env/.*.example` template.
- Edit `env/.env`, `env/.db`, `env/.redis`, `env/.system` as needed for your machine.
- If Postgres (`5432`) or Redis (`6379`) ports are already occupied by another project on your host, update `host_port` in `data/apps/docker/containers.json` and matching ports in `env/.db` and `env/.redis`.

### 3) Run the backend
```bash
# Terminal 1: Start API server (also ensures Docker Postgres/Redis + creates DB tables)
python main.py

# Terminal 2: Start dedicated Redis Stream job worker
python worker.py
```

> **Single-process local dev shortcut:** Set `JOB_EMBEDDED_WORKER=true` in `env/.env` to run the stream worker inside `main.py` without starting a separate `worker.py` process. Keep `JOB_EMBEDDED_WORKER=false` in production so API latency stays isolated from heavy jobs.

### 4) Health & Docs
- Swagger UI (dev mode): `http://127.0.0.1:7250/docs`
- Liveness: `GET http://127.0.0.1:7250/health`
- Readiness: `GET http://127.0.0.1:7250/health/ready`
- Hardware & Lease Telemetry: `GET http://127.0.0.1:7250/system/status`

---

## 4. Step-by-Step Domain Development Guide

### 4.1 Config Parameters (`env/` + `src/config/domain/`)

All files in `env/` (except `*.example`) are automatically discovered by `discover_env_files()` in `src/config/dotenv.py`. All `BaseSettings` subclasses inside `src/config/domain/*.py` are automatically discovered by `discover_domain_settings()` and mixed into the global `Settings` singleton (`src/config/settings.py`).

1. **Create a template file** `env/.billing.example` (committed to Git):
   ```dotenv
   BILLING_CURRENCY=USD
   BILLING_MAX_FREE_CREDITS=10
   BILLING_WEBHOOK_SECRET=change-me
   ```
   *(On startup `seed_env_files()` copies this to `env/.billing`, which is gitignored.)*

2. **Create a settings class** in `src/config/domain/billing.py`:
   ```python
   from __future__ import annotations
   from pydantic import Field
   from pydantic_settings import BaseSettings


   class BillingSettings(BaseSettings):
       BILLING_CURRENCY: str = Field(default="USD", validation_alias="BILLING_CURRENCY")
       BILLING_MAX_FREE_CREDITS: int = Field(default=10, ge=0, validation_alias="BILLING_MAX_FREE_CREDITS")
       BILLING_WEBHOOK_SECRET: str = Field(default="", validation_alias="BILLING_WEBHOOK_SECRET")
   ```

3. **Use it anywhere** via `Settings`:
   ```python
   from src.config import Settings

   currency = Settings.BILLING_CURRENCY
   ```

---

### 4.2 Request/Response Schemas (`src/schema/domain/`)

Put Pydantic v2 models in `src/schema/domain/<feature>.py`:

```python
# src/schema/domain/reports.py
from __future__ import annotations
from pydantic import BaseModel, Field


class ReportCreateRequest(BaseModel):
    title: str = Field(min_length=1, max_length=120)
    source_url: str = Field(min_length=5)


class ReportSubmittedResponse(BaseModel):
    report_id: str
    job_id: str
    status: str
```

`src/schema/domain/__init__.py` resolves domain symbols automatically:
```python
from src.schema.domain import ReportCreateRequest, ReportSubmittedResponse
```

---

### 4.3 Database Models & Repositories (`src/db/domain/`)

`src/db/helpers/registry.py` (`discover_branches()`) automatically scans every package under `src/db/domain/<branch>/` that contains a `models.py`. When `db_manager.create_tables()` runs at startup, all discovered tables are created automatically.

1. **Create a schema branch directory**:
   ```text
   src/db/domain/reports/
   ├── __init__.py
   ├── models.py
   └── repositories.py
   ```

2. **Define ORM models** in `src/db/domain/reports/models.py` using `Base` from `src.db.helpers.base`:
   ```python
   from __future__ import annotations
   from sqlalchemy import ForeignKey, String, Text
   from sqlalchemy.orm import Mapped, mapped_column
   from src.db.helpers.base import Base, TimestampMixin


   class Report(TimestampMixin, Base):
       __tablename__ = "reports"

       id: Mapped[str] = mapped_column(String(64), primary_key=True)
       user_id: Mapped[str] = mapped_column(String(64), ForeignKey("users.id"), index=True)
       job_id: Mapped[str] = mapped_column(String(64), unique=True, index=True)
       title: Mapped[str] = mapped_column(String(120))
       status: Mapped[str] = mapped_column(String(32), default="queued", index=True)
       summary: Mapped[str | None] = mapped_column(Text, nullable=True)
   ```

3. **Define a repository** in `src/db/domain/reports/repositories.py` using `BaseStore`:
   ```python
   from __future__ import annotations
   from sqlalchemy import select
   from sqlalchemy.ext.asyncio import AsyncSession
   from src.db.helpers.store import BaseStore
   from .models import Report


   class ReportRepository(BaseStore[Report]):
       def __init__(self, session: AsyncSession) -> None:
           super().__init__(Report, session)

       async def list_for_user(self, user_id: str, limit: int = 50) -> list[Report]:
           stmt = select(Report).where(Report.user_id == user_id).limit(limit)
           res = await self.session.execute(stmt)
           return list(res.scalars().all())
   ```

4. **Re-export** in `src/db/domain/reports/__init__.py`:
   ```python
   from .models import Report
   from .repositories import ReportRepository

   __all__ = ["Report", "ReportRepository"]
   ```

5. **Opening DB sessions safely**:
   - In services/workers:
     ```python
     from src.db import get_db_manager

     async with get_db_manager().session_scope() as session:        # read/write (auto-commits)
         ...
     async with get_db_manager().read_session_scope() as session:   # read-only (uses read replicas if configured)
         ...
     ```
   - In FastAPI endpoints: `session: AsyncSession = Depends(get_session)` (only inject it when the route directly needs a session; do not hold it open across slow network/job calls).

---

### 4.4 Core Logic, Validators & AI Agents (`src/core/`)

Put pure domain algorithms, external processing pipelines, and AI agent workflows in `src/core/`:

- **Domain modules:** e.g. `src/core/reports/analyzer.py` — pure Python/async functions that receive typed inputs and return typed outputs (no `FastAPI` imports).
- **Declarative AI Agents:** Drop YAML configs in `data/agents/*.yaml` (see `data/agents/general.yaml`) and load them via `AgentFactory` from `src.core`:
  ```python
  from src.core import AgentFactory

  factory = AgentFactory()  # auto-discovers data/agents/*.yaml
  profile = factory.get_profile("general")
  ```
- **Validators:** Add Pydantic/business validation helpers in `src/core/validators/`.

---

### 4.5 Services (`src/services/domain/`)

Services sit between routers and `core/` + `db/` + `apps/`. `src/services/__init__.py` delegates unknown attribute lookups to `src/services/domain/` automatically.

Create `src/services/domain/reports.py`:
```python
from __future__ import annotations
import uuid
from src.apps import get_job_manager
from src.db import get_db_manager
from src.db.domain.reports import ReportRepository
from src.helpers import NotFoundError, PermissionDeniedError
from src.schema.domain import ReportCreateRequest, ReportSubmittedResponse


async def submit_report(
    payload: ReportCreateRequest,
    *,
    user_id: str,
    tier: str,
    client_ip: str,
) -> ReportSubmittedResponse:
    report_id = f"rep_{uuid.uuid4().hex[:12]}"
    job_id = f"job_{uuid.uuid4().hex[:12]}"

    async with get_db_manager().session_scope() as session:
        await ReportRepository(session).create(
            id=report_id,
            user_id=user_id,
            job_id=job_id,
            title=payload.title,
            status="queued",
        )

    await get_job_manager().submit(
        job_id=job_id,
        service_type="generate_report",
        client_ip=client_ip,
        workload_type="compute",
        user_id=user_id,
        target=payload.source_url,
        params={"report_id": report_id, "title": payload.title},
        tier=tier,
    )
    return ReportSubmittedResponse(report_id=report_id, job_id=job_id, status="queued")


async def get_report_for_user(report_id: str, *, user_id: str) -> dict:
    async with get_db_manager().read_session_scope() as session:
        report = await ReportRepository(session).get(report_id)
    if report is None:
        raise NotFoundError("Report", report_id)
    if report.user_id != user_id:
        raise PermissionDeniedError("Not authorized to view this report")
    return {"id": report.id, "job_id": report.job_id, "status": report.status, "summary": report.summary}
```

---

### 4.6 Routers & Auth Guards (`src/routers/domain/` + `src/apps/auth`)

`domain_routers()` in `src/routers/domain/__init__.py` scans every `.py` file (or package with `__init__.py`) in `src/routers/domain/`, picks up `router` (or any `APIRouter`), and `main.py` mounts them all automatically.

#### How Auth Works in Routers
Import guards from `src.apps.auth`:

| Dependency | Behavior | Use Case |
|---|---|---|
| `Depends(get_current_user)` (alias for `require_principal`) | Requires `Authorization: Bearer <jwt>`. Validates signature, checks Redis auth cache (`user`, `revoked_jti`, `jti_ok`) with Postgres fallback, returns `Principal`. | Protected user endpoints |
| `Depends(get_optional_user)` (alias for `optional_principal`) | Checks Bearer header, `?token=`, or `access_token` cookie; returns `Principal` or `None` if missing/invalid. | Public endpoints with optional personalization |
| `Depends(require_scope("admin"))` | Runs `require_principal` and enforces `"admin"` (or `"*"`) in `principal.scopes`. | Admin / privileged endpoints |

**`Principal` fields available in your route:**
- `user.user_id` (str), `user.tier` (`"guest"`, `"registered"`, `"premium"`, `"admin"`), `user.scopes` (`frozenset[str]`), `user.email`, `user.name`, `user.jti`, `user.access_token` (decrypted provider token if any).

**Client IP:** `request.state.client_ip` is automatically populated by request middleware (`src/helpers/middleware.py`).

#### Example Domain Router (`src/routers/domain/reports.py`)
```python
from __future__ import annotations
from fastapi import APIRouter, Depends, Request
from src.apps.auth import Principal, get_current_user, require_scope
from src.schema.domain import ReportCreateRequest, ReportSubmittedResponse
from src.services.domain import reports as report_service

router = APIRouter(prefix="/api/v1/reports", tags=["reports"])


@router.post("", response_model=ReportSubmittedResponse)
async def create_report(
    body: ReportCreateRequest,
    request: Request,
    user: Principal = Depends(get_current_user),
) -> ReportSubmittedResponse:
    return await report_service.submit_report(
        body,
        user_id=user.user_id,
        tier=user.tier,
        client_ip=request.state.client_ip,
    )


@router.get("/{report_id}")
async def read_report(
    report_id: str,
    user: Principal = Depends(get_current_user),
) -> dict:
    return await report_service.get_report_for_user(report_id, user_id=user.user_id)


@router.get("/admin/audit")
async def admin_audit(_admin: Principal = Depends(require_scope("admin"))) -> dict:
    return {"status": "ok"}
```

> **Performance & Pool Safety Note:** `get_current_user` uses Redis `MGET` (`_noop_session`) and opens **zero** PostgreSQL connections on cache hits. On cache miss, it opens and immediately closes a `read_session_scope()`, so it never holds a pooled connection hostage during your handler's execution.

---

### 4.7 Background Jobs & Workers (`JobManager` + `main.py` + `worker.py`)

When a job is submitted via `get_job_manager().submit(...)`:
1. `JobSubmission` validates quotas (per-IP, per-user, queue depth), checks deduplication (`content_hash`), writes initial `Job` state, and pushes to Redis Stream `jobs:stream:<pool>:<tier>`.
2. `StreamWorkerConsumer` (`worker.py`, or embedded in `main.py`) pulls jobs in strict tier order (`premium` > `registered` > `guest`) using Weighted Fair Queuing across worker pools (`io`, `compute`, `ml`, `light`).
3. `JobWorker` acquires a `ResourcePermit` (thread, RAM, and optional GPU/VRAM lease) from `SystemManager` before calling your handler, and guarantees release on completion, failure, or cancellation.

#### 1) Write your async job handler
Signature accepted by `JobRunner`:
```python
# src/core/reports/worker_handlers.py
from __future__ import annotations
import asyncio
from src.db import get_db_manager
from src.db.domain.reports import ReportRepository
from src.services.apps.sse import get_sse_service


async def handle_generate_report(
    target: str = "",
    params: dict | None = None,
    on_progress=None,
    resource_permit=None,
    **_extra,
) -> str:
    report_id = (params or {})["report_id"]
    threads = resource_permit.allocated_threads if resource_permit else 1
    use_gpu = bool(resource_permit and resource_permit.gpu_enabled)

    if on_progress is not None:
        on_progress(25, f"Processing with {threads} thread(s) (gpu={use_gpu})")

    # ... run actual CPU / IO / GPU work ...
    await asyncio.sleep(0.2)

    async with get_db_manager().session_scope() as session:
        await ReportRepository(session).update(report_id, status="complete", summary=f"Processed {target}")

    # Optional custom SSE push (in addition to automatic jobs channel progress!)
    await get_sse_service().emit(
        "reports",
        "status",
        "completed",
        entity_id=report_id,
        scope=report_id,
        payload={"report_id": report_id, "status": "complete"},
    )
    return ""  # or return an output file path for automatic artifact recording
```

#### 2) Register the handler in BOTH entry points
- In `main.py` inside `_startup_domain()` (used when `JOB_EMBEDDED_WORKER=true` or in tests):
  ```python
  async def _startup_domain() -> None:
      from src.core.reports.worker_handlers import handle_generate_report
      get_job_manager().register_handler("generate_report", handle_generate_report)
  ```
- In `worker.py` inside `_startup_domain_worker()` (used in production when running `python worker.py`):
  ```python
  async def _startup_domain_worker() -> None:
      from src.core.reports.worker_handlers import handle_generate_report
      get_job_manager().register_handler("generate_report", handle_generate_report)
  ```

#### 3) Built-in Job Management Endpoints
Once registered & submitted, these routes in `src/routers/apps/jobs.py` work automatically for the owning user (or admin):
- `GET /api/v1/jobs/{job_id}/status` — returns `JobProgress` (from Redis hot state, with Postgres fallback)
- `POST /api/v1/jobs/{job_id}/cancel` — cancels queued or running job & releases its `SystemManager` lease
- `GET /api/v1/jobs/{job_id}/events` — live SSE stream for that job's `lifecycle` & `progress` updates

**Available `workload_type` values:**
- `"io"`, `"network"` → routed to `io` pool (high concurrency, low CPU lock)
- `"compute"` → routed to `compute` pool (CPU-budgeted by `SystemManager`)
- `"ml"`, `"gpu"` → routed to `ml`/`compute` pool (requests GPU/VRAM lease; falls back to CPU if thermally throttled or VRAM full)
- `"light"`, `"background"` → routed to `light` pool

---

### 4.8 SSE (Server-Sent Events) Configuration & Streaming

The SSE plane (`src/apps/sse/` + `src/services/apps/sse.py` + `src/routers/apps/sse.py`) uses **Redis Pub/Sub** under the hood, so events published from `worker.py` are delivered seamlessly to clients connected to `main.py` (even across multiple pods).

#### Built-in Channels (`data/apps/sse/channels.json`)
- **`jobs`**: Sources `lifecycle` (`queued`, `leasing`, `committing`, `complete`, `canceled`, `failed`, `timeout`) and `progress` (`updated`). Scoped by `job_id`, owner-guarded (`jobs_channel_guard`), sends initial `snapshot` on connect.
- **`system`**: Sources `load`, `gpu`, `breaker`, `heartbeat`. Admin-only (`system_channel_guard`).

#### Method 1: Declarative Channel (`data/apps/sse/channels.json`)
Add your channel directly in `data/apps/sse/channels.json` (loaded automatically by `SseManager.start()`):
```json
{
  "channels": [
    {
      "channel": "reports",
      "public": false,
      "sources": [
        {
          "name": "status",
          "description": "Report generation status transitions",
          "event_types": ["started", "completed", "failed"]
        }
      ]
    }
  ]
}
```
Default authorization for non-public declarative channels (`EventStreamService.authorize_request`):
- Requires a valid access JWT (from `Authorization: Bearer`, `access_token` cookie, or `?token=`).
- Non-admin subscribers must pass `?scope=<user_id>` matching `claims.sub`, unless you attach a custom guard.

#### Method 2: Programmatic Channel with Custom Access Guard & Snapshot
For custom ownership rules (e.g. checking if the user owns `report_id` instead of matching `scope == user_id`), register the channel in `_startup_domain()` (`main.py`):

```python
# Inside _startup_domain() in main.py
from starlette.requests import Request
from src.apps.auth import decode_token_claims, is_jti_revoked_cached
from src.apps.sse import SseSnapshot, SseSourceSpec, get_sse_manager
from src.db import get_db_manager
from src.db.domain.reports import ReportRepository
from src.helpers import AuthenticationError, PermissionDeniedError
from src.services.apps.sse import get_sse_service


async def _reports_guard(request: Request, scope: str) -> str:
    token = request.headers.get("authorization", "")[7:].strip() or request.query_params.get("token", "").strip()
    if not token:
        raise AuthenticationError("Authentication required")
    claims = decode_token_claims(token, expected_type="access")
    if claims.jti and await is_jti_revoked_cached(claims.jti):
        raise AuthenticationError("Token has been revoked")
    report_id = scope.strip()
    if claims.tier != "admin":
        async with get_db_manager().read_session_scope() as session:
            rep = await ReportRepository(session).get(report_id)
        if rep is None or rep.user_id != claims.sub:
            raise PermissionDeniedError("Not authorized for this report stream")
    return report_id


get_sse_service().register_channel(
    "reports",
    [SseSourceSpec(name="status", description="Report updates", event_types=["started", "completed", "failed"])],
    public=False,
    guard=_reports_guard,
)
```

*(Note: When emitting from `worker.py`, make sure `"reports"` is also defined in `data/apps/sse/channels.json` so `SseManager` inside `worker.py` validates the channel/source before publishing to Redis.)*

#### Publishing Events
```python
from src.services.apps.sse import get_sse_service

await get_sse_service().emit(
    channel="reports",
    source="status",
    event_type="completed",
    entity_id=report_id,
    scope=report_id,          # matches subscriber's ?scope=...
    meta={"stage": "done"},
    payload={"report_id": report_id, "summary": "..."},
)
```

#### Subscribing from Frontend
Browser `EventSource` cannot send custom `Authorization` headers, so the SSE endpoints accept `?token=<jwt>` (or `access_token` cookie) in addition to `Authorization: Bearer`:
```javascript
// Generic channel stream
const es = new EventSource(
  `/api/v1/events/reports/stream?scope=${reportId}&sources=status&token=${accessToken}`
);

// Or built-in job progress stream
const jobStream = new EventSource(
  `/api/v1/jobs/${jobId}/events?token=${accessToken}`
);

jobStream.onmessage = (e) => {
  const evt = JSON.parse(e.data);
  console.log(evt);
};
```

#### SSE Tuning (`env/.sse`)
- `SSE_MAX_CONNECTIONS=200` — max simultaneous SSE clients per API process
- `SSE_QUEUE_MAXSIZE=128` — per-subscriber bounded queue (drops oldest if client stalls)
- `SSE_PING_INTERVAL_SEC=15` — keepalive ping interval
- `SSE_SEND_TIMEOUT_SEC=30.0` — slow-client disconnect timeout

---

## 5. Infrastructure Modules (`src/apps/`) Documentation

Every infrastructure module under `src/apps/` has its own specification and usage guide (see also the [Apps Architecture Overview](src/apps/README.md) and [Database Architecture](src/db/db.mdx.md)):

| Module | Purpose | Primary Config / Manifest | Documentation |
|---|---|---|---|
| **Auth** | JWT, Google OAuth, Fernet credential vault, Redis auth cache & route guards | `env/.env` | [src/apps/auth/auth.mdx.md](src/apps/auth/auth.mdx.md) |
| **System** | Host CPU/RAM/GPU telemetry, `LoadLevel` hysteresis, resource leases & circuit breakers | `env/.system` | [src/apps/system/system.mdx.md](src/apps/system/system.mdx.md) |
| **Jobs** | Tier-priority Redis Stream queues, WFQ workers, dedup, cancel & lease integration | `env/.env` | [src/apps/jobs/jobs.mdx.md](src/apps/jobs/jobs.mdx.md) |
| **Redis** | Async connection pool, streams (`xack_del`), atomic Lua dedup/quotas & Pub/Sub | `env/.redis` | [src/apps/redis/redis.mdx.md](src/apps/redis/redis.mdx.md) |
| **SSE** | Channel/source-governed live `text/event-stream` fanout via Redis Pub/Sub | `env/.sse`, `data/apps/sse/channels.json` | [src/apps/sse/sse.mdx.md](src/apps/sse/sse.mdx.md) |
| **Docker** | Declarative Postgres/Redis/sidecar container lifecycle & host port probing | `data/apps/docker/containers.json` | [src/apps/docker/docker.mdx.md](src/apps/docker/docker.mdx.md) |
| **Nginx** | Reverse proxy vhost compilation, SSL injection & zero-downtime `nginx -t` reload | `env/.env` | [src/apps/nginx/nginx.py.mdx.md](src/apps/nginx/nginx.py.mdx.md) |
| **Certbot** | Microsecond X.509 certificate audits & HTTP-01 Let's Encrypt issuance | `env/.env` | [src/apps/certbot/certbot.mdx.md](src/apps/certbot/certbot.mdx.md) |
| **WAF** | Token-bucket rate limiting, OWASP rule inspection, anomaly scoring & IP bans | `env/.env` | [src/apps/waf/waf.py.mdx.md](src/apps/waf/waf.py.mdx.md) |
| **Tunnel** | Public HTTPS exposure via `cloudflared` or `tailscale` with auto-restart | `env/.tunnel` | [src/apps/tunnel/tunnel.mdx.md](src/apps/tunnel/tunnel.mdx.md) |
| **Git Sync** | Sparse upstream repository syncing, atomic forwarding & surgical commits | `env/.gitsync` | [src/apps/git/git.mdx.md](src/apps/git/git.mdx.md) |

---

## 6. Complete End-to-End Example (`reports` Feature)

Checklist of files to create/update when adding a new domain feature:

1. `env/.reports.example` → feature-specific config defaults
2. `src/config/domain/reports.py` → `ReportsSettings(BaseSettings)`
3. `src/schema/domain/reports.py` → Pydantic request/response models
4. `src/db/domain/reports/{__init__.py, models.py, repositories.py}` → SQLAlchemy models & `BaseStore` repo
5. `src/core/reports/worker_handlers.py` → pure logic + async job handler + `get_sse_service().emit(...)`
6. `src/services/domain/reports.py` → orchestrates DB + `get_job_manager().submit(...)`
7. `src/routers/domain/reports.py` → FastAPI `router` using `Depends(get_current_user)`
8. `data/apps/sse/channels.json` → declare `"reports"` SSE channel/sources (if using custom SSE)
9. `main.py` (`_startup_domain`) & `worker.py` (`_startup_domain_worker`) → register `"generate_report"` handler (and custom SSE guard if non-public custom scope is needed)

No edits needed to `src/apps/`, `src/routers/__init__.py`, `src/config/settings.py`, or `src/db/manager.py` — all domain slots auto-discover cleanly.

---

## 7. Testing & Break-Scale Load Verification

### Unit & Integration Tests
```bash
cd backend
pytest tests/apps/auth tests/apps/jobs tests/apps/system tests/apps/redis tests/apps/sse -q
```

### 100-User Lifecycle & Load Simulation
`scripts/load_test_100_users.py` simulates 100 distinct users (`127.0.1.1` .. `127.0.1.100`) with real JWT tokens and exercises the full `HTTP -> WAF/Auth -> Redis Stream -> Worker -> SystemManager Lease/Release -> Ack/Delete` pipeline across 4 phases (`spike`, `sustained`, `failure`, `cancel`):

```bash
# Self-contained embedded server test (starts API + worker on port 18766)
python scripts/load_test_100_users.py --mode lifecycle --embedded

# Or target a running backend + worker.py on port 7250
python scripts/load_test_100_users.py --mode sustained --base-url http://127.0.0.1:7250
```

Full JSON report is written to `tmp/lifecycle_breakscale_report.json`.

---

## 8. `.gitignore` & Multi-Server Deployment Rules

- **Tracked in Git:**
  - `env/*.example` (all 9 environment templates)
  - `data/agents/*.yaml`
  - `data/apps/sse/channels.json`
  - `data/apps/docker/containers.json`
- **Ignored by Git (machine-local & runtime state):**
  - Active `env/.env`, `env/.db`, `env/.redis`, `env/.system`, `env/.models`, etc.
  - Runtime state under `data/apps/nginx/`, `data/apps/tunnel/`, `data/providers/`, `data/waf/`
  - `logs/`, `tmp/`, `*.db`, `*.sqlite`
- **Multi-server port conflicts:** If another server already uses ports `5432` or `6379`, keep your machine-specific `host_port` (`5434` / `6381`) in `env/.db` and `env/.redis` (ignored) and adjust `data/apps/docker/containers.json` locally on that server.
