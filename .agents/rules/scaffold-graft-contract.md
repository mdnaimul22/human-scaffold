---
trigger: always_on
name: scaffold_graft_contract
description: Universal Scaffold-vs-Domain isolation contract ensuring RepoGraft can sync shared infrastructure into any project with zero collisions.
---

# Universal Scaffold & Graft-Safe Contract

> *"Scaffold owns infrastructure. Projects own their domain. Neither edits the other's files."*

## 1. Layer Ownership Matrix

Every backend layer in `src/` enforces a strict **Scaffold vs Domain** boundary so RepoGraft can synchronize updates from `human-scaffold` into any downstream repository safely.

| Layer | Scaffold-Owned (Synced via RepoGraft) | Domain-Owned (Project Exclusive) | Extension Mechanism |
|:---|:---|:---|:---|
| `.agents/` | Entire `.agents/` (`prune: true`) | None | Universal agent rules & skills |
| `src/apps/` | Entire `src/apps/` (`prune: true`) | None | Runtime hooks (`register_workload`, `set_gpu_capability_probe`, `set_metadata_enricher`, `set_completion_callback`) |
| `src/config/` | `apps/`, `paths.py`, `files.py`, `dotenv.py`, `logger.py`, `reloader.py`, `settings.py`, `__init__.py`, `domain/__init__.py` | `src/config/domain/*.py` + `env/.<domain>` | `discover_env_files()` auto-loads all non-example `env/*` files; `discover_app_settings()` (`apps/`) and `discover_domain_settings()` (`domain/`) auto-compose into `Settings` with full Pydantic validation + `EnvHotReloader` |
| `src/db/` | `manager.py`, `helpers/`, `system/`, `__init__.py`, `domain/__init__.py` | `src/db/domain/<branch>/{models.py,repositories.py,__init__.py}` | `discover_branches()` + PEP 562 `__getattr__` via `resolve_domain_symbol()` |
| `src/schema/` | `auth.py`, `common.py`, `agent.py`, `jobs.py`, `system.py`, `__init__.py`, `domain/__init__.py` | `src/schema/domain/*.py` | PEP 562 `__getattr__` resolves domain schemas via `from src.schema import ...` |
| `src/helpers/` | Base helpers + `__init__.py`, `domain/__init__.py` | `src/helpers/domain/*.py` | PEP 562 `__getattr__` resolves domain helpers via `from src.helpers import ...` |
| `src/providers/` | `email.py`, `google.py`, `llm/`, `proxy/`, `__init__.py`, `domain/__init__.py` | `src/providers/domain/*.py` | PEP 562 `__getattr__` resolves domain providers via `from src.providers import ...` |
| `src/services/` | `apps/`, `__init__.py`, `domain/__init__.py` | `src/services/domain/*.py` | PEP 562 `__getattr__` resolves domain services via `from src.services import ...` |
| `src/routers/` | `apps/`, `__init__.py`, `domain/__init__.py` | `src/routers/domain/*.py` | `domain_routers()` auto-mounts domain `APIRouter` instances; PEP 562 resolves router symbols |
| `src/core/` | Never overwritten (`Safe` / project-owned) | All domain engines & validators | Project business logic lives exclusively here |

## 2. RepoGraft Sync Safety Rules

1. **Strict Mirror (`prune: true`)** is safe ONLY on 100% scaffold-owned directories:
   - `.agents`
   - `src/apps`
   - `src/config/apps`
   - `src/db/system`
   - `src/db/helpers`
   - `src/services/apps`
   - `src/routers/apps`
2. **Additive Sync (`prune: false` / Safe Mode)** MUST be used on hybrid parent directories containing `domain/`:
   - `src/config`
   - `src/db`
   - `src/schema`
   - `src/helpers`
   - `src/providers`
   - `src/services`
   - `src/routers`
3. **Never Modify Scaffold Files for Domain Needs**:
   - Need custom env settings? Drop an env file in `env/` (e.g., `env/.media`, `env/.governance`, `env/.billing`) AND optionally define typed fields in `src/config/domain/<name>.py` as a `BaseSettings` subclass — both are auto-discovered and composed into `Settings`.
   - Need custom DB tables? Add `src/db/domain/<branch>/models.py`.
   - Need custom API routes? Add `src/routers/domain/<name>.py` exporting `router = APIRouter(...)`.
   - Need custom user profile stats? Register via `auth_service.register_profile_enricher(...)` in `_startup_domain()`.
   - Need custom GPU canary or workload profiles? Register via `get_system_manager().set_gpu_capability_probe(...)` and `get_system_manager().register_workload(...)` in `_startup_domain()`.
   - Need custom job output metadata enrichment? Register via `get_job_manager().results.set_metadata_enricher(...)` in `_startup_domain()`.
