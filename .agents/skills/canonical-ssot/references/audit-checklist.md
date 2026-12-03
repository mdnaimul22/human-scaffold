# SSOT & Zero-Fallback Audit Checklist

Use this checklist during **Phase 1** to systematically uncover every secondary source of truth, silent fallback, and identity mismatch across all layers.

## 1. Persistence & Database Layer

- [ ] **Split Stores (DB vs File)**: Does runtime code read `*.json` / `*.yaml` configs when DB rows are missing or on startup fallback?
- [ ] **Shadow Surrogate Keys**: Do tables use random `uuid.uuid4().hex` PKs for named entities where a canonical `name` or `(scope_name, name)` composite PK prevents duplicates natively?
- [ ] **Case Collisions**: Are SQLite/SQL columns missing `COLLATE NOCASE` (or lower-case unique indexes), allowing `"Example"` and `"example"` to collide or duplicate?
- [ ] **Missing Foreign Key Enforcement**: Is SQLite `PRAGMA foreign_keys = ON` verified at connection checkout?
- [ ] **Broken Cascade Rules**: Do child tables lack `ON UPDATE CASCADE` or explicit transactional updates when a parent or agent is renamed?
- [ ] **Schema Drift in Migrations**: Do existing `app.db` files retain old primary keys or nullable columns from prior versions?

## 2. Core Domain & Security Layer

- [ ] **Auto-Derivation Fallbacks**: Functions like `derive_name_from_path()`, `name or fallback`, or silent slug generation masking missing required user input.
- [ ] **Dual Lookup Signatures**: Methods such as `find_entity(id_or_name)`, `get_by_identifier()`, or `SELECT ... WHERE id = :x OR lower(name) = :x`.
- [ ] **Legacy Crypto / Auth Fallbacks**: Multi-branch token/secret decryptors (`try v2 else try v1 else jwt_secret`) allowing weak or downgraded formats at runtime.
- [ ] **Stale Identity Maps / Caches**: Caching auth snapshots without bumping a DB epoch/fingerprint on update, or reading stale SQLAlchemy ORM instances after Core `update()` statements.
- [ ] **Dynamic Fallback Reads**: `getattr(obj, "new_field", getattr(obj, "old_field", default))`, `hasattr(...)` duck-typing branches, or partial dict merging across sources.

## 3. Service, Router & Tool Layer

- [ ] **Mismatched Identifiers in URLs**: Endpoints like `/items/{random_id}?project_id=...` instead of canonical scoped resources `/projects/{project_name}/items/{item_name}`.
- [ ] **Generic Conflict Masking**: Raising raw `Exception` / `400` / `500` instead of explicit `409 Conflict` when unique domain constraints fail.
- [ ] **Cross-Scope Leaks**: Shared task/review/resource services querying by item ID without scoping `WHERE project_name = :current_project`.
- [ ] **DTO vs Storage Type Drift**: Serializing sequence IDs as strings in one endpoint and integers in another, or preserving renamed field pairs (`role` vs `profile`, `root` vs `path`, `id` vs `job_id`).

## 4. Frontend & Client Layer

- [ ] **Hash Slicing in UI**: Patterns like `{ev.agent_id.slice(0, 12)}` or `{t.task_id.slice(0, 10)}` showing cryptic truncated hex instead of canonical names or `#id`.
- [ ] **Optional Name Inputs**: Forms sending `name: input.trim() || null` instead of marking canonical names required with pattern validation.
- [ ] **Broken Auth Precedence**: Sending `getUserJwt() || getAdminKey()` so a leftover user session overrides the privileged admin token and triggers `403`.
- [ ] **Fallback Property Chains**: Frontend types or JSX holding `item.role ?? item.profile`, `item.project.root`, or querying `?project_id=` when the API moved to `?project_name=`.
- [ ] **Incomplete State Sync on Delete/Rename**: Removing or renaming an entity without resetting `selectedEntity` in Zustand/global store.
