---
name: single-canonical-ssot
description: >-
  Enforce a Single Canonical Data Point and Single Source of Truth (SSOT) across database schemas,
  backend domain logic, APIs/tools, and frontend UIs with zero fallbacks, zero legacy compatibility
  bridges, zero alternate lookups, and zero random hash IDs where canonical scoped names belong.
  Use this skill whenever designing new models/APIs, auditing a codebase for fallback paths or dual
  sources of truth, resolving DB-vs-backend-vs-UI data mismatches, implementing multi-tenant or
  per-project isolation with strict uniqueness and 409 conflict checks, or eliminating legacy tokens,
  shadow files, and duplicate identifier schemes.
---

# Single Canonical SSOT Engineering

Design, audit, and refactor systems so every domain fact has **one authoritative store**, **one canonical identity**, and **zero fallback paths** across every layer (`DB -> Core -> Services -> API/Tools -> UI`).

> Core Principle: Fallbacks hide bugs and split state. Fail fast at the boundary, enforce uniqueness in storage, and keep every layer structurally identical.

## The 6 Non-Negotiable SSOT Invariants

1. **One Authoritative Store Per Fact**: Never read runtime state from two places (for example, DB with JSON-file fallback). If a human-readable disk export (`mirror.json`) is needed for visibility or backups, generate it strictly **one-way from DB on mutation** and never read it during runtime resolution or authorization.
2. **One Canonical Identity (No Hash Masking)**: Use the domain's real canonical identifier as the primary key rather than minting random `uuid`/`hex` surrogate IDs alongside user-visible names, unless an immutable non-human surrogate is strictly required by domain semantics (such as sequential integers for event/log rows). Never show truncated hashes in the UI where a canonical name exists.
3. **Scope Isolation & Case-Insensitive Uniqueness**: Isolate child entities under their parent scope in the schema itself (for example, composite `PRIMARY KEY (project_name, name)` with `COLLATE NOCASE`). Identical child names across distinct parents are valid (`project-a/researcher` and `project-b/researcher`); duplicates within the same parent or duplicate global parent keys (`name` or `path`) must fail immediately with `409 Conflict` prompting the user to pick another name.
4. **Zero Legacy Fallbacks & Zero Silent Aliasing**: Never ship `value or derive_default()`, `get_by_id_or_name()`, `field_a ?? field_b`, legacy unversioned decryption fallbacks, or deprecated schema aliases. Migrate stored data cleanly once, delete old code paths immediately, and fail fast with typed exceptions when input or state is missing/invalid.
5. **Transactional Rename Cascades & Cache Coherence**: Primary key and identity renames must cascade atomically inside the same database transaction (`ON UPDATE CASCADE` plus explicit child-table updates for decoupled history tables like audit events or tasks) and immediately invalidate any in-memory caches.
6. **End-to-End Parity (`DB == Schema == API == UI`)**: Field names, types, URL parameters (`/{parent}/{child}`), and validation patterns must match identically across ORM models, Pydantic/DTO schemas, HTTP routes, MCP/CLI tools, and frontend interfaces.

## Mandatory Execution Workflow

### Phase 1: Parallel 4-Layer Audit (Do Not Patch Blindly)

Before writing code, inventory every fallback, dual lookup, and shadow store across the entire stack:

1. Run the bundled scanner for fast structural hotspots:
   ```bash
   python ./scripts/audit_ssot.py <target_directory>
   ```
2. Walk all 4 architectural layers using [the SSOT Audit Checklist](./references/audit-checklist.md):
   - **Layer 1 — Persistence & Schema**: Duplicate PKs vs natural names, JSON-vs-DB dual reads, missing uniqueness or FK cascade rules.
   - **Layer 2 — Core Domain & Security**: Auto-derived names, dual lookup functions, stale ORM session reads, legacy crypto/auth fallbacks.
   - **Layer 3 — Services, APIs & Tools**: Alternate parameter aliases, mismatched ID types (`str` vs `int`), missing cross-scope authorization checks.
   - **Layer 4 — Frontend & Clients**: `.slice()` on hash IDs, wrong auth token precedence, optional `|| null` name inputs, fallback property chains (`a.role ?? a.profile`).
3. Present the unified defect list grouped by layer before changing code if the scope is large.

### Phase 2: Lock the Canonical Target Contract

Decide and freeze these contracts before editing any implementation file:

- **SSOT Owner**: Which table owns each entity (and which disk/config files become strictly read-only inputs or one-way export mirrors).
- **Canonical Keys**: Exact regex/validation pattern, case-insensitivity (`COLLATE NOCASE`), and parent-scoped composite PKs.
- **Conflict Semantics**: Duplicate root entity (`409`), duplicate child in same parent (`409`), same child name in different parents (allowed).
- **Cascade Map**: Every child/audit/work-item column referencing an entity name and how `rename` and `delete` affect it.
- **API & UI Route Scheme**: Scoped canonical URLs (for example `/projects/{project_name}/agents/{agent_name}`) replacing flat random ID endpoints.

If any requirement (such as deleting audit history vs preserving history on entity delete, or allowed naming rules) is ambiguous, stop and clarify with the user first.

### Phase 3: Clean Cutover Implementation (`DB -> Core -> API -> UI`)

Refactor strictly bottom-up in one clean cut (no temporary compatibility bridges), consulting [Patterns & Pitfalls](./references/patterns-and-pitfalls.md) as you implement:

1. **DB Models & Repositories**:
   - Define canonical natural/composite PKs, `UNIQUE` constraints, and `ON UPDATE CASCADE`.
   - Call `await session.flush()` after parent inserts so child FKs in the same transaction never fail ordering.
   - Attach `.execution_options(populate_existing=True)` on `SELECT` queries so re-reading after Core `UPDATE` statements inside an `AsyncSession` never returns stale identity-map values (do not use `session.expire_all()` across async boundaries).
2. **Domain / Core Logic**:
   - Enforce single-version cryptography/tokens (fail fast if stored ciphertext lacks current version prefix).
   - Remove all fallback getters, `derive_*` auto-namers, and legacy aliases.
3. **Services, Routers & Tools**:
   - Bind API paths and tool contexts cleanly to `(scope_name, entity_name)`.
   - Enforce cross-scope isolation explicitly inside shared resource handlers.
4. **Frontend / UI**:
   - Remove optional-name fallbacks; enforce required canonical inputs and surface `409 Conflict` errors inline.
   - Fix auth header precedence (`privilegedKey || sessionToken`) and eliminate hash slicing in UI tables/headers.

### Phase 4: Schema Rebuild & Data Migration (Live Databases)

Additive schema migrators (`ADD COLUMN`) do **not** modify primary keys or drop legacy PK columns on existing SQLite tables.

1. Preserve unrelated tables (auth, users, sessions).
2. Snapshot existing valid domain entities and audit history in memory.
3. Drop only the refactored domain tables and recreate them from canonical ORM models.
4. Seed projects/parents and register active children through the **real domain manager/service methods** so validation, normalized keys, `v2:` encryption, and export mirrors are exercised cleanly.
5. Verify that direct connector/token resolution and export mirrors match DB 100%.

### Phase 5: Empirical Verification & Negative Proof

Do not consider the refactor complete until ALL checks pass after your final edit:

1. **Tamper / Delete Mirror Proof**: Modify or remove the one-way export file on disk in an automated test and prove runtime authorization/behavior reads exclusively from the DB SSOT without falling back or breaking.
2. **Isolation & Conflict Proof**: Test duplicate parent name (`409`), duplicate parent path (`409`), duplicate child in same parent (`409`), identical child name in two different parents (`201`), and cross-parent access denial (`403`/`404`).
3. **Rename Cascade Proof**: Rename parent and child entities; verify child configs, audit logs, and tasks resolve exclusively under the new canonical names and 404 under old names.
4. **Build & Typecheck**: Run full backend test suite, static linter, and frontend TypeScript/production build (`tsc --noEmit` + framework build).
