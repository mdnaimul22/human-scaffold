# Canonical SSOT Patterns & Empirical Pitfalls

Battle-tested engineering solutions to real edge cases encountered during end-to-end SSOT refactors.

## 1. Composite Scoped PKs & Rename Cascades (SQLite / SQLAlchemy)

Use natural parent-scoped composite keys instead of random hex UUIDs:

```python
class Project(Base):
    __tablename__ = "projects"
    name: Mapped[str] = mapped_column(String(80, collation="NOCASE"), primary_key=True)
    path: Mapped[str] = mapped_column(Text, unique=True, nullable=False)

class Agent(Base):
    __tablename__ = "agents"
    project_name: Mapped[str] = mapped_column(
        String(80, collation="NOCASE"),
        ForeignKey("projects.name", ondelete="CASCADE", onupdate="CASCADE"),
        primary_key=True,
    )
    name: Mapped[str] = mapped_column(String(80, collation="NOCASE"), primary_key=True)
```

- Enable `PRAGMA foreign_keys=ON` on **every** SQLite connection checkout (`@event.listens_for(engine, "connect")`).
- For history/audit tables where audit rows must survive entity deletion (`ON DELETE CASCADE` only on project deletion, not individual agent deletion), omit the FK to `agents` and cascade renames explicitly inside the same DB transaction (`update(AuditEvent).where(...).values(agent_name=new_name)`).

## 2. Async SQLAlchemy ORM Ordering & Fresh Reads

### Pitfall A: `FOREIGN KEY constraint failed` in Unit-of-Work
When adding a `Project` and child `Agent` in the same session **without** an ORM `relationship()`, SQLAlchemy does not guarantee parent `INSERT` runs before child `INSERT`.
- **Fix**: Always `await session.flush()` inside `add_parent()` immediately after `session.add(parent)`.

### Pitfall B: Stale Identity Map Reads After Core `UPDATE`
Running `await session.execute(update(Agent).values(...))` updates SQLite but leaves any `Agent` already loaded in `session` with stale attributes. Re-running `select(Agent)...` returns the cached stale Python instance.
- **Avoid**: Calling `session.expire_all()` before accessing attributes outside an async awaitable (`MissingGreenlet` crash in `aiosqlite` / asyncio).
- **Fix**: Attach `.execution_options(populate_existing=True)` on `get_by_name`, `get_agent`, and `get_by_token_hash` `select(...)` statements so SQLAlchemy always refreshes attributes from the fresh `SELECT` result without lazy IO.

## 3. Mirror-Only Disk Exports (Never Read Back)

If users expect a workspace file (`data/.../projects.json`) for inspection/backups:
- Make DB mutations call a single async exporter (`export_from_db()`) under a lock using atomic write/replace.
- Delete every code path that reads that file at boot or runtime.
- **Test requirement**: Explicitly corrupt or tamper with the JSON file in an integration test and assert that runtime APIs and tool calls still enforce DB state (`0` fallback).

## 4. Strict Fail-Closed Cryptography

Never maintain `try v2 -> except: try v1` chains for tokens or secrets:
- Require a strict version prefix (`v2:`) using PBKDF2-HMAC-SHA256 derived keys.
- Raise `PermissionDeniedError` immediately if ciphertext lacks the prefix (e.g. old `gAA...` v1 Fernet tokens).
- Upgrade old tokens offline during DB migration via `register_agent` / `rotate`.

## 5. Clean-Break Table Rebuild vs `ALTER TABLE`

Lightweight `ADD COLUMN` startup migrators cannot change primary key definitions (`id VARCHAR(32)` -> `(project_name, name)`) or drop legacy PK columns in SQLite:
1. Snapshot existing non-governance tables untouched (`users`, `sessions`).
2. Extract active entity specs from DB/snapshot in memory, keeping audit rows mapped to canonical names.
3. Drop only the changed domain tables, call `create_tables()`, and re-seed via the application's real domain manager (`add_project`, `register_agent`).

## 6. Frontend Parity & Auth Precedence

- **Auth token precedence**: Governance/admin requests must evaluate `getAdminKey() || getToken()`. Evaluating `getToken() || getAdminKey()` lets a stale user JWT mask the admin key and cause spurious `403 Forbidden` responses.
- **Composite row keys**: When child names can repeat across parents (`example/researcher`, `vidula/researcher`), key React rows, busy states, and detail routes by `${projectName}/${agentName}`, never by `agent_name` alone.
- **Friendly Conflict UX**: Surface backend `409 Conflict` `detail` verbatim ("Project 'example' already exists; please choose another name") via inline alert and toast.
