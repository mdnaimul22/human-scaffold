# Human Scaffold

A domain-adaptable backend scaffold with built-in infrastructure control planes (`auth`, `system` hardware/resource leasing, `jobs` priority Redis Streams, `sse`, `db`, `redis`, `waf`, `docker`, `nginx`, `certbot`, `tunnel`, `git`) and auto-discovered `domain/` plug-in slots for rapid application development.

## Quick Start

```bash
cd backend
pip install -r requirements.txt
python main.py      # Terminal 1: API server + Docker DB/Redis bootstrap (http://127.0.0.1:7250)
python worker.py    # Terminal 2: Dedicated Redis Stream job worker
```

## Documentation

See the full backend developer guide in **[backend/README.md](backend/README.md)** for:
- Assigning domain config parameters (`env/` + `src/config/domain/`)
- Creating domain schemas, DB models/repositories, core logic, services, and routers
- Using Auth guards (`get_current_user`, `get_optional_user`, `require_scope`) in routes
- Registering background jobs (`JobManager`, `main.py`, `worker.py`)
- Configuring and streaming SSE channels (`data/apps/sse/channels.json`, `EventStreamService`)
- Running tests and the 100-user lifecycle load test (`scripts/load_test_100_users.py`)
