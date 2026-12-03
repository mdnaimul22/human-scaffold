from __future__ import annotations
import sys
import uuid
import pytest
from fastapi import APIRouter, FastAPI
from fastapi.testclient import TestClient
from pydantic import BaseModel
from src.apps.jobs import JobManager
from src.apps.system import SystemManager, WorkloadProfile
from src.apps.system.helpers import GpuDetector
from src.config import Settings, build_settings_class, delete, discover_env_files, ensure_dir, write_text
from src.db import DatabaseManager, UserRepository
from src.helpers.domain import resolve_domain_symbol as resolve_helper_symbol
from src.providers.domain import resolve_domain_symbol as resolve_provider_symbol
from src.routers.domain import domain_routers, resolve_domain_symbol as resolve_router_symbol
from src.schema.domain import resolve_domain_symbol as resolve_schema_symbol
from src.services.apps import auth as auth_service
from src.services.domain import resolve_domain_symbol as resolve_service_symbol


def test_config_auto_discovers_domain_env_files_and_typed_domain_settings() -> None:
    suffix = uuid.uuid4().hex[:6]
    domain_env = f"env/.custom_{suffix}"
    example_env = f"env/.custom_{suffix}.example"
    mod_file = f"src/config/domain/sample_{suffix}.py"
    mod_name = f"src.config.domain.sample_{suffix}"
    try:
        write_text(domain_env, "CUSTOM_DOMAIN_FLAG=enabled\nSAMPLE_DOMAIN_LIMIT=99\n")
        write_text(example_env, "IGNORED_EXAMPLE_KEY=1\n")
        write_text(
            mod_file,
            "from pydantic import Field\n"
            "from pydantic_settings import BaseSettings\n\n"
            "class SampleDomainSettings(BaseSettings):\n"
            "    SAMPLE_DOMAIN_LIMIT: int = Field(default=42, ge=1)\n",
        )
        discovered = discover_env_files()
        assert any(p.endswith(f"/env/.custom_{suffix}") for p in discovered)
        assert not any(p.endswith(f"/env/.custom_{suffix}.example") for p in discovered)

        composed_cls = build_settings_class(domain_root="src/config/domain")
        loaded = composed_cls(_env_file=discovered)
        assert loaded.SAMPLE_DOMAIN_LIMIT == 99
        assert isinstance(loaded.SAMPLE_DOMAIN_LIMIT, int)
        assert loaded.CUSTOM_DOMAIN_FLAG == "enabled"
        assert loaded.API_PORT == Settings.API_PORT
    finally:
        delete(domain_env)
        delete(example_env)
        delete(mod_file)
        sys.modules.pop(mod_name, None)


def test_schema_helpers_providers_services_domain_resolution() -> None:
    suffix = uuid.uuid4().hex[:6]
    created: list[tuple[str, str]] = [
        (f"src/schema/domain/sample_{suffix}.py", f"src.schema.domain.sample_{suffix}"),
        (f"src/helpers/domain/sample_{suffix}.py", f"src.helpers.domain.sample_{suffix}"),
        (f"src/providers/domain/sample_{suffix}.py", f"src.providers.domain.sample_{suffix}"),
        (f"src/services/domain/sample_{suffix}.py", f"src.services.domain.sample_{suffix}"),
    ]
    try:
        write_text(created[0][0], "from pydantic import BaseModel\nclass CustomContract(BaseModel):\n    name: str\n")
        write_text(created[1][0], "def custom_transform(val: str) -> str:\n    return val.upper()\n")
        write_text(created[2][0], "class CustomClient:\n    tag = 'external'\n")
        write_text(created[3][0], "class CustomDomainService:\n    kind = 'domain'\n")

        contract_cls = resolve_schema_symbol("CustomContract")
        assert issubclass(contract_cls, BaseModel)
        assert contract_cls(name="ok").name == "ok"

        helper_fn = resolve_helper_symbol("custom_transform")
        assert helper_fn("hello") == "HELLO"

        provider_cls = resolve_provider_symbol("CustomClient")
        assert provider_cls.tag == "external"

        svc_cls = resolve_service_symbol("CustomDomainService")
        assert svc_cls.kind == "domain"
    finally:
        for rel_path, mod_name in created:
            delete(rel_path)
            sys.modules.pop(mod_name, None)


def test_routers_domain_auto_discovery_and_mount() -> None:
    suffix = uuid.uuid4().hex[:6]
    rel_path = f"src/routers/domain/sample_{suffix}.py"
    mod_name = f"src.routers.domain.sample_{suffix}"
    try:
        write_text(
            rel_path,
            "from fastapi import APIRouter\n"
            "router = APIRouter(prefix='/api/v1/sample', tags=['sample'])\n"
            "@router.get('/ping')\n"
            "async def ping() -> dict[str, str]:\n"
            "    return {'pong': 'ok'}\n",
        )
        routers = domain_routers()
        assert any(isinstance(r, APIRouter) and r.prefix == "/api/v1/sample" for r in routers)
        found = resolve_router_symbol("router")
        assert isinstance(found, APIRouter)

        app = FastAPI()
        for r in routers:
            app.include_router(r)
        client = TestClient(app)
        resp = client.get("/api/v1/sample/ping")
        assert resp.status_code == 200
        assert resp.json() == {"pong": "ok"}
    finally:
        delete(rel_path)
        sys.modules.pop(mod_name, None)


@pytest.mark.asyncio
async def test_auth_profile_enricher_hook_populates_metadata() -> None:
    from unittest.mock import AsyncMock
    from src.db import User
    auth_service.clear_profile_enrichers()

    async def domain_stats(user_id: str, _session) -> dict[str, int | float | str | bool]:
        return {"projects_count": 7, "plan_flag": True, "owner_ref": user_id}

    auth_service.register_profile_enricher(domain_stats)
    try:
        user = User(id="usr_hook_1", email="hook@example.com", name="Hook User", tier="registered", status="active")
        profile = await auth_service.get_user_profile(user, AsyncMock())
        assert profile["metadata"]["projects_count"] == 7
        assert profile["metadata"]["plan_flag"] is True
        assert profile["metadata"]["owner_ref"] == "usr_hook_1"
    finally:
        auth_service.clear_profile_enrichers()


@pytest.mark.asyncio
async def test_jobs_pluggable_metadata_enricher_without_domain_imports() -> None:
    JobManager.reset_instance()
    SystemManager.reset_instance()
    rel_file = f"tmp/test_tmp/enrich_{uuid.uuid4().hex[:6]}.txt"
    try:
        write_text(rel_file, "universal artifact content")
        jm = JobManager(journal_path=f"tmp/test_tmp/journal_{uuid.uuid4().hex[:6]}.json")

        async def custom_enricher(path: str, meta: dict) -> None:
            meta["custom_enriched"] = True
            meta["artifact_path_len"] = len(path)

        jm.results.set_metadata_enricher(custom_enricher)
        from src.apps.jobs import JobRecord

        job = JobRecord("job_enrich_1", "generic_task", "127.0.0.1")
        await jm.results.record_file(job, rel_file)
        assert job.metadata is not None
        assert job.metadata["custom_enriched"] is True
        assert job.metadata["artifact_path_len"] == len(rel_file)
    finally:
        delete(rel_file)
        JobManager.reset_instance()
        SystemManager.reset_instance()


def test_gpu_detector_pluggable_capability_probe() -> None:
    detector = GpuDetector(capability_probe=lambda: (True, ["cuda", "fp16"], None))
    verified, caps, reason = detector.probe_capabilities(force=True)
    assert verified is True
    assert caps == ["cuda", "fp16"]
    assert reason is None

    detector.set_capability_probe(lambda: (False, [], "custom probe failed"))
    verified2, caps2, reason2 = detector.probe_capabilities(force=True)
    assert verified2 is False
    assert caps2 == []
    assert reason2 == "custom probe failed"


def test_system_manager_custom_domain_workload_registration() -> None:
    SystemManager.reset_instance()
    try:
        sm = SystemManager()
        sm.register_workload(WorkloadProfile(name="transcribe", base_slots=3, max_thread_cap=4))
        assert sm.has_workload_profile("transcribe")
        assert sm.get_workload_profile("transcribe").base_slots == 3
    finally:
        SystemManager.reset_instance()
