from contextlib import asynccontextmanager
import asyncio

import uvicorn
from fastapi import FastAPI
from sqlalchemy.exc import SQLAlchemyError

from src.config import Settings, setup_logger, shutdown_logger, uvicorn_logging
from src.helpers import (
    register_cors,
    register_middleware,
    register_error_handlers,
    retry_async_on_failure,
    kill_pid,
)
from src.apps import (
    DockerManager,
    NginxManager,
    WAFManager,
    get_git_manager,
    get_job_manager,
    get_redis_manager,
    get_sse_manager,
    get_system_manager,
    get_tunnel_manager,
)
from src.db import DatabaseManager
from src.providers import get_proxy_manager
from src.routers import auth_router, domain_routers, jobs_router, sse_router, system_router
from src.services.apps.sse import get_sse_service

logger = setup_logger(boss_name="main.txt")
db_manager = DatabaseManager()
_embedded_worker_stop: asyncio.Event | None = None
_embedded_worker_task: asyncio.Task[None] | None = None


@retry_async_on_failure(
    max_attempts=10,
    initial_wait=0.5,
    max_wait=2.0,
    retryable=(OSError, ConnectionError, TimeoutError, SQLAlchemyError),
)
async def _init_database() -> None:
    await db_manager.create_tables()
    await db_manager.migrate()


async def _startup_apps() -> None:
    try:
        docker_results = await asyncio.to_thread(DockerManager().ensure_all)
        for name, ok in docker_results.items():
            if not ok:
                logger.warning(f"Docker container '{name}' failed to reach active state.")
    except Exception as e:
        logger.error(f"DockerManager execution failed: {e}")

    db_manager.initialize(Settings.DATABASE_URL)
    await _init_database()
    logger.info("Database initialized & schema migrated")

    await get_redis_manager().start()
    logger.info("RedisManager initialized")

    await get_sse_manager().start()
    logger.info("SseManager initialized")

    sys_mgr = get_system_manager()
    await sys_mgr.start_async()

    job_mgr = get_job_manager()
    await job_mgr.start()
    sse_svc = get_sse_service()
    sse_svc.register_jobs_guard(job_mgr)
    sse_svc.bind_system_events(sys_mgr)

    try:
        if NginxManager.setup_and_reload():
            logger.info("Nginx automated setup and reload succeeded.")
        else:
            logger.warning("Nginx automated setup failed.")
    except Exception as e:
        logger.error(f"Failed to run Nginx manager on startup: {e}")

    WAFManager().start_flush_task()

    try:
        git_results = get_git_manager().start_all()
        logger.info(f"GitManager autonomous workers started: {git_results}")
    except Exception as e:
        logger.error(f"Failed to start GitManager on startup: {e}")

    try:
        await get_tunnel_manager().start_async()
    except Exception as e:
        logger.error(f"Failed to start TunnelManager on startup: {e}")

    try:
        await get_proxy_manager().start_async()
    except Exception as e:
        logger.error(f"Failed to start ProxyManager on startup: {e}")


async def _shutdown_apps() -> None:
    try:
        await get_proxy_manager().stop_async()
    except Exception as e:
        logger.error(f"Failed to stop ProxyManager on shutdown: {e}")

    try:
        await get_tunnel_manager().stop_async()
    except Exception as e:
        logger.error(f"Failed to stop TunnelManager on shutdown: {e}")

    try:
        await asyncio.to_thread(get_git_manager().stop_all)
        logger.info("GitManager workers stopped cleanly.")
    except Exception as e:
        logger.error(f"Failed to stop GitManager on shutdown: {e}")

    await WAFManager().shutdown()
    await get_job_manager().shutdown()
    await get_sse_manager().stop()
    await get_system_manager().stop_async()
    await get_redis_manager().stop()
    await db_manager.shutdown()
    if Settings.DOCKER_STOP_ON_SHUTDOWN:
        try:
            await asyncio.to_thread(DockerManager().stop_all)
        except Exception as e:
            logger.error(f"Failed to stop Docker containers on shutdown: {e}")


async def _startup_domain() -> None:
    pass


async def _shutdown_domain() -> None:
    pass


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _embedded_worker_stop, _embedded_worker_task
    uvicorn_logging()
    await _startup_apps()
    await _startup_domain()
    if Settings.JOB_EMBEDDED_WORKER:
        _embedded_worker_stop = asyncio.Event()
        _embedded_worker_task = asyncio.create_task(
            get_job_manager().run_stream_worker(stop_event=_embedded_worker_stop)
        )
        logger.info("Embedded stream worker started inside API process")
    logger.info(f"🚀 {Settings.PROJECT_NAME} v{Settings.VERSION} started in {Settings.ENV} mode")
    yield
    logger.info("Shutting down application...")
    if _embedded_worker_stop is not None and _embedded_worker_task is not None:
        _embedded_worker_stop.set()
        try:
            await _embedded_worker_task
        except asyncio.CancelledError:
            pass
        _embedded_worker_stop = None
        _embedded_worker_task = None
    await _shutdown_domain()
    await _shutdown_apps()
    shutdown_logger()


app = FastAPI(
    title=Settings.PROJECT_NAME,
    version=Settings.VERSION,
    lifespan=lifespan,
    docs_url="/docs" if not Settings.is_production else None,
    redoc_url=None,
)

register_cors(app, Settings)
register_middleware(app, logger, Settings)
register_error_handlers(app, logger)

app.include_router(system_router)
app.include_router(auth_router)
app.include_router(sse_router)
app.include_router(jobs_router)
for _domain_router in domain_routers():
    app.include_router(_domain_router)


if __name__ == "__main__":
    kill_pid(Settings.API_PORT)
    uvicorn.run(
        "main:app",
        host=Settings.API_HOST,
        port=Settings.API_PORT,
        reload=Settings.APP_RELOAD,
        log_config=uvicorn.config.LOGGING_CONFIG,
    )
