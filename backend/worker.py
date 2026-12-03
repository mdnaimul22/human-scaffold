from __future__ import annotations
import asyncio
import signal

from src.apps import (
    get_job_manager,
    get_redis_manager,
    get_sse_manager,
    get_system_manager,
)
from src.config import Settings, setup_logger, shutdown_logger
from src.db import DatabaseManager

logger = setup_logger(boss_name="worker.txt")
db_manager = DatabaseManager()


async def _startup_domain_worker() -> None:
    """Domain projects register JobManager handlers here via register_handler()."""
    pass


async def _shutdown_domain_worker() -> None:
    pass


async def run_worker() -> None:
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    db_manager.initialize(Settings.DATABASE_URL)
    await db_manager.create_tables()
    await get_redis_manager().start()
    await get_sse_manager().start()

    sys_mgr = get_system_manager()
    await sys_mgr.start_async()

    job_mgr = get_job_manager()
    await job_mgr.start()
    await _startup_domain_worker()

    logger.info(
        f"Worker process started (pools={Settings.JOB_WORKER_POOLS}, "
        f"group={Settings.JOB_STREAM_GROUP})"
    )
    try:
        await job_mgr.run_stream_worker(stop_event=stop_event)
    finally:
        logger.info("Worker process shutting down...")
        await _shutdown_domain_worker()
        await job_mgr.shutdown()
        await get_sse_manager().stop()
        await sys_mgr.stop_async()
        await get_redis_manager().stop()
        await db_manager.shutdown()
        shutdown_logger()


if __name__ == "__main__":
    asyncio.run(run_worker())
