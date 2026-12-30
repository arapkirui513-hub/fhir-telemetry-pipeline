"""Async Claim-Check worker entrypoint consuming from Redis, verifying MinIO/S3, and persisting FHIR R4."""

from __future__ import annotations

import asyncio
import logging
import os
import signal

from asgi import _env_flag, build_object_store
from fhir_telemetry.adapters import RedisQueueBroker
from fhir_telemetry.database import DatabaseSessionManager
from fhir_telemetry.mapper import DefaultFhirMapperService
from fhir_telemetry.processor import ClaimCheckProcessor
from fhir_telemetry.resilience import RetryPolicy
from fhir_telemetry.worker import TelemetryWorkerPool, WorkerConfig

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("fhir_telemetry.worker_main")


async def run_worker() -> None:
    """Start the bounded TelemetryWorkerPool and drain in-flight jobs on SIGINT/SIGTERM."""
    database_url = os.getenv(
        "DATABASE_URL",
        "postgresql+asyncpg://fhir_local:local_dev_password_change_me@postgres:5432/fhir_telemetry",
    )
    redis_url = os.getenv("REDIS_URL", "redis://redis:6379/0")
    queue_name = os.getenv("WORKER_QUEUE_NAME", "fast_ingest")
    concurrency = int(os.getenv("WORKER_CONCURRENCY", "4"))
    prefetch_limit = int(os.getenv("WORKER_PREFETCH_LIMIT", "4"))
    job_timeout = float(os.getenv("WORKER_JOB_TIMEOUT_SECONDS", "25.0"))
    visibility_timeout = float(os.getenv("WORKER_VISIBILITY_TIMEOUT_SECONDS", "60.0"))
    kenya_core_mode = _env_flag("FHIR_KENYA_CORE_MODE", default=False)

    session_manager = DatabaseSessionManager.from_url(database_url)
    object_store = build_object_store()
    broker = RedisQueueBroker.from_url(redis_url, queue_name=queue_name)

    processor = ClaimCheckProcessor(
        object_store=object_store,
        session_manager=session_manager,
        mapper_service=DefaultFhirMapperService(kenya_core=kenya_core_mode),
    )
    pool = TelemetryWorkerPool(
        config=WorkerConfig(
            queue_name=queue_name,
            concurrency=concurrency,
            prefetch_limit=prefetch_limit,
            job_timeout_seconds=job_timeout,
            visibility_timeout_seconds=visibility_timeout,
        ),
        consumer=broker,
        handler=processor.handle,
        retry_policy=RetryPolicy(),
    )

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, pool.request_stop)
        except NotImplementedError:
            pass

    logger.info("worker_pool_starting", extra={"queue_name": queue_name, "concurrency": concurrency})
    try:
        await pool.run()
    finally:
        await pool.stop()
        await broker.aclose()
        await session_manager.dispose()
        logger.info(
            "worker_pool_stopped",
            extra={
                "queue_name": queue_name,
                "acked": pool.acked_count,
                "nacked": pool.nacked_count,
                "dlq": pool.dlq_count,
            },
        )


if __name__ == "__main__":
    asyncio.run(run_worker())
