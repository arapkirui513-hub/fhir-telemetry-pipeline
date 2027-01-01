"""Runtime ASGI entrypoint wiring FastAPI to PostgreSQL, Redis, and S3-compatible storage.

Supports:
- Full multi-container stack (default in Docker Compose: PostgreSQL + Redis + RustFS/S3 + worker).
- Lightweight standalone single-process synthetic demo mode via DEMO_MODE=true
  (in-memory WORM object store + in-memory Claim-Check broker + SQLite + embedded worker pool).
"""

from __future__ import annotations

import asyncio
import os
import tempfile
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI

from fhir_telemetry.adapters import Boto3AsyncS3Backend, RedisQueueBroker
from fhir_telemetry.api import create_app
from fhir_telemetry.database import DatabaseSessionManager
from fhir_telemetry.mapper import DefaultFhirMapperService
from fhir_telemetry.models import Base
from fhir_telemetry.processor import ClaimCheckProcessor
from fhir_telemetry.queue import (
    InMemoryQueueBroker,
    QueueConsumer,
    QueuePublisher,
)
from fhir_telemetry.resilience import RetryPolicy
from fhir_telemetry.storage import (
    InMemoryObjectStoreClient,
    ObjectStoreClient,
    S3ObjectStoreClient,
)
from fhir_telemetry.worker import TelemetryWorkerPool, WorkerConfig


def _env_flag(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _default_demo_db_url() -> str:
    demo_db = Path(tempfile.gettempdir()) / "fhir_telemetry_demo.db"
    return f"sqlite+aiosqlite:///{demo_db}"


def build_object_store(*, demo_mode: bool = False) -> ObjectStoreClient:
    """Build S3ObjectStoreClient (RustFS/MinIO/AWS) or InMemoryObjectStoreClient from environment."""
    default_backend = "memory" if demo_mode else "s3"
    backend_mode = os.getenv("STORAGE_BACKEND", default_backend).strip().lower()
    bucket = os.getenv("S3_BUCKET", "clinical-telemetry-local")
    kms_key_id = os.getenv("S3_KMS_KEY_ID", "local-dev-kms-key-placeholder")

    if backend_mode == "memory":
        return InMemoryObjectStoreClient(bucket=bucket, kms_key_id=kms_key_id)

    s3_backend = Boto3AsyncS3Backend(
        endpoint_url=os.getenv("S3_ENDPOINT_URL") or None,
        region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID") or None,
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY") or None,
        local_minio_compat=_env_flag("S3_LOCAL_DEV_NO_KMS", default=False),
    )
    return S3ObjectStoreClient(
        bucket=bucket,
        kms_key_id=kms_key_id,
        s3_backend=s3_backend,
    )


def build_queue_publisher(*, demo_mode: bool = False) -> QueuePublisher:
    """Build RedisQueueBroker or InMemoryQueueBroker from environment."""
    default_queue = "memory" if demo_mode else "redis"
    queue_mode = os.getenv("QUEUE_BACKEND", default_queue).strip().lower()
    if queue_mode == "memory":
        return InMemoryQueueBroker()

    redis_url = os.getenv("REDIS_URL", "redis://redis:6379/0")
    queue_name = os.getenv("WORKER_QUEUE_NAME", "fast_ingest")
    return RedisQueueBroker.from_url(redis_url, queue_name=queue_name)


def create_asgi_app() -> FastAPI:
    """Build a configured FastAPI ASGI application for container or standalone demo execution."""
    demo_mode = _env_flag("DEMO_MODE", default=False)
    default_db_url = (
        _default_demo_db_url()
        if demo_mode
        else "postgresql+asyncpg://fhir_local:local_dev_password_change_me@postgres:5432/fhir_telemetry"
    )
    database_url = os.getenv("DATABASE_URL", default_db_url)
    auto_create_tables = _env_flag("AUTO_CREATE_TABLES", default=demo_mode)
    embedded_worker = _env_flag("EMBEDDED_WORKER", default=demo_mode)
    queue_name = os.getenv("WORKER_QUEUE_NAME", "fast_ingest")

    session_manager = DatabaseSessionManager.from_url(database_url)
    object_store = build_object_store(demo_mode=demo_mode)
    queue_publisher = build_queue_publisher(demo_mode=demo_mode)

    app = create_app(
        object_store=object_store,
        queue_publisher=queue_publisher,
        session_manager=session_manager,
    )
    app.state.demo_mode = demo_mode
    app.state.embedded_worker = embedded_worker

    @asynccontextmanager
    async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if auto_create_tables:
            async with session_manager.engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)

        worker_pool: TelemetryWorkerPool | None = None
        worker_task: asyncio.Task[None] | None = None
        if embedded_worker:
            if not isinstance(queue_publisher, QueueConsumer):
                raise RuntimeError(
                    "EMBEDDED_WORKER requires a queue backend implementing QueueConsumer."
                )
            processor = ClaimCheckProcessor(
                object_store=object_store,
                session_manager=session_manager,
                mapper_service=DefaultFhirMapperService(
                    kenya_core=_env_flag("FHIR_KENYA_CORE_MODE", default=False),
                ),
            )
            worker_pool = TelemetryWorkerPool(
                config=WorkerConfig(
                    queue_name=queue_name,
                    concurrency=int(os.getenv("WORKER_CONCURRENCY", "2")),
                    prefetch_limit=int(os.getenv("WORKER_PREFETCH_LIMIT", "2")),
                    job_timeout_seconds=float(os.getenv("WORKER_JOB_TIMEOUT_SECONDS", "25.0")),
                    visibility_timeout_seconds=float(
                        os.getenv("WORKER_VISIBILITY_TIMEOUT_SECONDS", "60.0")
                    ),
                    poll_interval_seconds=0.05,
                ),
                consumer=queue_publisher,
                handler=processor.handle,
                retry_policy=RetryPolicy(),
            )
            worker_task = asyncio.create_task(worker_pool.run())

        try:
            yield
        finally:
            if worker_pool is not None and worker_task is not None:
                await worker_pool.stop()
                await asyncio.wait_for(worker_task, timeout=5.0)
            if isinstance(queue_publisher, RedisQueueBroker):
                await queue_publisher.aclose()
            await session_manager.dispose()

    app.router.lifespan_context = _lifespan
    return app
