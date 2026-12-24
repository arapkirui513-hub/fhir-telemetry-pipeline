"""Runtime ASGI entrypoint wiring FastAPI to PostgreSQL, Redis, and S3/MinIO.

Supports switching between live backends (default in Docker Compose) and in-memory
backends for lightweight standalone verification via STORAGE_BACKEND / QUEUE_BACKEND.
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from fhir_telemetry.adapters import Boto3AsyncS3Backend, RedisQueueBroker
from fhir_telemetry.api import create_app
from fhir_telemetry.database import DatabaseSessionManager
from fhir_telemetry.models import Base
from fhir_telemetry.queue import InMemoryQueuePublisher, QueuePublisher
from fhir_telemetry.storage import (
    InMemoryObjectStoreClient,
    ObjectStoreClient,
    S3ObjectStoreClient,
)


def _env_flag(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def build_object_store() -> ObjectStoreClient:
    """Build S3ObjectStoreClient (MinIO/AWS) or InMemoryObjectStoreClient from environment."""
    backend_mode = os.getenv("STORAGE_BACKEND", "s3").strip().lower()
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


def build_queue_publisher() -> QueuePublisher:
    """Build RedisQueueBroker or InMemoryQueuePublisher from environment."""
    queue_mode = os.getenv("QUEUE_BACKEND", "redis").strip().lower()
    if queue_mode == "memory":
        return InMemoryQueuePublisher()

    redis_url = os.getenv("REDIS_URL", "redis://redis:6379/0")
    queue_name = os.getenv("WORKER_QUEUE_NAME", "fast_ingest")
    return RedisQueueBroker.from_url(redis_url, queue_name=queue_name)


def create_asgi_app() -> FastAPI:
    """Build a configured FastAPI ASGI application for container / local execution."""
    database_url = os.getenv(
        "DATABASE_URL",
        "postgresql+asyncpg://fhir_local:local_dev_password_change_me@postgres:5432/fhir_telemetry",
    )
    auto_create_tables = _env_flag("AUTO_CREATE_TABLES", default=False)

    session_manager = DatabaseSessionManager.from_url(database_url)
    object_store = build_object_store()
    queue_publisher = build_queue_publisher()

    app = create_app(
        object_store=object_store,
        queue_publisher=queue_publisher,
        session_manager=session_manager,
    )

    @asynccontextmanager
    async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if auto_create_tables:
            async with session_manager.engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
        try:
            yield
        finally:
            if isinstance(queue_publisher, RedisQueueBroker):
                await queue_publisher.aclose()
            await session_manager.dispose()

    app.router.lifespan_context = _lifespan
    return app
