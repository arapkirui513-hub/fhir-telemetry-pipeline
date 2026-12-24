"""Lightweight ASGI entrypoint for running the FastAPI app under Uvicorn.

Wires fhir_telemetry.api.create_app(...) from environment variables without modifying
core package modules under src/fhir_telemetry/.
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from fhir_telemetry.api import create_app
from fhir_telemetry.database import DatabaseSessionManager
from fhir_telemetry.models import Base
from fhir_telemetry.queue import InMemoryQueuePublisher
from fhir_telemetry.storage import InMemoryObjectStoreClient


def create_asgi_app() -> FastAPI:
    """Build a configured FastAPI ASGI application for container / local execution."""
    database_url = os.getenv(
        "DATABASE_URL",
        "postgresql+asyncpg://fhir_local:local_dev_password_change_me@postgres:5432/fhir_telemetry",
    )
    s3_bucket = os.getenv("S3_BUCKET", "clinical-telemetry-local")
    s3_kms_key_id = os.getenv("S3_KMS_KEY_ID", "local-dev-kms-key-placeholder")

    session_manager = DatabaseSessionManager.from_url(database_url)
    object_store = InMemoryObjectStoreClient(
        bucket=s3_bucket,
        kms_key_id=s3_kms_key_id,
    )
    queue_publisher = InMemoryQueuePublisher()

    app = create_app(
        object_store=object_store,
        queue_publisher=queue_publisher,
        session_manager=session_manager,
    )

    @asynccontextmanager
    async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
        async with session_manager.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        try:
            yield
        finally:
            await session_manager.dispose()

    app.router.lifespan_context = _lifespan
    return app
