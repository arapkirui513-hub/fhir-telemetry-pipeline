"""Unit and integration tests for RedisQueueBroker, Boto3AsyncS3Backend, and demo_ingest.py."""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import sys
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest

from fhir_telemetry.adapters import AsyncRedisLike, Boto3AsyncS3Backend, RedisQueueBroker
from fhir_telemetry.api import create_app
from fhir_telemetry.contracts import ClaimCheckEnvelope, ClaimStatus, build_idempotency_key
from fhir_telemetry.database import DatabaseSessionManager
from fhir_telemetry.mapper import DefaultFhirMapperService
from fhir_telemetry.models import Base
from fhir_telemetry.processor import ClaimCheckProcessor
from fhir_telemetry.queue import (
    InMemoryQueueBroker,
    QueueConsumer,
    QueuePublisher,
    ReceiptHandleNotFoundError,
)
from fhir_telemetry.storage import (
    AsyncS3Backend,
    InMemoryObjectStoreClient,
    S3ObjectStoreClient,
    build_object_key,
)
from fhir_telemetry.worker import TelemetryWorkerPool, WorkerConfig

# Allow importing scripts/demo_ingest.py directly in tests
SCRIPTS_DIR = Path(__file__).resolve().parent.parent / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import demo_ingest  # noqa: E402

UTC = timezone.utc


class _FakeClock:
    def __init__(self, start: float = 1_700_000_000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class _FakeAsyncRedis:
    """In-memory implementation of AsyncRedisLike for hermetic RedisQueueBroker tests."""

    def __init__(self, *, healthy: bool = True) -> None:
        self.healthy = healthy
        self.lists: dict[str, deque[str]] = {}
        self.zsets: dict[str, dict[str, float]] = {}
        self.hashes: dict[str, dict[str, str]] = {}
        self.closed = False

    async def ping(self) -> bool:
        if not self.healthy:
            raise ConnectionError("redis unreachable")
        return True

    async def rpush(self, name: str, *values: str) -> int:
        lst = self.lists.setdefault(name, deque())
        lst.extend(values)
        return len(lst)

    async def lpop(self, name: str) -> str | None:
        lst = self.lists.get(name)
        if not lst:
            return None
        return lst.popleft()

    async def zadd(self, name: str, mapping: dict[str, float]) -> int:
        zset = self.zsets.setdefault(name, {})
        added = 0
        for member, score in mapping.items():
            if member not in zset:
                added += 1
            zset[member] = float(score)
        return added

    async def zrangebyscore(
        self,
        name: str,
        min: float | str,
        max: float | str,
    ) -> list[str]:
        zset = self.zsets.get(name, {})
        lo = float("-inf") if min == "-inf" else float(min)
        hi = float("inf") if max == "+inf" else float(max)
        matches = [(score, member) for member, score in zset.items() if lo <= score <= hi]
        matches.sort(key=lambda item: item[0])
        return [member for _score, member in matches]

    async def zrem(self, name: str, *values: str) -> int:
        zset = self.zsets.get(name, {})
        removed = 0
        for v in values:
            if v in zset:
                del zset[v]
                removed += 1
        return removed

    async def hset(self, name: str, key: str, value: str) -> int:
        h = self.hashes.setdefault(name, {})
        is_new = 1 if key not in h else 0
        h[key] = value
        return is_new

    async def hget(self, name: str, key: str) -> str | None:
        return self.hashes.get(name, {}).get(key)

    async def hdel(self, name: str, *keys: str) -> int:
        h = self.hashes.get(name, {})
        removed = 0
        for k in keys:
            if k in h:
                del h[k]
                removed += 1
        return removed

    async def aclose(self) -> None:
        self.closed = True


def _make_envelope(resource_id: str = "redis-obs-1") -> ClaimCheckEnvelope:
    now = datetime.now(UTC)
    idem = build_idempotency_key("hosp-alpha", "Observation", resource_id, "1")
    return ClaimCheckEnvelope(
        claim_id=uuid4(),
        tenant_id="hosp-alpha",
        idempotency_key=idem,
        object_uri=f"s3://clinical-telemetry/tenants/hosp-alpha/raw/2026/12/24/{idem}.json",
        sha256_checksum=hashlib.sha256(idem.encode("utf-8")).hexdigest(),
        resource_type="Observation",
        schema_version="1.0.0",
        correlation_id=str(uuid4()),
        attempt_count=0,
        status=ClaimStatus.PENDING,
        created_at=now,
        updated_at=now,
    )


class TestRedisQueueBroker:
    async def test_publish_receive_delayed_nack_visibility_ack_and_dlq(self) -> None:
        fake_redis = _FakeAsyncRedis()
        clock = _FakeClock()
        broker = RedisQueueBroker(fake_redis, queue_name="fast_ingest", clock=clock)
        assert isinstance(fake_redis, AsyncRedisLike)
        assert isinstance(broker, QueuePublisher)
        assert isinstance(broker, QueueConsumer)
        assert await broker.ping() is True

        # Rejects raw PHI dicts
        with pytest.raises(TypeError):
            await broker.publish({"patient": "Jane Confidential Doe"})  # type: ignore[arg-type]

        env = _make_envelope("redis-flow-1")
        await broker.publish(env)

        # Receive -> delivery_attempt == 1, invisible while in-flight
        [msg1] = await broker.receive(max_messages=5, visibility_timeout_seconds=30)
        assert msg1.envelope == env
        assert msg1.delivery_attempt == 1
        assert await broker.receive(max_messages=5, visibility_timeout_seconds=30) == []

        # Delayed nack -> hidden for 10s, then redelivered as attempt 2
        await broker.nack(msg1.receipt_handle, delay_seconds=10)
        clock.advance(9.0)
        assert await broker.receive(max_messages=5, visibility_timeout_seconds=30) == []
        clock.advance(1.5)
        [msg2] = await broker.receive(max_messages=5, visibility_timeout_seconds=20)
        assert msg2.delivery_attempt == 2

        # Visibility timeout expiry -> reclaimed as attempt 3
        clock.advance(25.0)
        [msg3] = await broker.receive(max_messages=5, visibility_timeout_seconds=20)
        assert msg3.delivery_attempt == 3

        # Ack removes in-flight handle permanently
        await broker.ack(msg3.receipt_handle)
        with pytest.raises(ReceiptHandleNotFoundError):
            await broker.ack(msg3.receipt_handle)

        # DLQ rejects raw PHI error_code and stores sanitized entry
        env_dlq = _make_envelope("redis-dlq-1")
        await broker.publish(env_dlq)
        [msg_dlq] = await broker.receive(max_messages=1, visibility_timeout_seconds=30)
        with pytest.raises(ValueError):
            await broker.send_to_dlq(msg_dlq, '{"patient":"Jane Confidential Doe"}')
        await broker.send_to_dlq(msg_dlq, "SHA256_INTEGRITY_MISMATCH")

        dlq_items = list(fake_redis.lists[broker.dlq_key])
        assert len(dlq_items) == 1
        assert "SHA256_INTEGRITY_MISMATCH" in dlq_items[0]
        assert "Jane Confidential Doe" not in dlq_items[0]

        # Ping returns False when Redis is unreachable
        fake_redis.healthy = False
        assert await broker.ping() is False
        await broker.aclose()
        assert fake_redis.closed is True


class _FakeSyncBotoS3Client:
    """Mimics synchronous boto3 S3 client with BytesIO StreamingBody."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.objects: dict[tuple[str, str], dict[str, Any]] = {}

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(kwargs)
        key = (kwargs["Bucket"], kwargs["Key"])
        body = bytes(kwargs["Body"])
        self.objects[key] = {
            "Body": body,
            "ContentType": kwargs["ContentType"],
            "ContentLength": len(body),
            "ETag": f'"{hashlib.sha256(body).hexdigest()[:32]}"',
            "ServerSideEncryption": kwargs.get("ServerSideEncryption"),
            "ChecksumSHA256": kwargs.get("ChecksumSHA256"),
            "Metadata": dict(kwargs.get("Metadata") or {}),
        }
        return {
            "ETag": self.objects[key]["ETag"],
            "ServerSideEncryption": self.objects[key]["ServerSideEncryption"],
            "ChecksumSHA256": self.objects[key]["ChecksumSHA256"],
        }

    def get_object(self, **kwargs: Any) -> dict[str, Any]:
        entry = self.objects[(kwargs["Bucket"], kwargs["Key"])]
        return {
            "Body": io.BytesIO(entry["Body"]),
            "ContentType": entry["ContentType"],
            "ContentLength": entry["ContentLength"],
            "ETag": entry["ETag"],
            "ServerSideEncryption": entry["ServerSideEncryption"],
            "ChecksumSHA256": entry["ChecksumSHA256"],
            "Metadata": dict(entry["Metadata"]),
        }

    def head_object(self, **kwargs: Any) -> dict[str, Any]:
        entry = self.objects[(kwargs["Bucket"], kwargs["Key"])]
        return {
            "ContentType": entry["ContentType"],
            "ContentLength": entry["ContentLength"],
            "ETag": entry["ETag"],
            "ServerSideEncryption": entry["ServerSideEncryption"],
            "ChecksumSHA256": entry["ChecksumSHA256"],
            "Metadata": dict(entry["Metadata"]),
        }


class TestBoto3AsyncS3Backend:
    async def test_production_kms_mode_and_local_minio_compat_mode(self) -> None:
        payload = json.dumps({"resourceType": "Observation", "value": 72.0}).encode("utf-8")
        idem = build_idempotency_key("hosp-alpha", "Observation", "boto-1", "1")
        key = build_object_key("hosp-alpha", idem, datetime.now(UTC))

        # 1. Production mode forwards aws:kms + SSEKMSKeyId + IfNoneMatch="*" + ChecksumSHA256
        prod_boto = _FakeSyncBotoS3Client()
        prod_backend = Boto3AsyncS3Backend(s3_client=prod_boto, local_minio_compat=False)
        assert isinstance(prod_backend, AsyncS3Backend)
        prod_store = S3ObjectStoreClient(
            bucket="prod-telemetry",
            kms_key_id="arn:aws:kms:us-east-1:123456789012:key/prod",
            s3_backend=prod_backend,
            chunk_size=16,
        )
        receipt = await prod_store.put_object(key, payload)
        assert prod_boto.calls[0]["ServerSideEncryption"] == "aws:kms"
        assert prod_boto.calls[0]["IfNoneMatch"] == "*"
        assert await prod_store.get_object(receipt.object_uri, expected_sha256=receipt.sha256_checksum) == payload

        # 2. Local MinIO dev compat mode strips KMS headers on wire while keeping WORM + SHA-256
        minio_boto = _FakeSyncBotoS3Client()
        minio_backend = Boto3AsyncS3Backend(s3_client=minio_boto, local_minio_compat=True)
        minio_store = S3ObjectStoreClient(
            bucket="local-telemetry",
            kms_key_id="local-dev-kms-placeholder",
            s3_backend=minio_backend,
            chunk_size=16,
        )
        minio_receipt = await minio_store.put_object(key, payload)
        assert "ServerSideEncryption" not in minio_boto.calls[0]
        assert minio_boto.calls[0]["IfNoneMatch"] == "*"
        assert minio_boto.calls[0]["ChecksumAlgorithm"] == "SHA256"
        assert (
            await minio_store.get_object(
                minio_receipt.object_uri,
                expected_sha256=minio_receipt.sha256_checksum,
            )
            == payload
        )


class TestDemoIngestScript:
    async def test_demo_script_end_to_end_with_background_worker(self, tmp_path: Path) -> None:
        db_url = f"sqlite+aiosqlite:///{tmp_path / 'demo_e2e.db'}"
        db_manager = DatabaseSessionManager.from_url(db_url)
        async with db_manager.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

        store = InMemoryObjectStoreClient(bucket="clinical-telemetry")
        broker = InMemoryQueueBroker()
        app = create_app(
            object_store=store,
            queue_publisher=broker,
            session_manager=db_manager,
        )
        processor = ClaimCheckProcessor(
            object_store=store,
            session_manager=db_manager,
            mapper_service=DefaultFhirMapperService(),
        )
        pool = TelemetryWorkerPool(
            config=WorkerConfig(
                queue_name="fast_ingest",
                concurrency=2,
                prefetch_limit=2,
                job_timeout_seconds=5.0,
                visibility_timeout_seconds=30.0,
                poll_interval_seconds=0.02,
            ),
            consumer=broker,
            handler=processor.handle,
        )

        worker_task = asyncio.create_task(pool.run())
        try:
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                summary = await demo_ingest.run_demo(
                    base_url="http://testserver",
                    tenant_id="hosp-demo",
                    poll_timeout_seconds=5.0,
                    poll_interval_seconds=0.02,
                    client=client,
                    quiet=True,
                )

            assert summary.duplicate_matched is True
            assert summary.cross_tenant_blocked is True
            assert summary.final_status == ClaimStatus.COMPLETED.value
            assert summary.attempt_count == 1
            assert summary.observation_count == 2
            assert summary.phi_redaction_verified is True
        finally:
            await pool.stop()
            await asyncio.wait_for(worker_task, timeout=2.0)
            await db_manager.dispose()

    async def test_demo_mode_asgi_app_runs_embedded_worker_end_to_end(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        repo_root = Path(__file__).resolve().parent.parent
        if str(repo_root) not in sys.path:
            sys.path.insert(0, str(repo_root))
        import asgi

        monkeypatch.setenv("DEMO_MODE", "true")
        monkeypatch.setenv("DATABASE_URL", f"sqlite+aiosqlite:///{tmp_path / 'standalone_demo.db'}")
        monkeypatch.delenv("STORAGE_BACKEND", raising=False)
        monkeypatch.delenv("QUEUE_BACKEND", raising=False)
        monkeypatch.delenv("EMBEDDED_WORKER", raising=False)
        monkeypatch.delenv("AUTO_CREATE_TABLES", raising=False)

        app = asgi.create_asgi_app()
        assert app.state.demo_mode is True
        assert app.state.embedded_worker is True

        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                demo_page = await client.get("/demo")
                assert demo_page.status_code == 200
                assert "Synthetic Data Only" in demo_page.text

                summary = await demo_ingest.run_demo(
                    base_url="http://testserver",
                    tenant_id="hosp-demo-standalone",
                    poll_timeout_seconds=5.0,
                    poll_interval_seconds=0.05,
                    client=client,
                    quiet=True,
                )

        assert summary.duplicate_matched is True
        assert summary.cross_tenant_blocked is True
        assert summary.final_status == ClaimStatus.COMPLETED.value
        assert summary.attempt_count == 1
        assert summary.observation_count == 2
        assert summary.phi_redaction_verified is True
