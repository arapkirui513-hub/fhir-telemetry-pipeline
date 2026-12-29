"""Async integration and PHI-safety tests for FastAPI ingest, job status, and health endpoints."""

from __future__ import annotations

import hashlib
import json
from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from fhir_telemetry.api import create_app
from fhir_telemetry.contracts import (
    MAX_TELEMETRY_PAYLOAD_BYTES,
    ClaimCheckEnvelope,
    ClaimStatus,
)
from fhir_telemetry.database import DatabaseSessionManager
from fhir_telemetry.models import Base, TelemetryClaim
from fhir_telemetry.queue import InMemoryQueuePublisher, QueuePublisher
from fhir_telemetry.repositories import (
    SQLAlchemyClaimRepository,
    SQLAlchemyDlqAuditRepository,
)
from fhir_telemetry.storage import InMemoryObjectStoreClient, ObjectReceipt


def _sample_ingest_payload(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "tenant_id": "hosp-alpha",
        "device_id": "dev-icu-monitor-09",
        "patient_id": "pat-secret-ssn-999",
        "resource_type": "Observation",
        "resource_id": "reading-001",
        "version_id": "1",
        "schema_version": "1.0.0",
        "recorded_at": "2026-12-24T07:15:00Z",
        "correlation_id": "corr-abc-123",
        "measurements": [
            {
                "code": "8867-4",
                "code_system": "http://loinc.org",
                "display": "Heart rate",
                "value": 76.0,
                "unit": "/min",
                "effective_at": "2026-12-24T07:15:00Z",
                "status": "final",
            }
        ],
    }
    payload.update(overrides)
    return payload


@pytest.fixture
async def db_manager() -> AsyncIterator[DatabaseSessionManager]:
    manager = DatabaseSessionManager.from_url("sqlite+aiosqlite:///:memory:")
    async with manager.engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    try:
        yield manager
    finally:
        await manager.dispose()


class TestTelemetryIngestEndpoint:
    async def test_happy_path_uploads_before_db_insert_and_publishes_lightweight_envelope(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        call_order: list[str] = []

        class _SpyObjectStore(InMemoryObjectStoreClient):
            async def put_object(self, key: str, payload: Any, *, content_type: str = "application/json") -> ObjectReceipt:
                call_order.append("put_object")
                return await super().put_object(key, payload, content_type=content_type)

        class _SpyClaimRepo(SQLAlchemyClaimRepository):
            async def create_claim(self, envelope: ClaimCheckEnvelope | None = None, **kwargs: Any) -> tuple[TelemetryClaim, bool]:
                call_order.append("create_claim")
                return await super().create_claim(envelope, **kwargs)

        class _SpyQueuePublisher(InMemoryQueuePublisher):
            async def publish(self, envelope: ClaimCheckEnvelope) -> None:
                call_order.append("publish")
                await super().publish(envelope)

        store = _SpyObjectStore(bucket="clinical-telemetry")
        publisher = _SpyQueuePublisher()
        assert isinstance(publisher, QueuePublisher)

        app = create_app(
            object_store=store,
            queue_publisher=publisher,
            session_manager=db_manager,
            claim_repo_factory=lambda session: _SpyClaimRepo(session),
        )

        payload = _sample_ingest_payload()
        raw_bytes = json.dumps(payload).encode("utf-8")
        expected_sha = hashlib.sha256(raw_bytes).hexdigest()

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            resp = await client.post(
                "/v1/telemetry/ingest",
                content=raw_bytes,
                headers={"Content-Type": "application/json"},
            )

        assert resp.status_code == 202
        body = resp.json()
        claim_id = UUID(body["claim_id"])
        assert body["correlation_id"] == "corr-abc-123"
        assert body["status"] == ClaimStatus.PENDING.value
        assert body["idempotency_key"] == "hosp-alpha:Observation:reading-001:1"
        assert body["status_url"] == f"/v1/telemetry/jobs/{claim_id}"

        # Strict Claim-Check execution order: Object Store -> DB -> Queue
        assert call_order == ["put_object", "create_claim", "publish"]

        # Queue received ONLY a lightweight ClaimCheckEnvelope with zero PHI
        assert len(publisher.published) == 1
        envelope = publisher.published[0]
        assert isinstance(envelope, ClaimCheckEnvelope)
        assert envelope.claim_id == claim_id
        assert envelope.sha256_checksum == expected_sha
        envelope_json = envelope.model_dump_json()
        assert "pat-secret-ssn-999" not in envelope_json
        assert "dev-icu-monitor-09" not in envelope_json
        assert "Heart rate" not in envelope_json

        # Raw payload is retrievable and SHA-256 verified from ObjectStoreClient
        stored_bytes = await store.get_object(envelope.object_uri, expected_sha256=expected_sha)
        assert stored_bytes == raw_bytes

    async def test_idempotent_duplicate_returns_202_with_existing_claim_without_overwriting_worm(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        store = InMemoryObjectStoreClient(bucket="clinical-telemetry")
        publisher = InMemoryQueuePublisher()
        app = create_app(
            object_store=store,
            queue_publisher=publisher,
            session_manager=db_manager,
        )

        first_payload = _sample_ingest_payload(resource_id="reading-dup-1")
        # Second request has same idempotency key + recorded_at, attempting different measurement value
        duplicate_payload = _sample_ingest_payload(
            resource_id="reading-dup-1",
            measurements=[
                {
                    "code": "8867-4",
                    "code_system": "http://loinc.org",
                    "display": "Heart rate",
                    "value": 999.0,
                    "unit": "/min",
                    "effective_at": "2026-12-24T07:15:00Z",
                    "status": "final",
                }
            ],
        )

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            resp1 = await client.post("/v1/telemetry/ingest", json=first_payload)
            resp2 = await client.post("/v1/telemetry/ingest", json=duplicate_payload)

        assert resp1.status_code == 202
        assert resp2.status_code == 202
        assert resp2.json()["claim_id"] == resp1.json()["claim_id"]
        assert resp2.json()["idempotency_key"] == resp1.json()["idempotency_key"]

        # WORM object retains original measurement value (76.0), not overwritten (999.0)
        envelope = publisher.published[0]
        stored = json.loads((await store.get_object(envelope.object_uri)).decode("utf-8"))
        assert stored["measurements"][0]["value"] == 76.0

        # Transition claim to COMPLETED; subsequent duplicate ingest must NOT re-publish to queue
        claim_id = UUID(resp1.json()["claim_id"])
        async with db_manager.transaction() as session:
            repo = SQLAlchemyClaimRepository(session)
            await repo.transition_status(
                claim_id,
                "hosp-alpha",
                expected_statuses=(ClaimStatus.PENDING,),
                target_status=ClaimStatus.PROCESSING,
                increment_attempt=True,
            )
            await repo.transition_status(
                claim_id,
                "hosp-alpha",
                expected_statuses=(ClaimStatus.PROCESSING,),
                target_status=ClaimStatus.COMPLETED,
            )

        published_before = len(publisher.published)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            resp3 = await client.post("/v1/telemetry/ingest", json=first_payload)

        assert resp3.status_code == 202
        assert resp3.json()["claim_id"] == str(claim_id)
        assert resp3.json()["status"] == ClaimStatus.COMPLETED.value
        assert len(publisher.published) == published_before

    async def test_validation_and_malformed_payload_errors_leak_zero_phi(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        store = InMemoryObjectStoreClient(bucket="clinical-telemetry")
        publisher = InMemoryQueuePublisher()
        app = create_app(
            object_store=store,
            queue_publisher=publisher,
            session_manager=db_manager,
        )

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            # 1. Schema validation failure (extra forbidden field + blank device_id) -> HTTP 422
            bad_schema = _sample_ingest_payload(
                device_id="",
                patient_id="pat-phi-secret-007",
                untrusted_phi="Jane Confidential Doe",
            )
            resp_422 = await client.post("/v1/telemetry/ingest", json=bad_schema)
            assert resp_422.status_code == 422
            assert resp_422.json()["error_code"] == "VALIDATION_ERROR"
            assert "pat-phi-secret-007" not in resp_422.text
            assert "Jane Confidential Doe" not in resp_422.text
            assert '"input"' not in resp_422.text

            # 2. Malformed JSON -> HTTP 400
            malformed = b'{"patient_id":"pat-phi-secret-007", broken'
            resp_400_json = await client.post(
                "/v1/telemetry/ingest",
                content=malformed,
                headers={"Content-Type": "application/json"},
            )
            assert resp_400_json.status_code == 400
            assert resp_400_json.json()["error_code"] == "MALFORMED_JSON"
            assert "pat-phi-secret-007" not in resp_400_json.text

            # 3. Payload size bound exceeded -> HTTP 400
            oversized = b'{"patient_id":"pat-phi-secret-007","pad":"' + (b"x" * MAX_TELEMETRY_PAYLOAD_BYTES) + b'"}'
            resp_400_size = await client.post(
                "/v1/telemetry/ingest",
                content=oversized,
                headers={"Content-Type": "application/json"},
            )
            assert resp_400_size.status_code == 400
            assert resp_400_size.json()["error_code"] == "PAYLOAD_TOO_LARGE"
            assert "pat-phi-secret-007" not in resp_400_size.text

        # Nothing written to queue on invalid requests
        assert len(publisher.published) == 0


class TestJobStatusAndHealthEndpoints:
    async def test_job_status_tenant_isolation_and_dlq_error_code(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        store = InMemoryObjectStoreClient(bucket="clinical-telemetry")
        publisher = InMemoryQueuePublisher()
        app = create_app(
            object_store=store,
            queue_publisher=publisher,
            session_manager=db_manager,
        )

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            ingest_resp = await client.post("/v1/telemetry/ingest", json=_sample_ingest_payload())
            assert ingest_resp.status_code == 202
            claim_id = ingest_resp.json()["claim_id"]

            # Missing X-Tenant-ID header -> HTTP 400
            no_header_resp = await client.get(f"/v1/telemetry/jobs/{claim_id}")
            assert no_header_resp.status_code == 400

            # Owning tenant sees PENDING status with no PHI
            ok_resp = await client.get(
                f"/v1/telemetry/jobs/{claim_id}",
                headers={"X-Tenant-ID": "hosp-alpha"},
            )
            assert ok_resp.status_code == 200
            job_body = ok_resp.json()
            assert job_body["claim_id"] == claim_id
            assert job_body["status"] == ClaimStatus.PENDING.value
            assert job_body["attempt_count"] == 0
            assert job_body["resource_type"] == "Observation"
            assert job_body["error_code"] is None
            assert "pat-secret-ssn-999" not in ok_resp.text

            # Different tenant receives HTTP 404
            other_tenant_resp = await client.get(
                f"/v1/telemetry/jobs/{claim_id}",
                headers={"X-Tenant-ID": "hosp-beta"},
            )
            assert other_tenant_resp.status_code == 404

            # Unknown claim_id receives HTTP 404
            unknown_resp = await client.get(
                f"/v1/telemetry/jobs/{uuid4()}",
                headers={"X-Tenant-ID": "hosp-alpha"},
            )
            assert unknown_resp.status_code == 404

        # Transition claim to DLQ_FAILED and record sanitized audit error_code
        async with db_manager.transaction() as session:
            c_repo = SQLAlchemyClaimRepository(session)
            d_repo = SQLAlchemyDlqAuditRepository(session)
            uid = UUID(claim_id)
            await c_repo.transition_status(
                uid,
                "hosp-alpha",
                expected_statuses=(ClaimStatus.PENDING,),
                target_status=ClaimStatus.PROCESSING,
                increment_attempt=True,
            )
            await c_repo.transition_status(
                uid,
                "hosp-alpha",
                expected_statuses=(ClaimStatus.PROCESSING,),
                target_status=ClaimStatus.DLQ_FAILED,
                error_code="SHA256_INTEGRITY_MISMATCH",
            )
            await d_repo.record_failure(
                uid,
                "hosp-alpha",
                error_code="SHA256_INTEGRITY_MISMATCH",
                attempt_count=1,
                failure_stage="CHECKSUM_VERIFICATION",
            )

        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            failed_resp = await client.get(
                f"/v1/telemetry/jobs/{claim_id}",
                headers={"X-Tenant-ID": "hosp-alpha"},
            )
            assert failed_resp.status_code == 200
            failed_body = failed_resp.json()
            assert failed_body["status"] == ClaimStatus.DLQ_FAILED.value
            assert failed_body["attempt_count"] == 1
            assert failed_body["error_code"] == "SHA256_INTEGRITY_MISMATCH"
            assert "pat-secret-ssn-999" not in failed_resp.text

    async def test_health_live_and_ready_probes(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        store = InMemoryObjectStoreClient(bucket="clinical-telemetry")
        publisher = InMemoryQueuePublisher(healthy=True)
        app = create_app(
            object_store=store,
            queue_publisher=publisher,
            session_manager=db_manager,
        )

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            live_resp = await client.get("/health/live")
            assert live_resp.status_code == 200
            assert live_resp.json() == {"status": "ok"}

            ready_ok = await client.get("/health/ready")
            assert ready_ok.status_code == 200
            assert ready_ok.json() == {"status": "ok", "queue": "ok"}

            # Simulate broker outage
            publisher.healthy = False
            ready_fail = await client.get("/health/ready")
            assert ready_fail.status_code == 503
            assert ready_fail.json() == {"status": "unavailable", "queue": "unavailable"}

    async def test_job_observations_endpoint_returns_fhir_payloads_and_enforces_tenant_isolation(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        from fhir_telemetry.mapper import DefaultFhirMapperService
        from fhir_telemetry.processor import ClaimCheckProcessor

        store = InMemoryObjectStoreClient(bucket="clinical-telemetry")
        publisher = InMemoryQueuePublisher()
        app = create_app(
            object_store=store,
            queue_publisher=publisher,
            session_manager=db_manager,
        )
        processor = ClaimCheckProcessor(
            object_store=store,
            session_manager=db_manager,
            mapper_service=DefaultFhirMapperService(),
        )

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            ingest_resp = await client.post("/v1/telemetry/ingest", json=_sample_ingest_payload())
            assert ingest_resp.status_code == 202
            claim_id = ingest_resp.json()["claim_id"]

            # Missing header -> 400
            no_hdr = await client.get(f"/v1/telemetry/jobs/{claim_id}/observations")
            assert no_hdr.status_code == 400

            # Other tenant -> 404
            wrong_tenant = await client.get(
                f"/v1/telemetry/jobs/{claim_id}/observations",
                headers={"X-Tenant-ID": "hosp-beta"},
            )
            assert wrong_tenant.status_code == 404

            # Before worker completes -> 200 with 0 observations
            pending_obs = await client.get(
                f"/v1/telemetry/jobs/{claim_id}/observations",
                headers={"X-Tenant-ID": "hosp-alpha"},
            )
            assert pending_obs.status_code == 200
            assert pending_obs.json()["status"] == ClaimStatus.PENDING.value
            assert pending_obs.json()["observation_count"] == 0
            assert pending_obs.json()["observations"] == []

            # Run ClaimCheckProcessor directly against the published envelope
            await processor.handle(publisher.published[0])

            # After worker completes -> returns normalized HL7 FHIR R4 Observation JSON
            done_obs = await client.get(
                f"/v1/telemetry/jobs/{claim_id}/observations",
                headers={"X-Tenant-ID": "hosp-alpha"},
            )
            assert done_obs.status_code == 200
            body = done_obs.json()
            assert body["claim_id"] == claim_id
            assert body["status"] == ClaimStatus.COMPLETED.value
            assert body["observation_count"] == 1
            obs = body["observations"][0]
            assert obs["resourceType"] == "Observation"
            assert obs["code"]["coding"][0]["code"] == "8867-4"
            assert obs["valueQuantity"]["value"] == 76.0
            assert obs["valueQuantity"]["unit"] == "/min"

            # Unauthorized tenant still receives 404 after completion
            wrong_after = await client.get(
                f"/v1/telemetry/jobs/{claim_id}/observations",
                headers={"X-Tenant-ID": "hosp-beta"},
            )
            assert wrong_after.status_code == 404

    async def test_demo_ui_and_root_redirect(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        store = InMemoryObjectStoreClient(bucket="clinical-telemetry")
        publisher = InMemoryQueuePublisher()
        app = create_app(
            object_store=store,
            queue_publisher=publisher,
            session_manager=db_manager,
        )

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://testserver",
            follow_redirects=False,
        ) as client:
            root_resp = await client.get("/")
            assert root_resp.status_code == 307
            assert root_resp.headers["location"] == "/demo"

            demo_resp = await client.get("/demo")
            assert demo_resp.status_code == 200
            assert "text/html" in demo_resp.headers["content-type"]
            assert "Synthetic Data Only" in demo_resp.text
            assert "/v1/telemetry/ingest" in demo_resp.text
            assert "/observations" in demo_resp.text
