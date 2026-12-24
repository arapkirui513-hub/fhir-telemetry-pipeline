"""Unit and integration tests for FhirMapperService and ClaimCheckProcessor."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

import pytest

from fhir_telemetry.contracts import ClaimCheckEnvelope, ClaimStatus, build_idempotency_key
from fhir_telemetry.database import DatabaseSessionManager
from fhir_telemetry.mapper import (
    DefaultFhirMapperService,
    FhirMapperService,
    MapperTimeoutError,
)
from fhir_telemetry.models import Base, FhirObservation
from fhir_telemetry.processor import ClaimCheckProcessor
from fhir_telemetry.queue import InMemoryQueueBroker
from fhir_telemetry.repositories import (
    SQLAlchemyClaimRepository,
    SQLAlchemyDlqAuditRepository,
    SQLAlchemyObservationRepository,
)
from fhir_telemetry.storage import InMemoryObjectStoreClient, build_object_key
from fhir_telemetry.worker import (
    NonRetryableJobError,
    RetryableJobError,
    TelemetryWorkerPool,
    WorkerConfig,
)

UTC = timezone.utc


@pytest.fixture
async def db_manager() -> AsyncIterator[DatabaseSessionManager]:
    manager = DatabaseSessionManager.from_url("sqlite+aiosqlite:///:memory:")
    async with manager.engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    try:
        yield manager
    finally:
        await manager.dispose()


def _vitals_payload_bytes(
    *,
    tenant_id: str = "hosp-alpha",
    resource_id: str = "vitals-001",
    version_id: str = "1",
    patient_id: str = "pat-secret-phi-999",
    device_id: str = "dev-bedside-14",
    measurements: list[dict[str, Any]] | None = None,
) -> bytes:
    payload: dict[str, Any] = {
        "tenant_id": tenant_id,
        "device_id": device_id,
        "patient_id": patient_id,
        "resource_type": "Observation",
        "resource_id": resource_id,
        "version_id": version_id,
        "schema_version": "1.0.0",
        "recorded_at": "2026-12-24T08:00:00Z",
        "correlation_id": "corr-proc-001",
        "measurements": measurements
        if measurements is not None
        else [
            {
                "code": "HR",
                "code_system": "http://loinc.org",
                "display": "Heart rate",
                "value": 78.0,
                "unit": "bpm",
                "effective_at": "2026-12-24T08:00:00Z",
                "status": "final",
            },
            {
                "code": "SPO2",
                "code_system": "http://loinc.org",
                "display": "SpO2",
                "value": 97.5,
                "unit": "%",
                "effective_at": "2026-12-24T08:00:05Z",
                "status": "final",
            },
        ],
    }
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


async def _stage_claim(
    *,
    store: InMemoryObjectStoreClient,
    db_manager: DatabaseSessionManager,
    raw_bytes: bytes,
    tenant_id: str = "hosp-alpha",
    resource_id: str = "vitals-001",
    version_id: str = "1",
) -> tuple[ClaimCheckEnvelope, str]:
    now = datetime(2026, 12, 24, 8, 0, 0, tzinfo=UTC)
    idem = build_idempotency_key(tenant_id, "Observation", resource_id, version_id)
    key = build_object_key(tenant_id, idem, now)
    receipt = await store.put_object(key, raw_bytes, content_type="application/json")

    envelope = ClaimCheckEnvelope(
        claim_id=uuid4(),
        tenant_id=tenant_id,
        idempotency_key=idem,
        object_uri=receipt.object_uri,
        sha256_checksum=receipt.sha256_checksum,
        resource_type="Observation",
        schema_version="1.0.0",
        correlation_id=str(uuid4()),
        attempt_count=0,
        status=ClaimStatus.PENDING,
        created_at=now,
        updated_at=now,
    )
    async with db_manager.transaction() as session:
        repo = SQLAlchemyClaimRepository(session)
        await repo.create_claim(envelope)

    return envelope, key


class TestClaimCheckProcessor:
    async def test_end_to_end_happy_path_normalizes_hr_and_spo2_and_completes_claim(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        store = InMemoryObjectStoreClient(bucket="clinical-telemetry")
        mapper = DefaultFhirMapperService()
        assert isinstance(mapper, FhirMapperService)

        raw_bytes = _vitals_payload_bytes(resource_id="vitals-happy-1")
        envelope, _key = await _stage_claim(
            store=store,
            db_manager=db_manager,
            raw_bytes=raw_bytes,
            resource_id="vitals-happy-1",
        )

        processor = ClaimCheckProcessor(
            object_store=store,
            session_manager=db_manager,
            mapper_service=mapper,
        )
        await processor.handle(envelope)

        async with db_manager.session() as session:
            claim_repo = SQLAlchemyClaimRepository(session)
            obs_repo = SQLAlchemyObservationRepository(session)
            dlq_repo = SQLAlchemyDlqAuditRepository(session)

            claim = await claim_repo.get_by_id(envelope.claim_id, "hosp-alpha")
            assert claim is not None
            assert claim.status is ClaimStatus.COMPLETED
            assert claim.attempt_count == 1

            observations = await obs_repo.get_by_claim_id(envelope.claim_id, "hosp-alpha")
            assert len(observations) == 2

            hr_obs, spo2_obs = observations
            assert hr_obs.code == "8867-4"
            assert hr_obs.code_system == "http://loinc.org"
            assert hr_obs.value_quantity == 78.0
            assert hr_obs.value_unit == "/min"
            assert hr_obs.subject_ref == "Patient/pat-secret-phi-999"
            assert hr_obs.device_ref == "Device/dev-bedside-14"
            assert hr_obs.fhir_payload["resourceType"] == "Observation"
            assert hr_obs.fhir_payload["code"]["coding"][0]["code"] == "8867-4"
            assert hr_obs.fhir_payload["valueQuantity"]["unit"] == "/min"

            assert spo2_obs.code == "59408-5"
            assert spo2_obs.code_system == "http://loinc.org"
            assert spo2_obs.value_quantity == 97.5
            assert spo2_obs.value_unit == "%"
            assert spo2_obs.fhir_payload["code"]["coding"][0]["code"] == "59408-5"
            assert spo2_obs.fhir_payload["valueQuantity"]["unit"] == "%"

            assert await dlq_repo.get_by_claim_id(envelope.claim_id, "hosp-alpha") == []

    async def test_idempotent_redelivery_of_completed_claim_is_noop(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        store = InMemoryObjectStoreClient(bucket="clinical-telemetry")
        mapper = DefaultFhirMapperService()
        raw_bytes = _vitals_payload_bytes(resource_id="vitals-idem-1")
        envelope, _key = await _stage_claim(
            store=store,
            db_manager=db_manager,
            raw_bytes=raw_bytes,
            resource_id="vitals-idem-1",
        )

        processor = ClaimCheckProcessor(
            object_store=store,
            session_manager=db_manager,
            mapper_service=mapper,
        )
        await processor.handle(envelope)
        # Re-deliver same envelope after completion -> clean idempotent no-op
        await processor.handle(envelope)

        async with db_manager.session() as session:
            claim_repo = SQLAlchemyClaimRepository(session)
            obs_repo = SQLAlchemyObservationRepository(session)

            claim = await claim_repo.get_by_id(envelope.claim_id, "hosp-alpha")
            assert claim is not None
            assert claim.status is ClaimStatus.COMPLETED
            assert claim.attempt_count == 1
            observations = await obs_repo.get_by_claim_id(envelope.claim_id, "hosp-alpha")
            assert len(observations) == 2

    async def test_corrupted_payload_sha256_mismatch_routes_to_dlq_before_parsing_with_zero_phi(
        self,
        db_manager: DatabaseSessionManager,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        caplog.set_level(logging.INFO, logger="fhir_telemetry.processor")
        store = InMemoryObjectStoreClient(bucket="clinical-telemetry")
        mapper_called = False

        class _GuardMapper:
            async def map_payload(
                self,
                envelope: ClaimCheckEnvelope,
                raw_payload: bytes,
                *,
                timeout_seconds: float | None = None,
            ) -> list[FhirObservation]:
                nonlocal mapper_called
                mapper_called = True
                return []

        raw_bytes = _vitals_payload_bytes(
            resource_id="vitals-corrupt-1",
            patient_id="pat-confidential-phi-777",
        )
        envelope, key = await _stage_claim(
            store=store,
            db_manager=db_manager,
            raw_bytes=raw_bytes,
            resource_id="vitals-corrupt-1",
        )
        # Corrupt stored bytes in-place to trigger SHA-256 mismatch
        store._objects[key].payload[10] ^= 0xFF

        processor = ClaimCheckProcessor(
            object_store=store,
            session_manager=db_manager,
            mapper_service=_GuardMapper(),
        )
        with pytest.raises(NonRetryableJobError) as exc_info:
            await processor.handle(envelope)

        assert exc_info.value.error_code == "SHA256_INTEGRITY_MISMATCH"
        assert mapper_called is False  # Verified SHA-256 BEFORE attempting any parsing
        assert "pat-confidential-phi-777" not in str(exc_info.value)

        async with db_manager.session() as session:
            claim_repo = SQLAlchemyClaimRepository(session)
            obs_repo = SQLAlchemyObservationRepository(session)
            dlq_repo = SQLAlchemyDlqAuditRepository(session)

            claim = await claim_repo.get_by_id(envelope.claim_id, "hosp-alpha")
            assert claim is not None
            assert claim.status is ClaimStatus.DLQ_FAILED
            assert claim.attempt_count == 1
            assert await obs_repo.get_by_claim_id(envelope.claim_id, "hosp-alpha") == []

            audits = await dlq_repo.get_by_claim_id(envelope.claim_id, "hosp-alpha")
            assert len(audits) == 1
            assert audits[0].error_code == "SHA256_INTEGRITY_MISMATCH"
            assert audits[0].failure_stage == "CHECKSUM_VERIFICATION"
            assert audits[0].terminal_status is ClaimStatus.DLQ_FAILED
            assert "pat-confidential-phi-777" not in audits[0].error_summary

        log_text = " ".join(r.getMessage() for r in caplog.records)
        assert "pat-confidential-phi-777" not in log_text

    async def test_malformed_json_and_unmappable_schema_transition_to_dlq_failed(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        store = InMemoryObjectStoreClient(bucket="clinical-telemetry")
        mapper = DefaultFhirMapperService()
        processor = ClaimCheckProcessor(
            object_store=store,
            session_manager=db_manager,
            mapper_service=mapper,
        )

        # Case 1: Malformed JSON bytes (valid SHA-256 in store, unparseable JSON)
        malformed_bytes = b'{"patient_id":"pat-secret-malformed-1", not_json'
        env_malformed, _ = await _stage_claim(
            store=store,
            db_manager=db_manager,
            raw_bytes=malformed_bytes,
            resource_id="vitals-malformed-1",
        )
        with pytest.raises(NonRetryableJobError) as exc_parse:
            await processor.handle(env_malformed)
        assert exc_parse.value.error_code == "PAYLOAD_PARSE_ERROR"
        assert "pat-secret-malformed-1" not in str(exc_parse.value)

        # Case 2: Valid JSON, unmappable biomedical code
        unmappable_bytes = _vitals_payload_bytes(
            resource_id="vitals-unmappable-1",
            patient_id="pat-secret-unmappable-2",
            measurements=[
                {
                    "code": "PROPRIETARY_UNKNOWN_CODE",
                    "code_system": "http://vendor.example/codes",
                    "display": "Unknown Metric",
                    "value": 42.0,
                    "unit": "widgets",
                    "effective_at": "2026-12-24T08:00:00Z",
                    "status": "final",
                }
            ],
        )
        env_unmappable, _ = await _stage_claim(
            store=store,
            db_manager=db_manager,
            raw_bytes=unmappable_bytes,
            resource_id="vitals-unmappable-1",
        )
        with pytest.raises(NonRetryableJobError) as exc_map:
            await processor.handle(env_unmappable)
        assert exc_map.value.error_code == "SCHEMA_MAPPING_ERROR"
        assert "pat-secret-unmappable-2" not in str(exc_map.value)
        assert "PROPRIETARY_UNKNOWN_CODE" not in str(exc_map.value)

        async with db_manager.session() as session:
            claim_repo = SQLAlchemyClaimRepository(session)
            dlq_repo = SQLAlchemyDlqAuditRepository(session)

            c1 = await claim_repo.get_by_id(env_malformed.claim_id, "hosp-alpha")
            c2 = await claim_repo.get_by_id(env_unmappable.claim_id, "hosp-alpha")
            assert c1 is not None and c1.status is ClaimStatus.DLQ_FAILED
            assert c2 is not None and c2.status is ClaimStatus.DLQ_FAILED

            a1 = await dlq_repo.get_by_claim_id(env_malformed.claim_id, "hosp-alpha")
            a2 = await dlq_repo.get_by_claim_id(env_unmappable.claim_id, "hosp-alpha")
            assert len(a1) == 1 and a1[0].error_code == "PAYLOAD_PARSE_ERROR"
            assert len(a2) == 1 and a2[0].error_code == "SCHEMA_MAPPING_ERROR"
            assert "pat-secret-malformed-1" not in a1[0].error_summary
            assert "pat-secret-unmappable-2" not in a2[0].error_summary

    async def test_transient_mapper_timeout_transitions_to_failed_retryable_then_succeeds_on_retry(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        store = InMemoryObjectStoreClient(bucket="clinical-telemetry")
        real_mapper = DefaultFhirMapperService()

        class _FlakyTimeoutMapper:
            def __init__(self) -> None:
                self.calls = 0

            async def map_payload(
                self,
                envelope: ClaimCheckEnvelope,
                raw_payload: bytes,
                *,
                timeout_seconds: float | None = None,
            ) -> list[FhirObservation]:
                self.calls += 1
                if self.calls == 1:
                    await asyncio.sleep(0.5)
                    raise MapperTimeoutError("unreachable")
                return await real_mapper.map_payload(
                    envelope,
                    raw_payload,
                    timeout_seconds=timeout_seconds,
                )

        raw_bytes = _vitals_payload_bytes(resource_id="vitals-timeout-1")
        envelope, _ = await _stage_claim(
            store=store,
            db_manager=db_manager,
            raw_bytes=raw_bytes,
            resource_id="vitals-timeout-1",
        )

        processor = ClaimCheckProcessor(
            object_store=store,
            session_manager=db_manager,
            mapper_service=_FlakyTimeoutMapper(),
            mapper_timeout_seconds=0.04,
        )

        # Attempt 1: mapper times out -> FAILED_RETRYABLE + RetryableJobError
        with pytest.raises(RetryableJobError) as exc_retry:
            await processor.handle(envelope)
        assert exc_retry.value.error_code == "MAPPER_TIMEOUT"

        async with db_manager.session() as session:
            claim_repo = SQLAlchemyClaimRepository(session)
            dlq_repo = SQLAlchemyDlqAuditRepository(session)
            claim = await claim_repo.get_by_id(envelope.claim_id, "hosp-alpha")
            assert claim is not None
            assert claim.status is ClaimStatus.FAILED_RETRYABLE
            assert claim.attempt_count == 1
            assert await dlq_repo.get_by_claim_id(envelope.claim_id, "hosp-alpha") == []

        # Attempt 2: retry succeeds -> COMPLETED (attempt_count == 2)
        await processor.handle(envelope)

        async with db_manager.session() as session:
            claim_repo = SQLAlchemyClaimRepository(session)
            obs_repo = SQLAlchemyObservationRepository(session)
            claim = await claim_repo.get_by_id(envelope.claim_id, "hosp-alpha")
            assert claim is not None
            assert claim.status is ClaimStatus.COMPLETED
            assert claim.attempt_count == 2
            assert len(await obs_repo.get_by_claim_id(envelope.claim_id, "hosp-alpha")) == 2

    async def test_worker_pool_integration_with_claim_check_processor(
        self,
        tmp_path: Any,
    ) -> None:
        db_url = f"sqlite+aiosqlite:///{tmp_path / 'worker_pool.db'}"
        db_manager = DatabaseSessionManager.from_url(db_url)
        async with db_manager.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

        try:
            store = InMemoryObjectStoreClient(bucket="clinical-telemetry")
            broker = InMemoryQueueBroker()
            processor = ClaimCheckProcessor(
                object_store=store,
                session_manager=db_manager,
                mapper_service=DefaultFhirMapperService(),
            )

            good_env, _ = await _stage_claim(
                store=store,
                db_manager=db_manager,
                raw_bytes=_vitals_payload_bytes(resource_id="vitals-pool-ok"),
                resource_id="vitals-pool-ok",
            )
            bad_env, bad_key = await _stage_claim(
                store=store,
                db_manager=db_manager,
                raw_bytes=_vitals_payload_bytes(resource_id="vitals-pool-bad"),
                resource_id="vitals-pool-bad",
            )
            store._objects[bad_key].payload[0] ^= 0xFF

            await broker.publish(good_env)
            await broker.publish(bad_env)

            pool = TelemetryWorkerPool(
                config=WorkerConfig(
                    queue_name="heavy_mapping",
                    concurrency=2,
                    prefetch_limit=2,
                    job_timeout_seconds=5.0,
                    visibility_timeout_seconds=30.0,
                ),
                consumer=broker,
                handler=processor.handle,
            )

            assert await pool.process_batch() == 2
            assert pool.acked_count == 1
            assert pool.dlq_count == 1
            assert len(broker.dlq_entries) == 1
            assert broker.dlq_entries[0].envelope.claim_id == bad_env.claim_id
            assert broker.dlq_entries[0].error_code == "SHA256_INTEGRITY_MISMATCH"
        finally:
            await db_manager.dispose()
