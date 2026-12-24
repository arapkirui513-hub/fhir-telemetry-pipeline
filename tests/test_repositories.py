"""Async integration and unit tests for PostgreSQL repositories and session management."""

from __future__ import annotations

import hashlib
from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

import pytest
from sqlalchemy.dialects import postgresql

from fhir_telemetry.contracts import ClaimCheckEnvelope, ClaimStatus, build_idempotency_key
from fhir_telemetry.database import DatabaseSessionManager
from fhir_telemetry.models import Base, FhirObservation, TelemetryClaim
from fhir_telemetry.repositories import (
    ClaimNotFoundError,
    ClaimRepository,
    DlqAuditRepository,
    InvalidStatusTransitionError,
    ObservationRepository,
    RepositoryError,
    SQLAlchemyClaimRepository,
    SQLAlchemyDlqAuditRepository,
    SQLAlchemyObservationRepository,
    _build_insert_on_conflict_do_nothing,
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


def _make_envelope(
    *,
    tenant_id: str = "hosp-alpha",
    resource_id: str = "obs-001",
    version_id: str = "1",
    claim_id: UUID | None = None,
    status: ClaimStatus = ClaimStatus.PENDING,
) -> ClaimCheckEnvelope:
    now = datetime(2026, 12, 24, 7, 0, 0, tzinfo=UTC)
    idem = build_idempotency_key(tenant_id, "Observation", resource_id, version_id)
    return ClaimCheckEnvelope(
        claim_id=claim_id or uuid4(),
        tenant_id=tenant_id,
        idempotency_key=idem,
        object_uri=f"s3://clinical-telemetry/tenants/{tenant_id}/raw/2026/12/24/{idem}.json",
        sha256_checksum=hashlib.sha256(idem.encode("utf-8")).hexdigest(),
        resource_type="Observation",
        schema_version="1.0.0",
        correlation_id=str(uuid4()),
        attempt_count=0,
        status=status,
        created_at=now,
        updated_at=now,
    )


def _make_observation(
    *,
    claim_id: UUID,
    tenant_id: str = "hosp-alpha",
    fhir_resource_id: str = "obs-fhir-001",
    fhir_version_id: str = "1",
    code: str = "8867-4",
    value: float = 72.0,
    effective_at: datetime | None = None,
    patient_id: str = "pat-secret-phi-999",
) -> FhirObservation:
    eff = effective_at or datetime(2026, 12, 24, 7, 0, 0, tzinfo=UTC)
    return FhirObservation(
        observation_id=uuid4(),
        claim_id=claim_id,
        tenant_id=tenant_id,
        fhir_resource_id=fhir_resource_id,
        fhir_version_id=fhir_version_id,
        status="final",
        code_system="http://loinc.org",
        code=code,
        display="Heart rate",
        subject_ref=f"Patient/{patient_id}",
        device_ref="Device/dev-icu-01",
        value_quantity=value,
        value_unit="/min",
        effective_at=eff,
        fhir_payload={
            "resourceType": "Observation",
            "id": fhir_resource_id,
            "status": "final",
            "subject": {"reference": f"Patient/{patient_id}", "display": "Jane Confidential Doe"},
            "valueQuantity": {"value": value, "unit": "/min"},
        },
        created_at=eff,
    )


class TestClaimRepository:
    async def test_protocol_conformance_and_idempotent_create_claim(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        first_env = _make_envelope(resource_id="obs-dup-1")
        duplicate_env = _make_envelope(resource_id="obs-dup-1", claim_id=uuid4())
        assert first_env.claim_id != duplicate_env.claim_id

        async with db_manager.transaction() as session:
            repo = SQLAlchemyClaimRepository(session)
            assert isinstance(repo, ClaimRepository)

            claim1, created1 = await repo.create_claim(first_env)
            assert created1 is True
            assert claim1.claim_id == first_env.claim_id
            assert claim1.status is ClaimStatus.PENDING
            assert claim1.attempt_count == 0

            claim2, created2 = await repo.create_claim(duplicate_env)
            assert created2 is False
            assert claim2.claim_id == first_env.claim_id
            assert claim2.idempotency_key == first_env.idempotency_key

        # Verify persisted across transactions
        async with db_manager.session() as session:
            repo = SQLAlchemyClaimRepository(session)
            fetched_by_id = await repo.get_by_id(first_env.claim_id, "hosp-alpha")
            fetched_by_key = await repo.get_by_idempotency_key("hosp-alpha", first_env.idempotency_key)
            assert fetched_by_id is not None
            assert fetched_by_key is not None
            assert fetched_by_id.claim_id == first_env.claim_id
            assert fetched_by_key.claim_id == first_env.claim_id

    async def test_atomic_cas_status_transitions_happy_and_retry_paths(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        env = _make_envelope(resource_id="obs-flow-1")

        async with db_manager.transaction() as session:
            repo = SQLAlchemyClaimRepository(session)
            created_claim, _ = await repo.create_claim(env)

            # PENDING -> PROCESSING (attempt 1)
            processing = await repo.transition_status(
                created_claim.claim_id,
                "hosp-alpha",
                expected_statuses=(ClaimStatus.PENDING,),
                target_status=ClaimStatus.PROCESSING,
                increment_attempt=True,
            )
            assert processing.status is ClaimStatus.PROCESSING
            assert processing.attempt_count == 1

            # PROCESSING -> FAILED_RETRYABLE
            retryable = await repo.transition_status(
                created_claim.claim_id,
                "hosp-alpha",
                expected_statuses=(ClaimStatus.PROCESSING,),
                target_status=ClaimStatus.FAILED_RETRYABLE,
                error_code="TRANSIENT_DB_TIMEOUT",
            )
            assert retryable.status is ClaimStatus.FAILED_RETRYABLE
            assert retryable.attempt_count == 1

            # FAILED_RETRYABLE -> PROCESSING (attempt 2)
            reprocessing = await repo.transition_status(
                created_claim.claim_id,
                "hosp-alpha",
                expected_statuses=(ClaimStatus.PENDING, ClaimStatus.FAILED_RETRYABLE),
                target_status=ClaimStatus.PROCESSING,
                increment_attempt=True,
            )
            assert reprocessing.status is ClaimStatus.PROCESSING
            assert reprocessing.attempt_count == 2

            # PROCESSING -> COMPLETED
            completed = await repo.transition_status(
                created_claim.claim_id,
                "hosp-alpha",
                expected_statuses=(ClaimStatus.PROCESSING,),
                target_status=ClaimStatus.COMPLETED,
            )
            assert completed.status is ClaimStatus.COMPLETED
            assert completed.attempt_count == 2

            # COMPLETED -> PROCESSING must be rejected
            with pytest.raises(InvalidStatusTransitionError) as exc_info:
                await repo.transition_status(
                    created_claim.claim_id,
                    "hosp-alpha",
                    expected_statuses=(ClaimStatus.COMPLETED,),
                    target_status=ClaimStatus.PROCESSING,
                )
            assert "COMPLETED" in str(exc_info.value)
            assert "PROCESSING" in str(exc_info.value)

    async def test_cas_rejects_stale_expected_status_and_terminal_dlq(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        env = _make_envelope(resource_id="obs-cas-1")

        async with db_manager.transaction() as session:
            repo = SQLAlchemyClaimRepository(session)
            claim, _ = await repo.create_claim(env)

            await repo.transition_status(
                claim.claim_id,
                "hosp-alpha",
                expected_statuses=(ClaimStatus.PENDING,),
                target_status=ClaimStatus.PROCESSING,
                increment_attempt=True,
            )

            # Second worker racing with stale expected_statuses=(PENDING,) must fail atomically
            with pytest.raises(InvalidStatusTransitionError):
                await repo.transition_status(
                    claim.claim_id,
                    "hosp-alpha",
                    expected_statuses=(ClaimStatus.PENDING,),
                    target_status=ClaimStatus.PROCESSING,
                    increment_attempt=True,
                )

            # Transition to terminal DLQ_FAILED
            dlq_claim = await repo.transition_status(
                claim.claim_id,
                "hosp-alpha",
                expected_statuses=(ClaimStatus.PROCESSING,),
                target_status=ClaimStatus.DLQ_FAILED,
                error_code="CHECKSUM_MISMATCH",
            )
            assert dlq_claim.status is ClaimStatus.DLQ_FAILED

            # Terminal DLQ_FAILED cannot transition back to PROCESSING
            with pytest.raises(InvalidStatusTransitionError):
                await repo.transition_status(
                    claim.claim_id,
                    "hosp-alpha",
                    expected_statuses=(ClaimStatus.DLQ_FAILED,),
                    target_status=ClaimStatus.PROCESSING,
                )


class TestObservationRepository:
    async def test_bulk_idempotent_insert_and_retrieval(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        env = _make_envelope(resource_id="obs-batch-1")
        t0 = datetime(2026, 12, 24, 7, 0, 0, tzinfo=UTC)
        t1 = t0 + timedelta(seconds=30)
        t2 = t0 + timedelta(seconds=60)

        async with db_manager.transaction() as session:
            claim_repo = SQLAlchemyClaimRepository(session)
            obs_repo = SQLAlchemyObservationRepository(session)
            assert isinstance(obs_repo, ObservationRepository)

            claim, _ = await claim_repo.create_claim(env)

            first_batch = [
                _make_observation(
                    claim_id=claim.claim_id,
                    fhir_resource_id="obs-r1",
                    fhir_version_id="1",
                    code="8867-4",
                    value=74.0,
                    effective_at=t1,
                ),
                _make_observation(
                    claim_id=claim.claim_id,
                    fhir_resource_id="obs-r2",
                    fhir_version_id="1",
                    code="2708-6",
                    value=98.0,
                    effective_at=t0,
                ),
            ]
            inserted_first = await obs_repo.insert_observations(first_batch)
            assert inserted_first == 2

            # Retry batch containing one duplicate (obs-r1, v1) and one new observation (obs-r3, v1)
            retry_batch = [
                _make_observation(
                    claim_id=claim.claim_id,
                    fhir_resource_id="obs-r1",
                    fhir_version_id="1",
                    code="8867-4",
                    value=74.0,
                    effective_at=t1,
                ),
                _make_observation(
                    claim_id=claim.claim_id,
                    fhir_resource_id="obs-r3",
                    fhir_version_id="1",
                    code="8310-5",
                    value=36.8,
                    effective_at=t2,
                ),
            ]
            inserted_retry = await obs_repo.insert_observations(retry_batch)
            assert inserted_retry == 1

            stored = await obs_repo.get_by_claim_id(claim.claim_id, "hosp-alpha")
            assert [o.fhir_resource_id for o in stored] == ["obs-r2", "obs-r1", "obs-r3"]

    async def test_observation_fk_failure_raises_phi_safe_repository_error(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        orphan_obs = _make_observation(
            claim_id=uuid4(),
            fhir_resource_id="obs-orphan-1",
            patient_id="pat-secret-phi-999",
        )
        async with db_manager.transaction() as session:
            obs_repo = SQLAlchemyObservationRepository(session)
            with pytest.raises(RepositoryError) as exc_info:
                await obs_repo.insert_observations([orphan_obs])

        err_msg = str(exc_info.value)
        assert "pat-secret-phi-999" not in err_msg
        assert "Jane Confidential Doe" not in err_msg
        assert "resourceType" not in err_msg


class TestDlqAuditRepositoryAndTenantIsolation:
    async def test_record_failure_appends_sanitized_audit_entry(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        env = _make_envelope(resource_id="obs-dlq-1")

        async with db_manager.transaction() as session:
            claim_repo = SQLAlchemyClaimRepository(session)
            dlq_repo = SQLAlchemyDlqAuditRepository(session)
            assert isinstance(dlq_repo, DlqAuditRepository)

            claim, _ = await claim_repo.create_claim(env)
            audit = await dlq_repo.record_failure(
                claim.claim_id,
                "hosp-alpha",
                error_code="SHA256_INTEGRITY_MISMATCH",
                attempt_count=3,
                failure_stage="CHECKSUM_VERIFICATION",
            )
            assert audit.claim_id == claim.claim_id
            assert audit.tenant_id == "hosp-alpha"
            assert audit.idempotency_key == claim.idempotency_key
            assert audit.correlation_id == claim.correlation_id
            assert audit.error_code == "SHA256_INTEGRITY_MISMATCH"
            assert audit.failure_stage == "CHECKSUM_VERIFICATION"
            assert audit.attempt_count == 3
            assert audit.terminal_status is ClaimStatus.DLQ_FAILED

            audits = await dlq_repo.get_by_claim_id(claim.claim_id, "hosp-alpha")
            assert len(audits) == 1
            assert audits[0].audit_id == audit.audit_id

    async def test_dlq_rejects_raw_json_or_phi_without_echoing_input(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        env = _make_envelope(resource_id="obs-dlq-phi")
        raw_phi_json = '{"resourceType":"Observation","patient":"Jane Confidential Doe"}'

        async with db_manager.transaction() as session:
            claim_repo = SQLAlchemyClaimRepository(session)
            dlq_repo = SQLAlchemyDlqAuditRepository(session)
            claim, _ = await claim_repo.create_claim(env)

            with pytest.raises(ValueError) as exc_code:
                await dlq_repo.record_failure(
                    claim.claim_id,
                    "hosp-alpha",
                    error_code=raw_phi_json,
                    attempt_count=1,
                )
            assert "Jane Confidential Doe" not in str(exc_code.value)
            assert "resourceType" not in str(exc_code.value)

            with pytest.raises(ValueError) as exc_summary:
                await dlq_repo.record_failure(
                    claim.claim_id,
                    "hosp-alpha",
                    error_code="SCHEMA_VALIDATION_FAILED",
                    attempt_count=1,
                    error_summary=raw_phi_json,
                )
            assert "Jane Confidential Doe" not in str(exc_summary.value)
            assert "resourceType" not in str(exc_summary.value)

    async def test_strict_tenant_isolation_across_all_repositories(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        env_a = _make_envelope(tenant_id="hosp-alpha", resource_id="obs-iso-1")

        async with db_manager.transaction() as session:
            claim_repo = SQLAlchemyClaimRepository(session)
            obs_repo = SQLAlchemyObservationRepository(session)
            dlq_repo = SQLAlchemyDlqAuditRepository(session)

            claim_a, _ = await claim_repo.create_claim(env_a)
            await obs_repo.insert_observations(
                [_make_observation(claim_id=claim_a.claim_id, tenant_id="hosp-alpha")]
            )
            await dlq_repo.record_failure(
                claim_a.claim_id,
                "hosp-alpha",
                error_code="VALIDATION_ERROR",
                attempt_count=1,
            )

            # Tenant B cannot read Tenant A's claim, observations, or DLQ records
            assert await claim_repo.get_by_id(claim_a.claim_id, "hosp-beta") is None
            assert await claim_repo.get_by_idempotency_key("hosp-beta", env_a.idempotency_key) is None
            assert await obs_repo.get_by_claim_id(claim_a.claim_id, "hosp-beta") == []
            assert await dlq_repo.get_by_claim_id(claim_a.claim_id, "hosp-beta") == []

            # Tenant B cannot transition Tenant A's claim
            with pytest.raises(ClaimNotFoundError) as exc_trans:
                await claim_repo.transition_status(
                    claim_a.claim_id,
                    "hosp-beta",
                    expected_statuses=(ClaimStatus.PENDING,),
                    target_status=ClaimStatus.PROCESSING,
                )
            assert "hosp-alpha" not in str(exc_trans.value)

            # Tenant B cannot append a DLQ audit entry to Tenant A's claim
            with pytest.raises(ClaimNotFoundError) as exc_dlq:
                await dlq_repo.record_failure(
                    claim_a.claim_id,
                    "hosp-beta",
                    error_code="SPOOFED_ERROR",
                    attempt_count=1,
                )
            assert "hosp-alpha" not in str(exc_dlq.value)


class TestPostgreSqlDialectCompilation:
    def test_on_conflict_statements_compile_for_postgresql(self) -> None:
        pg = postgresql.dialect()

        claim_stmt = _build_insert_on_conflict_do_nothing(
            dialect_name="postgresql",
            model_cls=TelemetryClaim,
            values={"tenant_id": "t1", "idempotency_key": "t1:Observation:o1:1"},
            index_elements=("tenant_id", "idempotency_key"),
        )
        claim_sql = str(claim_stmt.compile(dialect=pg))
        assert "ON CONFLICT (tenant_id, idempotency_key) DO NOTHING" in claim_sql

        obs_stmt = _build_insert_on_conflict_do_nothing(
            dialect_name="postgresql",
            model_cls=FhirObservation,
            values={"tenant_id": "t1", "fhir_resource_id": "o1", "fhir_version_id": "1"},
            index_elements=("tenant_id", "fhir_resource_id", "fhir_version_id"),
        )
        obs_sql = str(obs_stmt.compile(dialect=pg))
        assert "ON CONFLICT (tenant_id, fhir_resource_id, fhir_version_id) DO NOTHING" in obs_sql
