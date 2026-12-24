"""Unit and integration tests for RetryPolicy, worker backoff wiring, and DlqReplayService."""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

from fhir_telemetry.contracts import ClaimCheckEnvelope, ClaimStatus, build_idempotency_key
from fhir_telemetry.database import DatabaseSessionManager
from fhir_telemetry.models import Base
from fhir_telemetry.queue import InMemoryQueueBroker, InMemoryQueuePublisher
from fhir_telemetry.repositories import (
    InvalidStatusTransitionError,
    SQLAlchemyClaimRepository,
    SQLAlchemyDlqAuditRepository,
)
from fhir_telemetry.resilience import DlqReplayService, ReplayResult, RetryPolicy
from fhir_telemetry.storage import InMemoryObjectStoreClient, build_object_key
from fhir_telemetry.worker import RetryableJobError, TelemetryWorkerPool, WorkerConfig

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


class _FakeClock:
    def __init__(self, start: float = 100.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


async def _create_dlq_claim(
    *,
    db_manager: DatabaseSessionManager,
    store: InMemoryObjectStoreClient,
    tenant_id: str,
    resource_id: str,
    error_code: str = "SCHEMA_MAPPING_ERROR",
    upload_object: bool = True,
    patient_phi: str = "pat-secret-phi-999",
) -> UUID:
    now = datetime.now(timezone.utc)
    idem = build_idempotency_key(tenant_id, "Observation", resource_id, "1")
    key = build_object_key(tenant_id, idem, now)
    raw_bytes = json.dumps(
        {
            "tenant_id": tenant_id,
            "patient_id": patient_phi,
            "patient_name": "Jane Confidential Doe",
            "resource_id": resource_id,
        }
    ).encode("utf-8")

    if upload_object:
        receipt = await store.put_object(key, raw_bytes, content_type="application/json")
        object_uri = receipt.object_uri
        sha256_hex = receipt.sha256_checksum
    else:
        object_uri = f"s3://clinical-telemetry/{key}"
        sha256_hex = hashlib.sha256(raw_bytes).hexdigest()

    claim_id = uuid4()
    envelope = ClaimCheckEnvelope(
        claim_id=claim_id,
        tenant_id=tenant_id,
        idempotency_key=idem,
        object_uri=object_uri,
        sha256_checksum=sha256_hex,
        resource_type="Observation",
        schema_version="1.0.0",
        correlation_id=str(uuid4()),
        attempt_count=0,
        status=ClaimStatus.PENDING,
        created_at=now,
        updated_at=now,
    )

    async with db_manager.transaction() as session:
        c_repo = SQLAlchemyClaimRepository(session)
        d_repo = SQLAlchemyDlqAuditRepository(session)
        await c_repo.create_claim(envelope)
        await c_repo.transition_status(
            claim_id,
            tenant_id,
            expected_statuses=(ClaimStatus.PENDING,),
            target_status=ClaimStatus.PROCESSING,
            increment_attempt=True,
        )
        await c_repo.transition_status(
            claim_id,
            tenant_id,
            expected_statuses=(ClaimStatus.PROCESSING,),
            target_status=ClaimStatus.DLQ_FAILED,
            error_code=error_code,
        )
        await d_repo.record_failure(
            claim_id,
            tenant_id,
            error_code=error_code,
            attempt_count=1,
            failure_stage="FHIR_MAPPING",
        )

    return claim_id


class TestRetryPolicy:
    def test_frozen_extra_forbid_and_exponential_full_jitter_bounds(self) -> None:
        policy = RetryPolicy(
            max_attempts=5,
            base_delay_seconds=1.0,
            max_delay_seconds=16.0,
        )
        with pytest.raises(ValidationError):
            policy.max_attempts = 10  # type: ignore[misc]
        with pytest.raises(ValidationError):
            RetryPolicy(extra_flag=True)  # type: ignore[call-arg]

        expected_caps = {1: 1.0, 2: 2.0, 3: 4.0, 4: 8.0, 5: 16.0, 6: 16.0}
        for attempt, expected_cap in expected_caps.items():
            # Deterministic upper-bound check via custom rng
            observed_ranges: list[tuple[float, float]] = []

            def _record_rng(lo: float, hi: float) -> float:
                observed_ranges.append((lo, hi))
                return hi

            assert policy.compute_backoff_delay(attempt, rng=_record_rng) == expected_cap
            assert observed_ranges == [(0.0, expected_cap)]

            # Default random.uniform full jitter always stays within [0, expected_cap]
            for _ in range(25):
                jittered = policy.compute_backoff_delay(attempt)
                assert 0.0 <= jittered <= expected_cap

        assert policy.should_retry(1) is True
        assert policy.should_retry(4) is True
        assert policy.should_retry(5) is False

    def test_honors_and_clamps_retry_after_seconds(self) -> None:
        policy = RetryPolicy(
            max_attempts=5,
            base_delay_seconds=1.0,
            max_delay_seconds=16.0,
            max_retry_after_seconds=120.0,
        )
        assert policy.compute_backoff_delay(1, retry_after_seconds=45.5) == 45.5
        assert policy.compute_backoff_delay(1, retry_after_seconds=0.0) == 0.0
        # Clamped to max_retry_after_seconds
        assert policy.compute_backoff_delay(1, retry_after_seconds=999.0) == 120.0

    def test_rejects_invalid_policy_and_attempt_arguments(self) -> None:
        with pytest.raises(ValidationError):
            RetryPolicy(base_delay_seconds=20.0, max_delay_seconds=10.0)

        policy = RetryPolicy()
        with pytest.raises(ValueError):
            policy.compute_backoff_delay(0)
        with pytest.raises(ValueError):
            policy.compute_backoff_delay(1, retry_after_seconds=-5.0)
        with pytest.raises(ValueError):
            policy.compute_backoff_delay(1, retry_after_seconds=float("nan"))


class TestWorkerRetryPolicyWiring:
    async def test_worker_pool_uses_retry_policy_backoff_and_retry_after(self) -> None:
        clock = _FakeClock()
        broker = InMemoryQueueBroker(clock=clock)
        now = datetime(2026, 12, 24, 8, 30, 0, tzinfo=UTC)
        idem = build_idempotency_key("hosp-alpha", "Observation", "obs-backoff-1", "1")
        env = ClaimCheckEnvelope(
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
        await broker.publish(env)

        attempt_seen = 0

        async def flaky_handler(_envelope: ClaimCheckEnvelope) -> None:
            nonlocal attempt_seen
            attempt_seen += 1
            if attempt_seen == 1:
                raise RetryableJobError("TRANSIENT_ERROR")
            if attempt_seen == 2:
                raise RetryableJobError("RATE_LIMITED", retry_after_seconds=12.0)
            raise RetryableJobError("STILL_FAILING")

        policy = RetryPolicy(max_attempts=3, base_delay_seconds=2.0, max_delay_seconds=16.0)
        pool = TelemetryWorkerPool(
            config=WorkerConfig(
                queue_name="fast_ingest",
                concurrency=1,
                prefetch_limit=1,
                job_timeout_seconds=5.0,
                visibility_timeout_seconds=30.0,
            ),
            consumer=broker,
            handler=flaky_handler,
            retry_policy=policy,
            rng=lambda lo, hi: (lo + hi) / 2.0,  # Deterministic midpoint: attempt 1 cap 2.0 -> 1.0s
        )

        # Attempt 1 -> nack with 1.0s delay
        assert await pool.process_batch() == 1
        assert pool.nacked_count == 1
        clock.advance(0.9)
        assert await pool.process_batch() == 0  # Still delayed
        clock.advance(0.2)

        # Attempt 2 -> Retry-After 12.0s honored
        assert await pool.process_batch() == 1
        assert pool.nacked_count == 2
        clock.advance(11.5)
        assert await pool.process_batch() == 0
        clock.advance(1.0)

        # Attempt 3 -> max_attempts=3 reached -> routed to DLQ
        assert await pool.process_batch() == 1
        assert pool.dlq_count == 1
        assert len(broker.dlq_entries) == 1
        assert broker.dlq_entries[0].error_code == "STILL_FAILING"


class TestDlqReplayService:
    async def test_dry_run_inspects_without_mutating_state_or_publishing(
        self,
        db_manager: DatabaseSessionManager,
    ) -> None:
        store = InMemoryObjectStoreClient(bucket="clinical-telemetry")
        publisher = InMemoryQueuePublisher()

        c_present = await _create_dlq_claim(
            db_manager=db_manager,
            store=store,
            tenant_id="hosp-alpha",
            resource_id="dlq-dry-present",
            upload_object=True,
        )
        c_missing = await _create_dlq_claim(
            db_manager=db_manager,
            store=store,
            tenant_id="hosp-alpha",
            resource_id="dlq-dry-missing",
            upload_object=False,
        )
        # Another tenant's DLQ claim must never be inspected
        await _create_dlq_claim(
            db_manager=db_manager,
            store=store,
            tenant_id="hosp-beta",
            resource_id="dlq-dry-other",
            upload_object=True,
        )

        service = DlqReplayService(
            session_manager=db_manager,
            queue_publisher=publisher,
            object_store=store,
        )
        result = await service.replay_claims("hosp-alpha", dry_run=True)

        assert isinstance(result, ReplayResult)
        assert result.tenant_id == "hosp-alpha"
        assert result.dry_run is True
        assert result.inspected == 2
        assert result.replayed == 1
        assert result.skipped == 1
        assert result.errors == 0
        assert result.replayed_claim_ids == (c_present,)

        # Zero mutations and zero published messages
        assert len(publisher.published) == 0
        async with db_manager.session() as session:
            repo = SQLAlchemyClaimRepository(session)
            p_claim = await repo.get_by_id(c_present, "hosp-alpha")
            m_claim = await repo.get_by_id(c_missing, "hosp-alpha")
            assert p_claim is not None and p_claim.status is ClaimStatus.DLQ_FAILED
            assert m_claim is not None and m_claim.status is ClaimStatus.DLQ_FAILED

    async def test_live_replay_skips_missing_objects_throttles_isolates_tenants_and_leaks_zero_phi(
        self,
        db_manager: DatabaseSessionManager,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        caplog.set_level(logging.INFO, logger="fhir_telemetry.resilience")
        store = InMemoryObjectStoreClient(bucket="clinical-telemetry")
        publisher = InMemoryQueuePublisher()
        recorded_sleeps: list[float] = []

        async def fake_sleep(seconds: float) -> None:
            recorded_sleeps.append(seconds)

        c1 = await _create_dlq_claim(
            db_manager=db_manager,
            store=store,
            tenant_id="hosp-alpha",
            resource_id="dlq-live-1",
            error_code="SCHEMA_MAPPING_ERROR",
            upload_object=True,
            patient_phi="pat-phi-replay-secret-1",
        )
        c2 = await _create_dlq_claim(
            db_manager=db_manager,
            store=store,
            tenant_id="hosp-alpha",
            resource_id="dlq-live-2",
            error_code="SCHEMA_MAPPING_ERROR",
            upload_object=True,
            patient_phi="pat-phi-replay-secret-2",
        )
        c_missing = await _create_dlq_claim(
            db_manager=db_manager,
            store=store,
            tenant_id="hosp-alpha",
            resource_id="dlq-live-missing",
            error_code="SCHEMA_MAPPING_ERROR",
            upload_object=False,
            patient_phi="pat-phi-replay-secret-3",
        )
        c_other_err = await _create_dlq_claim(
            db_manager=db_manager,
            store=store,
            tenant_id="hosp-alpha",
            resource_id="dlq-live-other-err",
            error_code="SHA256_INTEGRITY_MISMATCH",
            upload_object=True,
        )
        c_beta = await _create_dlq_claim(
            db_manager=db_manager,
            store=store,
            tenant_id="hosp-beta",
            resource_id="dlq-live-beta",
            error_code="SCHEMA_MAPPING_ERROR",
            upload_object=True,
        )

        # Normal CAS transition_status MUST still treat DLQ_FAILED as terminal
        async with db_manager.transaction() as session:
            repo = SQLAlchemyClaimRepository(session)
            with pytest.raises(InvalidStatusTransitionError):
                await repo.transition_status(
                    c1,
                    "hosp-alpha",
                    expected_statuses=(ClaimStatus.DLQ_FAILED,),
                    target_status=ClaimStatus.FAILED_RETRYABLE,
                )

        service = DlqReplayService(
            session_manager=db_manager,
            queue_publisher=publisher,
            object_store=store,
            sleep_fn=fake_sleep,
        )

        result = await service.replay_claims(
            "hosp-alpha",
            error_code="SCHEMA_MAPPING_ERROR",
            rate_limit_per_second=5.0,
            dry_run=False,
        )

        assert result.dry_run is False
        assert result.inspected == 3
        assert result.replayed == 2
        assert result.skipped == 1
        assert result.errors == 0
        assert set(result.replayed_claim_ids) == {c1, c2}

        # Throttled cleanly at 1/5.0 = 0.2s between the 2 replayed claims
        assert recorded_sleeps == [pytest.approx(0.2)]

        # Queue received ONLY lightweight ClaimCheckEnvelopes with status FAILED_RETRYABLE and zero PHI
        assert len(publisher.published) == 2
        for env in publisher.published:
            assert isinstance(env, ClaimCheckEnvelope)
            assert env.status is ClaimStatus.FAILED_RETRYABLE
            assert env.tenant_id == "hosp-alpha"
            env_json = env.model_dump_json()
            assert "pat-phi-replay-secret" not in env_json
            assert "Jane Confidential Doe" not in env_json

        # Verify DB states: c1, c2 -> FAILED_RETRYABLE; c_missing, c_other_err, c_beta untouched DLQ_FAILED
        async with db_manager.session() as session:
            repo = SQLAlchemyClaimRepository(session)
            assert (await repo.get_by_id(c1, "hosp-alpha")).status is ClaimStatus.FAILED_RETRYABLE  # type: ignore[union-attr]
            assert (await repo.get_by_id(c2, "hosp-alpha")).status is ClaimStatus.FAILED_RETRYABLE  # type: ignore[union-attr]
            assert (await repo.get_by_id(c_missing, "hosp-alpha")).status is ClaimStatus.DLQ_FAILED  # type: ignore[union-attr]
            assert (await repo.get_by_id(c_other_err, "hosp-alpha")).status is ClaimStatus.DLQ_FAILED  # type: ignore[union-attr]
            assert (await repo.get_by_id(c_beta, "hosp-beta")).status is ClaimStatus.DLQ_FAILED  # type: ignore[union-attr]

        # Tenant isolation check: hosp-beta passing hosp-alpha's claim_id replays nothing
        cross_tenant_result = await service.replay_claims(
            "hosp-beta",
            claim_ids=[c_other_err],
            dry_run=False,
        )
        assert cross_tenant_result.inspected == 0
        assert cross_tenant_result.replayed == 0

        # Zero PHI in ReplayResult or logs
        result_json = result.model_dump_json()
        log_output = " ".join(r.getMessage() for r in caplog.records)
        for sensitive in ("pat-phi-replay-secret", "Jane Confidential Doe"):
            assert sensitive not in result_json
            assert sensitive not in log_output
