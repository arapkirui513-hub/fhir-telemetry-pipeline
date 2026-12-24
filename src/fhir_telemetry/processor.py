"""Claim-Check worker execution pipeline orchestrating storage verification, FHIR mapping, and DB persistence.

Strict invariants enforced:
1. Atomically acquire claim (PENDING | FAILED_RETRYABLE -> PROCESSING, attempt_count + 1).
   Already-terminal claims (COMPLETED / DLQ_FAILED) exit cleanly as idempotent no-ops.
2. Download raw bytes from ObjectStoreClient and verify SHA-256 checksum BEFORE parsing JSON.
3. Map raw bytes to normalized HL7 FHIR R4 FhirObservation records via FhirMapperService.
4. Persist observations and transition claim PROCESSING -> COMPLETED inside a SINGLE strict transaction.
5. Classify failures strictly into permanent (DLQ_FAILED + telemetry_dlq_audit + NonRetryableJobError)
   vs. transient (FAILED_RETRYABLE + RetryableJobError) with zero PHI leakage.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import NoReturn

from sqlalchemy.ext.asyncio import AsyncSession

from fhir_telemetry.contracts import ClaimCheckEnvelope, ClaimStatus
from fhir_telemetry.database import DatabaseSessionManager
from fhir_telemetry.mapper import (
    FhirMapperService,
    MapperTimeoutError,
    PayloadParseError,
    SchemaMappingError,
)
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
)
from fhir_telemetry.storage import (
    EncryptionPolicyError,
    IntegrityVerificationError,
    ObjectNotFoundError,
    ObjectStoreClient,
    ObjectStoreError,
)
from fhir_telemetry.worker import NonRetryableJobError, RetryableJobError

logger = logging.getLogger(__name__)


class ClaimCheckProcessor:
    """Executes the end-to-end Claim-Check processing lifecycle for a single ClaimCheckEnvelope."""

    def __init__(
        self,
        *,
        object_store: ObjectStoreClient,
        session_manager: DatabaseSessionManager,
        mapper_service: FhirMapperService,
        mapper_timeout_seconds: float | None = None,
        claim_repo_factory: Callable[[AsyncSession], ClaimRepository] = SQLAlchemyClaimRepository,
        observation_repo_factory: Callable[[AsyncSession], ObservationRepository] = SQLAlchemyObservationRepository,
        dlq_repo_factory: Callable[[AsyncSession], DlqAuditRepository] = SQLAlchemyDlqAuditRepository,
    ) -> None:
        if mapper_timeout_seconds is not None and mapper_timeout_seconds <= 0:
            raise ValueError("'mapper_timeout_seconds' must be > 0 when specified.")
        self._object_store = object_store
        self._session_manager = session_manager
        self._mapper_service = mapper_service
        self._mapper_timeout_seconds = mapper_timeout_seconds
        self._claim_repo_factory = claim_repo_factory
        self._observation_repo_factory = observation_repo_factory
        self._dlq_repo_factory = dlq_repo_factory

    async def handle(self, envelope: ClaimCheckEnvelope) -> None:
        """Process one ClaimCheckEnvelope; designed to plug directly into TelemetryWorkerPool."""
        attempt_count = await self._acquire_claim(envelope)
        if attempt_count is None:
            # Claim is already terminal (COMPLETED or DLQ_FAILED) -> idempotent no-op.
            return

        # Step 2: Fetch raw bytes and verify SHA-256 BEFORE parsing any JSON.
        try:
            raw_bytes = await self._object_store.get_object(
                envelope.object_uri,
                expected_sha256=envelope.sha256_checksum,
            )
        except IntegrityVerificationError:
            await self._fail_permanent(
                envelope,
                attempt_count=attempt_count,
                error_code="SHA256_INTEGRITY_MISMATCH",
                failure_stage="CHECKSUM_VERIFICATION",
            )
        except ObjectNotFoundError:
            await self._fail_permanent(
                envelope,
                attempt_count=attempt_count,
                error_code="OBJECT_NOT_FOUND",
                failure_stage="OBJECT_FETCH",
            )
        except EncryptionPolicyError:
            await self._fail_permanent(
                envelope,
                attempt_count=attempt_count,
                error_code="ENCRYPTION_POLICY_VIOLATION",
                failure_stage="OBJECT_FETCH",
            )
        except (TimeoutError, ObjectStoreError):
            await self._fail_retryable(
                envelope,
                attempt_count=attempt_count,
                error_code="OBJECT_STORE_TRANSIENT_ERROR",
            )

        # Step 3: Normalize & map raw payload to HL7 FHIR R4 Observation records.
        try:
            if self._mapper_timeout_seconds is not None:
                observations = await asyncio.wait_for(
                    self._mapper_service.map_payload(
                        envelope,
                        raw_bytes,
                        timeout_seconds=self._mapper_timeout_seconds,
                    ),
                    timeout=self._mapper_timeout_seconds,
                )
            else:
                observations = await self._mapper_service.map_payload(envelope, raw_bytes)
        except PayloadParseError:
            await self._fail_permanent(
                envelope,
                attempt_count=attempt_count,
                error_code="PAYLOAD_PARSE_ERROR",
                failure_stage="PAYLOAD_PARSING",
            )
        except SchemaMappingError:
            await self._fail_permanent(
                envelope,
                attempt_count=attempt_count,
                error_code="SCHEMA_MAPPING_ERROR",
                failure_stage="FHIR_MAPPING",
            )
        except (MapperTimeoutError, TimeoutError):
            await self._fail_retryable(
                envelope,
                attempt_count=attempt_count,
                error_code="MAPPER_TIMEOUT",
            )
        except Exception:
            await self._fail_retryable(
                envelope,
                attempt_count=attempt_count,
                error_code="MAPPER_TRANSIENT_ERROR",
            )

        # Step 4: Persist observations and transition claim -> COMPLETED in a single transaction.
        try:
            async with self._session_manager.transaction() as session:
                obs_repo = self._observation_repo_factory(session)
                claim_repo = self._claim_repo_factory(session)
                await obs_repo.insert_observations(observations)
                await claim_repo.transition_status(
                    envelope.claim_id,
                    envelope.tenant_id,
                    expected_statuses=(ClaimStatus.PROCESSING,),
                    target_status=ClaimStatus.COMPLETED,
                )
        except InvalidStatusTransitionError:
            if await self._is_claim_completed(envelope):
                return
            await self._fail_retryable(
                envelope,
                attempt_count=attempt_count,
                error_code="DB_COMPLETION_CONFLICT",
            )
        except (RepositoryError, TimeoutError):
            await self._fail_retryable(
                envelope,
                attempt_count=attempt_count,
                error_code="DB_PERSISTENCE_ERROR",
            )

        logger.info(
            "claim_processing_completed",
            extra={
                "claim_id": str(envelope.claim_id),
                "tenant_id": envelope.tenant_id,
                "correlation_id": envelope.correlation_id,
                "attempt_count": attempt_count,
                "observation_count": len(observations),
            },
        )

    async def _acquire_claim(self, envelope: ClaimCheckEnvelope) -> int | None:
        """Atomically transition PENDING|FAILED_RETRYABLE -> PROCESSING, or return None if terminal."""
        try:
            async with self._session_manager.transaction() as session:
                claim_repo = self._claim_repo_factory(session)
                try:
                    claim = await claim_repo.transition_status(
                        envelope.claim_id,
                        envelope.tenant_id,
                        expected_statuses=(ClaimStatus.PENDING, ClaimStatus.FAILED_RETRYABLE),
                        target_status=ClaimStatus.PROCESSING,
                        increment_attempt=True,
                    )
                    return claim.attempt_count
                except InvalidStatusTransitionError:
                    current = await claim_repo.get_by_id(envelope.claim_id, envelope.tenant_id)
                    if current is not None and current.status in {
                        ClaimStatus.COMPLETED,
                        ClaimStatus.DLQ_FAILED,
                    }:
                        logger.info(
                            "claim_already_terminal_noop",
                            extra={
                                "claim_id": str(envelope.claim_id),
                                "tenant_id": envelope.tenant_id,
                                "correlation_id": envelope.correlation_id,
                                "status": current.status.value,
                            },
                        )
                        return None
                    if current is not None and current.status is ClaimStatus.PROCESSING:
                        raise RetryableJobError("CLAIM_ALREADY_PROCESSING") from None
                    raise NonRetryableJobError("INVALID_CLAIM_STATE") from None
                except ClaimNotFoundError:
                    raise NonRetryableJobError("CLAIM_NOT_FOUND") from None
        except (RetryableJobError, NonRetryableJobError):
            raise
        except (RepositoryError, TimeoutError):
            raise RetryableJobError("DB_CLAIM_ACQUIRE_ERROR") from None

    async def _is_claim_completed(self, envelope: ClaimCheckEnvelope) -> bool:
        try:
            async with self._session_manager.session() as session:
                claim_repo = self._claim_repo_factory(session)
                current = await claim_repo.get_by_id(envelope.claim_id, envelope.tenant_id)
                return current is not None and current.status is ClaimStatus.COMPLETED
        except RepositoryError:
            return False

    async def _fail_permanent(
        self,
        envelope: ClaimCheckEnvelope,
        *,
        attempt_count: int,
        error_code: str,
        failure_stage: str,
    ) -> NoReturn:
        try:
            async with self._session_manager.transaction() as session:
                claim_repo = self._claim_repo_factory(session)
                dlq_repo = self._dlq_repo_factory(session)
                await claim_repo.transition_status(
                    envelope.claim_id,
                    envelope.tenant_id,
                    expected_statuses=(ClaimStatus.PROCESSING,),
                    target_status=ClaimStatus.DLQ_FAILED,
                    error_code=error_code,
                )
                await dlq_repo.record_failure(
                    envelope.claim_id,
                    envelope.tenant_id,
                    error_code=error_code,
                    attempt_count=attempt_count,
                    failure_stage=failure_stage,
                    terminal_status=ClaimStatus.DLQ_FAILED,
                )
        except RepositoryError:
            # If recording terminal state temporarily fails due to DB issues, retry so audit isn't lost.
            raise RetryableJobError("DB_DLQ_RECORD_ERROR") from None

        logger.warning(
            "claim_processing_dlq_failed",
            extra={
                "claim_id": str(envelope.claim_id),
                "tenant_id": envelope.tenant_id,
                "correlation_id": envelope.correlation_id,
                "attempt_count": attempt_count,
                "failure_stage": failure_stage,
                "error_code": error_code,
            },
        )
        raise NonRetryableJobError(error_code)

    async def _fail_retryable(
        self,
        envelope: ClaimCheckEnvelope,
        *,
        attempt_count: int,
        error_code: str,
    ) -> NoReturn:
        try:
            async with self._session_manager.transaction() as session:
                claim_repo = self._claim_repo_factory(session)
                await claim_repo.transition_status(
                    envelope.claim_id,
                    envelope.tenant_id,
                    expected_statuses=(ClaimStatus.PROCESSING,),
                    target_status=ClaimStatus.FAILED_RETRYABLE,
                    error_code=error_code,
                )
        except RepositoryError:
            logger.warning(
                "claim_retryable_status_update_failed",
                extra={
                    "claim_id": str(envelope.claim_id),
                    "tenant_id": envelope.tenant_id,
                    "correlation_id": envelope.correlation_id,
                    "error_code": error_code,
                },
            )

        logger.warning(
            "claim_processing_failed_retryable",
            extra={
                "claim_id": str(envelope.claim_id),
                "tenant_id": envelope.tenant_id,
                "correlation_id": envelope.correlation_id,
                "attempt_count": attempt_count,
                "error_code": error_code,
            },
        )
        raise RetryableJobError(error_code)
