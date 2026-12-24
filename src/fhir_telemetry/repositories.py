"""Async SQLAlchemy 2.0 repositories for telemetry_claims, fhir_observations, and telemetry_dlq_audit.

Strict contract enforcement:
- Operates exclusively on the 3 fixed ORM tables from fhir_telemetry.models.
- Enforces the 5 fixed ClaimStatus enum states and valid compare-and-set transitions.
- Enforces tenant isolation on all reads, status transitions, and DLQ audit writes.
- Never includes raw FHIR JSON, bound SQL parameters, or PHI in exception strings.
"""

from __future__ import annotations

import re
from collections.abc import Collection, Sequence
from datetime import datetime, timezone
from typing import Any, Final, Protocol, runtime_checkable
from uuid import UUID, uuid4

from sqlalchemy import select, update
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from fhir_telemetry.contracts import ClaimCheckEnvelope, ClaimStatus
from fhir_telemetry.models import FhirObservation, TelemetryClaim, TelemetryDlqAudit

_ERROR_CODE_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Z0-9][A-Z0-9_.-]{0,63}$")
_MAX_ERROR_SUMMARY_LEN: Final[int] = 512

ALLOWED_STATUS_TRANSITIONS: Final[dict[ClaimStatus, frozenset[ClaimStatus]]] = {
    ClaimStatus.PENDING: frozenset(
        {ClaimStatus.PROCESSING, ClaimStatus.FAILED_RETRYABLE, ClaimStatus.DLQ_FAILED}
    ),
    ClaimStatus.PROCESSING: frozenset(
        {ClaimStatus.COMPLETED, ClaimStatus.FAILED_RETRYABLE, ClaimStatus.DLQ_FAILED}
    ),
    ClaimStatus.FAILED_RETRYABLE: frozenset(
        {ClaimStatus.PROCESSING, ClaimStatus.DLQ_FAILED}
    ),
    ClaimStatus.COMPLETED: frozenset(),
    ClaimStatus.DLQ_FAILED: frozenset(),
}


class RepositoryError(Exception):
    """Base repository persistence error. Never exposes raw SQL parameters, FHIR JSON, or PHI."""


class ClaimNotFoundError(RepositoryError):
    """Raised when a claim does not exist for the requested tenant."""


class InvalidStatusTransitionError(RepositoryError):
    """Raised when an atomic compare-and-set claim status transition is rejected."""


def _validate_error_code(value: str, field_name: str = "error_code") -> str:
    """Validate a sanitized machine-readable code without echoing untrusted values."""
    if not isinstance(value, str) or not _ERROR_CODE_RE.match(value):
        raise ValueError(
            f"'{field_name}' must be a sanitized uppercase machine code (A-Z, 0-9, '_', '.', '-', max 64 chars)."
        )
    return value


def _validate_error_summary(value: str) -> str:
    """Validate that an audit error summary is bounded and free of raw JSON payloads."""
    if (
        not isinstance(value, str)
        or not value.strip()
        or len(value) > _MAX_ERROR_SUMMARY_LEN
        or "{" in value
        or "}" in value
        or any(ord(ch) < 32 for ch in value)
    ):
        raise ValueError(
            "'error_summary' must be a non-empty sanitized string without JSON braces or control characters."
        )
    return value.strip()


def _build_insert_on_conflict_do_nothing(
    *,
    dialect_name: str,
    model_cls: type[TelemetryClaim] | type[FhirObservation],
    values: dict[str, Any] | list[dict[str, Any]],
    index_elements: tuple[str, ...],
) -> Any:
    """Build a dialect-native INSERT ... ON CONFLICT (...) DO NOTHING statement."""
    if dialect_name == "postgresql":
        return (
            postgresql.insert(model_cls)
            .values(values)
            .on_conflict_do_nothing(index_elements=list(index_elements))
        )
    if dialect_name == "sqlite":
        return (
            sqlite.insert(model_cls)
            .values(values)
            .on_conflict_do_nothing(index_elements=list(index_elements))
        )
    raise RepositoryError(f"Unsupported SQL dialect '{dialect_name}' for ON CONFLICT DO NOTHING.")


@runtime_checkable
class ClaimRepository(Protocol):
    """Async repository contract for telemetry_claims."""

    async def create_claim(
        self,
        envelope: ClaimCheckEnvelope | None = None,
        *,
        claim_id: UUID | None = None,
        tenant_id: str | None = None,
        idempotency_key: str | None = None,
        object_uri: str | None = None,
        sha256_checksum: str | None = None,
        resource_type: str | None = None,
        schema_version: str | None = None,
        correlation_id: str | None = None,
        attempt_count: int = 0,
        status: ClaimStatus = ClaimStatus.PENDING,
        created_at: datetime | None = None,
        updated_at: datetime | None = None,
    ) -> tuple[TelemetryClaim, bool]:
        """Idempotently insert a claim using ON CONFLICT (tenant_id, idempotency_key) DO NOTHING."""
        ...

    async def get_by_id(self, claim_id: UUID, tenant_id: str) -> TelemetryClaim | None:
        """Fetch a claim scoped strictly to tenant_id."""
        ...

    async def get_by_idempotency_key(
        self,
        tenant_id: str,
        idempotency_key: str,
    ) -> TelemetryClaim | None:
        """Fetch a claim by its deterministic (tenant_id, idempotency_key) natural key."""
        ...

    async def transition_status(
        self,
        claim_id: UUID,
        tenant_id: str,
        expected_statuses: Collection[ClaimStatus],
        target_status: ClaimStatus,
        *,
        increment_attempt: bool = False,
        error_code: str | None = None,
    ) -> TelemetryClaim:
        """Atomically transition claim status via compare-and-set; reject invalid transitions."""
        ...

    async def list_dlq_claims(
        self,
        tenant_id: str,
        *,
        claim_ids: Sequence[UUID] | None = None,
        error_code: str | None = None,
        limit: int = 100,
    ) -> list[TelemetryClaim]:
        """List tenant-scoped DLQ_FAILED claims eligible for inspection or operator replay."""
        ...

    async def reopen_for_replay(
        self,
        claim_id: UUID,
        tenant_id: str,
    ) -> TelemetryClaim:
        """Explicit operator replay transition: atomically reopen DLQ_FAILED -> FAILED_RETRYABLE."""
        ...


@runtime_checkable
class ObservationRepository(Protocol):
    """Async repository contract for fhir_observations."""

    async def insert_observations(self, observations: Sequence[FhirObservation]) -> int:
        """Bulk idempotently insert FHIR observations inside a single transaction."""
        ...

    async def get_by_claim_id(self, claim_id: UUID, tenant_id: str) -> list[FhirObservation]:
        """Fetch normalized FHIR observations associated with a claim for a specific tenant."""
        ...


@runtime_checkable
class DlqAuditRepository(Protocol):
    """Async repository contract for telemetry_dlq_audit."""

    async def record_failure(
        self,
        claim_id: UUID,
        tenant_id: str,
        error_code: str,
        attempt_count: int,
        *,
        failure_stage: str = "PROCESSING",
        error_summary: str | None = None,
        terminal_status: ClaimStatus = ClaimStatus.DLQ_FAILED,
    ) -> TelemetryDlqAudit:
        """Append a sanitized failure audit entry for a tenant-owned claim."""
        ...

    async def get_by_claim_id(self, claim_id: UUID, tenant_id: str) -> list[TelemetryDlqAudit]:
        """Fetch DLQ audit records for a tenant-owned claim."""
        ...


class SQLAlchemyClaimRepository:
    """SQLAlchemy 2.0 async repository implementation for telemetry_claims."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create_claim(
        self,
        envelope: ClaimCheckEnvelope | None = None,
        *,
        claim_id: UUID | None = None,
        tenant_id: str | None = None,
        idempotency_key: str | None = None,
        object_uri: str | None = None,
        sha256_checksum: str | None = None,
        resource_type: str | None = None,
        schema_version: str | None = None,
        correlation_id: str | None = None,
        attempt_count: int = 0,
        status: ClaimStatus = ClaimStatus.PENDING,
        created_at: datetime | None = None,
        updated_at: datetime | None = None,
    ) -> tuple[TelemetryClaim, bool]:
        if envelope is None:
            now = datetime.now(timezone.utc)
            created_ts = created_at or now
            updated_ts = updated_at or created_ts
            envelope = ClaimCheckEnvelope(
                claim_id=claim_id or uuid4(),
                tenant_id=tenant_id or "",
                idempotency_key=idempotency_key or "",
                object_uri=object_uri or "",
                sha256_checksum=sha256_checksum or "",
                resource_type=resource_type or "",
                schema_version=schema_version or "",
                correlation_id=correlation_id or "",
                attempt_count=attempt_count,
                status=status,
                created_at=created_ts,
                updated_at=updated_ts,
            )

        row_values: dict[str, Any] = {
            "claim_id": envelope.claim_id,
            "tenant_id": envelope.tenant_id,
            "idempotency_key": envelope.idempotency_key,
            "object_uri": envelope.object_uri,
            "sha256_checksum": envelope.sha256_checksum,
            "resource_type": envelope.resource_type,
            "schema_version": envelope.schema_version,
            "correlation_id": envelope.correlation_id,
            "attempt_count": envelope.attempt_count,
            "status": envelope.status,
            "created_at": envelope.created_at,
            "updated_at": envelope.updated_at,
        }

        try:
            conn = await self._session.connection()
            stmt = _build_insert_on_conflict_do_nothing(
                dialect_name=conn.dialect.name,
                model_cls=TelemetryClaim,
                values=row_values,
                index_elements=("tenant_id", "idempotency_key"),
            ).returning(TelemetryClaim)

            result = await self._session.execute(
                stmt,
                execution_options={"populate_existing": True},
            )
            inserted = result.scalar_one_or_none()
            if inserted is not None:
                return inserted, True

            existing = await self.get_by_idempotency_key(
                envelope.tenant_id,
                envelope.idempotency_key,
            )
            if existing is None:
                raise RepositoryError(
                    "Idempotent claim insert conflicted, but existing claim could not be retrieved."
                )
            return existing, False
        except RepositoryError:
            raise
        except SQLAlchemyError:
            raise RepositoryError(
                "Database error occurred while creating telemetry claim."
            ) from None

    async def get_by_id(self, claim_id: UUID, tenant_id: str) -> TelemetryClaim | None:
        stmt = select(TelemetryClaim).where(
            TelemetryClaim.claim_id == claim_id,
            TelemetryClaim.tenant_id == tenant_id,
        )
        try:
            result = await self._session.execute(stmt)
            return result.scalar_one_or_none()
        except SQLAlchemyError:
            raise RepositoryError(
                f"Database error occurred while retrieving claim '{claim_id}'."
            ) from None

    async def get_by_idempotency_key(
        self,
        tenant_id: str,
        idempotency_key: str,
    ) -> TelemetryClaim | None:
        stmt = select(TelemetryClaim).where(
            TelemetryClaim.tenant_id == tenant_id,
            TelemetryClaim.idempotency_key == idempotency_key,
        )
        try:
            result = await self._session.execute(stmt)
            return result.scalar_one_or_none()
        except SQLAlchemyError:
            raise RepositoryError(
                "Database error occurred while retrieving claim by idempotency key."
            ) from None

    async def transition_status(
        self,
        claim_id: UUID,
        tenant_id: str,
        expected_statuses: Collection[ClaimStatus],
        target_status: ClaimStatus,
        *,
        increment_attempt: bool = False,
        error_code: str | None = None,
    ) -> TelemetryClaim:
        if not isinstance(target_status, ClaimStatus):
            raise InvalidStatusTransitionError("Target status must be a valid ClaimStatus enum value.")

        expected_list = tuple(expected_statuses)
        if not expected_list or not all(isinstance(s, ClaimStatus) for s in expected_list):
            raise InvalidStatusTransitionError("Expected statuses must contain valid ClaimStatus enum values.")

        if error_code is not None:
            _validate_error_code(error_code, "error_code")

        valid_expected = tuple(
            status
            for status in expected_list
            if target_status in ALLOWED_STATUS_TRANSITIONS[status]
        )

        if not valid_expected:
            existing = await self.get_by_id(claim_id, tenant_id)
            if existing is None:
                raise ClaimNotFoundError(f"Claim '{claim_id}' was not found for tenant.")
            raise InvalidStatusTransitionError(
                f"Transition from {existing.status.value} to {target_status.value} is not permitted for claim '{claim_id}'."
            )

        update_values: dict[str, Any] = {
            "status": target_status,
            "updated_at": datetime.now(timezone.utc),
        }
        if increment_attempt:
            update_values["attempt_count"] = TelemetryClaim.attempt_count + 1

        stmt = (
            update(TelemetryClaim)
            .where(
                TelemetryClaim.claim_id == claim_id,
                TelemetryClaim.tenant_id == tenant_id,
                TelemetryClaim.status.in_(valid_expected),
            )
            .values(**update_values)
            .returning(TelemetryClaim)
        )

        try:
            result = await self._session.execute(
                stmt,
                execution_options={"populate_existing": True},
            )
            updated = result.scalar_one_or_none()
        except SQLAlchemyError:
            raise RepositoryError(
                f"Database error occurred while transitioning claim '{claim_id}'."
            ) from None

        if updated is not None:
            return updated

        existing = await self.get_by_id(claim_id, tenant_id)
        if existing is None:
            raise ClaimNotFoundError(f"Claim '{claim_id}' was not found for tenant.")

        raise InvalidStatusTransitionError(
            f"Atomic status transition rejected for claim '{claim_id}': "
            f"current status is {existing.status.value}, target status is {target_status.value}."
        )

    async def list_dlq_claims(
        self,
        tenant_id: str,
        *,
        claim_ids: Sequence[UUID] | None = None,
        error_code: str | None = None,
        limit: int = 100,
    ) -> list[TelemetryClaim]:
        if limit < 1:
            raise ValueError("'limit' must be >= 1.")

        stmt = select(TelemetryClaim).where(
            TelemetryClaim.tenant_id == tenant_id,
            TelemetryClaim.status == ClaimStatus.DLQ_FAILED,
        )

        if claim_ids is not None:
            id_list = list(claim_ids)
            if not id_list:
                return []
            stmt = stmt.where(TelemetryClaim.claim_id.in_(id_list))

        if error_code is not None:
            validated_code = _validate_error_code(error_code, "error_code")
            audit_exists = (
                select(TelemetryDlqAudit.audit_id)
                .where(
                    TelemetryDlqAudit.claim_id == TelemetryClaim.claim_id,
                    TelemetryDlqAudit.tenant_id == tenant_id,
                    TelemetryDlqAudit.error_code == validated_code,
                )
                .exists()
            )
            stmt = stmt.where(audit_exists)

        stmt = stmt.order_by(
            TelemetryClaim.updated_at.asc(),
            TelemetryClaim.claim_id.asc(),
        ).limit(limit)

        try:
            result = await self._session.execute(stmt)
            return list(result.scalars().all())
        except SQLAlchemyError:
            raise RepositoryError(
                "Database error occurred while listing DLQ claims for replay."
            ) from None

    async def reopen_for_replay(
        self,
        claim_id: UUID,
        tenant_id: str,
    ) -> TelemetryClaim:
        """Explicit operator-only replay transition: DLQ_FAILED -> FAILED_RETRYABLE.

        Normal transition_status() keeps DLQ_FAILED strictly terminal; only explicit replay
        workflows invoke this atomic compare-and-set method.
        """
        stmt = (
            update(TelemetryClaim)
            .where(
                TelemetryClaim.claim_id == claim_id,
                TelemetryClaim.tenant_id == tenant_id,
                TelemetryClaim.status == ClaimStatus.DLQ_FAILED,
            )
            .values(
                status=ClaimStatus.FAILED_RETRYABLE,
                updated_at=datetime.now(timezone.utc),
            )
            .returning(TelemetryClaim)
        )

        try:
            result = await self._session.execute(
                stmt,
                execution_options={"populate_existing": True},
            )
            updated = result.scalar_one_or_none()
        except SQLAlchemyError:
            raise RepositoryError(
                f"Database error occurred while reopening claim '{claim_id}' for replay."
            ) from None

        if updated is not None:
            return updated

        existing = await self.get_by_id(claim_id, tenant_id)
        if existing is None:
            raise ClaimNotFoundError(f"Claim '{claim_id}' was not found for tenant.")

        raise InvalidStatusTransitionError(
            f"Replay reopen rejected for claim '{claim_id}': "
            f"expected status DLQ_FAILED, found {existing.status.value}."
        )


class SQLAlchemyObservationRepository:
    """SQLAlchemy 2.0 async repository implementation for fhir_observations."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def insert_observations(self, observations: Sequence[FhirObservation]) -> int:
        if not observations:
            return 0

        now = datetime.now(timezone.utc)
        rows: list[dict[str, Any]] = [
            {
                "observation_id": obs.observation_id or uuid4(),
                "claim_id": obs.claim_id,
                "tenant_id": obs.tenant_id,
                "fhir_resource_id": obs.fhir_resource_id,
                "fhir_version_id": obs.fhir_version_id,
                "status": obs.status,
                "code_system": obs.code_system,
                "code": obs.code,
                "display": obs.display,
                "subject_ref": obs.subject_ref,
                "device_ref": obs.device_ref,
                "value_quantity": obs.value_quantity,
                "value_unit": obs.value_unit,
                "effective_at": obs.effective_at,
                "fhir_payload": obs.fhir_payload,
                "created_at": obs.created_at or now,
            }
            for obs in observations
        ]

        tx_ctx = self._session.begin_nested() if self._session.in_transaction() else self._session.begin()
        try:
            async with tx_ctx:
                conn = await self._session.connection()
                stmt = _build_insert_on_conflict_do_nothing(
                    dialect_name=conn.dialect.name,
                    model_cls=FhirObservation,
                    values=rows,
                    index_elements=("tenant_id", "fhir_resource_id", "fhir_version_id"),
                ).returning(FhirObservation.observation_id)
                result = await self._session.execute(stmt)
                return len(result.scalars().all())
        except RepositoryError:
            raise
        except SQLAlchemyError:
            raise RepositoryError(
                "Database error occurred while persisting FHIR observations."
            ) from None

    async def get_by_claim_id(
        self,
        claim_id: UUID,
        tenant_id: str,
    ) -> list[FhirObservation]:
        stmt = (
            select(FhirObservation)
            .where(
                FhirObservation.claim_id == claim_id,
                FhirObservation.tenant_id == tenant_id,
            )
            .order_by(FhirObservation.effective_at.asc(), FhirObservation.observation_id.asc())
        )
        try:
            result = await self._session.execute(stmt)
            return list(result.scalars().all())
        except SQLAlchemyError:
            raise RepositoryError(
                f"Database error occurred while retrieving observations for claim '{claim_id}'."
            ) from None


class SQLAlchemyDlqAuditRepository:
    """SQLAlchemy 2.0 async repository implementation for telemetry_dlq_audit."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def record_failure(
        self,
        claim_id: UUID,
        tenant_id: str,
        error_code: str,
        attempt_count: int,
        *,
        failure_stage: str = "PROCESSING",
        error_summary: str | None = None,
        terminal_status: ClaimStatus = ClaimStatus.DLQ_FAILED,
    ) -> TelemetryDlqAudit:
        validated_error_code = _validate_error_code(error_code, "error_code")
        validated_stage = _validate_error_code(failure_stage, "failure_stage")
        if attempt_count < 0:
            raise ValueError("'attempt_count' must be non-negative.")
        if terminal_status not in {ClaimStatus.DLQ_FAILED, ClaimStatus.FAILED_RETRYABLE}:
            raise ValueError("'terminal_status' must be DLQ_FAILED or FAILED_RETRYABLE.")

        sanitized_summary = _validate_error_summary(
            error_summary
            if error_summary is not None
            else f"Claim failure recorded at stage {validated_stage} with code {validated_error_code}."
        )

        claim_stmt = select(
            TelemetryClaim.idempotency_key,
            TelemetryClaim.correlation_id,
        ).where(
            TelemetryClaim.claim_id == claim_id,
            TelemetryClaim.tenant_id == tenant_id,
        )

        try:
            claim_row = (await self._session.execute(claim_stmt)).one_or_none()
            if claim_row is None:
                raise ClaimNotFoundError(f"Claim '{claim_id}' was not found for tenant.")

            audit_entry = TelemetryDlqAudit(
                audit_id=uuid4(),
                claim_id=claim_id,
                tenant_id=tenant_id,
                idempotency_key=claim_row.idempotency_key,
                correlation_id=claim_row.correlation_id,
                failure_stage=validated_stage,
                error_code=validated_error_code,
                error_summary=sanitized_summary,
                attempt_count=attempt_count,
                terminal_status=terminal_status,
                failed_at=datetime.now(timezone.utc),
            )
            self._session.add(audit_entry)
            await self._session.flush()
            return audit_entry
        except RepositoryError:
            raise
        except SQLAlchemyError:
            raise RepositoryError(
                f"Database error occurred while recording DLQ audit for claim '{claim_id}'."
            ) from None

    async def get_by_claim_id(
        self,
        claim_id: UUID,
        tenant_id: str,
    ) -> list[TelemetryDlqAudit]:
        stmt = (
            select(TelemetryDlqAudit)
            .where(
                TelemetryDlqAudit.claim_id == claim_id,
                TelemetryDlqAudit.tenant_id == tenant_id,
            )
            .order_by(TelemetryDlqAudit.failed_at.asc(), TelemetryDlqAudit.audit_id.asc())
        )
        try:
            result = await self._session.execute(stmt)
            return list(result.scalars().all())
        except SQLAlchemyError:
            raise RepositoryError(
                f"Database error occurred while retrieving DLQ audits for claim '{claim_id}'."
            ) from None
