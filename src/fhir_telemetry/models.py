"""SQLAlchemy 2.0 ORM models for the fixed clinical telemetry schema.

Fixed tables only:
- telemetry_claims
- fhir_observations
- telemetry_dlq_audit
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    JSON,
    CheckConstraint,
    DateTime,
    Enum as SAEnum,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    UniqueConstraint,
    Uuid,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

from fhir_telemetry.contracts import ClaimStatus


class Base(DeclarativeBase):
    """Declarative base for all FHIR telemetry pipeline ORM models."""


CLAIM_STATUS_ENUM = SAEnum(
    ClaimStatus,
    name="claim_status",
    native_enum=True,
    values_callable=lambda enum_cls: [member.value for member in enum_cls],
)


class TelemetryClaim(Base):
    """Claim-Check ledger table storing metadata and SHA-256 pointers to raw payloads."""

    __tablename__ = "telemetry_claims"
    __table_args__ = (
        UniqueConstraint(
            "tenant_id",
            "idempotency_key",
            name="uq_telemetry_claims_tenant_idempotency_key",
        ),
        CheckConstraint(
            "attempt_count >= 0",
            name="ck_telemetry_claims_attempt_count_non_negative",
        ),
        Index("ix_telemetry_claims_status_updated_at", "status", "updated_at"),
        Index(
            "ix_telemetry_claims_tenant_status_created_at",
            "tenant_id",
            "status",
            "created_at",
        ),
        Index("ix_telemetry_claims_correlation_id", "correlation_id"),
    )

    claim_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(512), nullable=False)
    object_uri: Mapped[str] = mapped_column(String(1024), nullable=False)
    sha256_checksum: Mapped[str] = mapped_column(String(64), nullable=False)
    resource_type: Mapped[str] = mapped_column(String(64), nullable=False)
    schema_version: Mapped[str] = mapped_column(String(32), nullable=False)
    correlation_id: Mapped[str] = mapped_column(String(128), nullable=False)
    attempt_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
    )
    status: Mapped[ClaimStatus] = mapped_column(
        CLAIM_STATUS_ENUM,
        nullable=False,
        default=ClaimStatus.PENDING,
        server_default=ClaimStatus.PENDING.value,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    observations: Mapped[list[FhirObservation]] = relationship(
        back_populates="claim",
        cascade="save-update, merge",
    )
    dlq_audits: Mapped[list[TelemetryDlqAudit]] = relationship(
        back_populates="claim",
        cascade="save-update, merge",
    )

    def __repr__(self) -> str:
        return (
            f"TelemetryClaim(claim_id={self.claim_id!r}, tenant_id={self.tenant_id!r}, "
            f"status={self.status!r}, attempt_count={self.attempt_count!r})"
        )


class FhirObservation(Base):
    """Normalized HL7 FHIR R4 Observation persistence table linked to its originating claim."""

    __tablename__ = "fhir_observations"
    __table_args__ = (
        UniqueConstraint(
            "tenant_id",
            "fhir_resource_id",
            "fhir_version_id",
            name="uq_fhir_observations_tenant_resource_version",
        ),
        Index("ix_fhir_observations_claim_id", "claim_id"),
        Index(
            "ix_fhir_observations_tenant_subject_effective",
            "tenant_id",
            "subject_ref",
            "effective_at",
        ),
        Index(
            "ix_fhir_observations_tenant_code_effective",
            "tenant_id",
            "code",
            "effective_at",
        ),
    )

    observation_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    claim_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("telemetry_claims.claim_id", ondelete="RESTRICT"),
        nullable=False,
    )
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    fhir_resource_id: Mapped[str] = mapped_column(String(128), nullable=False)
    fhir_version_id: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    code_system: Mapped[str] = mapped_column(String(256), nullable=False)
    code: Mapped[str] = mapped_column(String(64), nullable=False)
    display: Mapped[str | None] = mapped_column(String(256), nullable=True)
    subject_ref: Mapped[str] = mapped_column(String(256), nullable=False)
    device_ref: Mapped[str] = mapped_column(String(256), nullable=False)
    value_quantity: Mapped[float] = mapped_column(Float, nullable=False)
    value_unit: Mapped[str] = mapped_column(String(64), nullable=False)
    effective_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    fhir_payload: Mapped[dict[str, Any]] = mapped_column(
        JSON().with_variant(JSONB, "postgresql"),
        nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )

    claim: Mapped[TelemetryClaim] = relationship(back_populates="observations")

    def __repr__(self) -> str:
        return (
            f"FhirObservation(observation_id={self.observation_id!r}, claim_id={self.claim_id!r}, "
            f"tenant_id={self.tenant_id!r}, fhir_resource_id={self.fhir_resource_id!r}, code={self.code!r})"
        )


class TelemetryDlqAudit(Base):
    """Dead-letter audit trail for failed claims (sanitized metadata only; never raw FHIR JSON or PHI)."""

    __tablename__ = "telemetry_dlq_audit"
    __table_args__ = (
        CheckConstraint(
            "attempt_count >= 0",
            name="ck_telemetry_dlq_audit_attempt_count_non_negative",
        ),
        Index("ix_telemetry_dlq_audit_claim_failed_at", "claim_id", "failed_at"),
        Index(
            "ix_telemetry_dlq_audit_tenant_stage_failed_at",
            "tenant_id",
            "failure_stage",
            "failed_at",
        ),
        Index("ix_telemetry_dlq_audit_correlation_id", "correlation_id"),
    )

    audit_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    claim_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("telemetry_claims.claim_id", ondelete="RESTRICT"),
        nullable=False,
    )
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(512), nullable=False)
    correlation_id: Mapped[str] = mapped_column(String(128), nullable=False)
    failure_stage: Mapped[str] = mapped_column(String(64), nullable=False)
    error_code: Mapped[str] = mapped_column(String(64), nullable=False)
    error_summary: Mapped[str] = mapped_column(String(512), nullable=False)
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False)
    terminal_status: Mapped[ClaimStatus] = mapped_column(
        CLAIM_STATUS_ENUM,
        nullable=False,
        default=ClaimStatus.DLQ_FAILED,
        server_default=ClaimStatus.DLQ_FAILED.value,
    )
    failed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )

    claim: Mapped[TelemetryClaim] = relationship(back_populates="dlq_audits")

    def __repr__(self) -> str:
        return (
            f"TelemetryDlqAudit(audit_id={self.audit_id!r}, claim_id={self.claim_id!r}, "
            f"failure_stage={self.failure_stage!r}, error_code={self.error_code!r}, "
            f"terminal_status={self.terminal_status!r})"
        )
