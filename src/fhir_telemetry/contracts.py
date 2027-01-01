"""Shared Pydantic v2 contracts, status enum, and deterministic idempotency helpers.

Anti-Hallucination & PHI Safety rules enforced here:
- Fixed ClaimStatus enum with exactly 5 lifecycle states.
- Deterministic idempotency key format: {tenant_id}:{resource_type}:{resource_id}:{version_id}.
- All contract models use ConfigDict(frozen=True, extra="forbid").
- Validation errors never echo PHI or raw payload content.
"""

from __future__ import annotations

import re
from datetime import datetime
from enum import Enum
from typing import Final, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

MAX_TELEMETRY_PAYLOAD_BYTES: Final[int] = 65_536
MAX_MEASUREMENTS_PER_INGEST: Final[int] = 100

_SHA256_HEX_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9a-f]{64}$")
_OBJECT_URI_RE: Final[re.Pattern[str]] = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*://\S+$")
_SCHEMA_VERSION_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$")


class ClaimStatus(str, Enum):
    """Fixed lifecycle states for clinical telemetry claims."""

    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    FAILED_RETRYABLE = "FAILED_RETRYABLE"
    DLQ_FAILED = "DLQ_FAILED"


def _validate_idempotency_segment(value: str, field_name: str) -> str:
    """Validate a single segment of a deterministic idempotency key without echoing values."""
    if not value or any(ch.isspace() or ord(ch) < 32 for ch in value) or ":" in value:
        raise ValueError(
            f"'{field_name}' must be non-empty and cannot contain ':', whitespace, or control characters."
        )
    return value


def _validate_non_blank_identifier(value: str, field_name: str) -> str:
    """Validate an identifier without echoing sensitive values in exception strings."""
    if not value or not value.strip() or value != value.strip() or any(ord(ch) < 32 for ch in value):
        raise ValueError(
            f"'{field_name}' must be a non-blank string without leading/trailing whitespace or control characters."
        )
    return value


def _validate_timezone_aware(value: datetime, field_name: str) -> datetime:
    """Ensure datetime fields carry explicit timezone information."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"'{field_name}' must be timezone-aware.")
    return value


def build_idempotency_key(
    tenant_id: str,
    resource_type: str,
    resource_id: str,
    version_id: str,
) -> str:
    """Construct the deterministic idempotency key: {tenant_id}:{resource_type}:{resource_id}:{version_id}."""
    t_id = _validate_idempotency_segment(tenant_id, "tenant_id")
    r_type = _validate_idempotency_segment(resource_type, "resource_type")
    r_id = _validate_idempotency_segment(resource_id, "resource_id")
    v_id = _validate_idempotency_segment(version_id, "version_id")
    return f"{t_id}:{r_type}:{r_id}:{v_id}"


class ClaimCheckEnvelope(BaseModel):
    """Immutable Claim-Check pointer envelope (contains metadata only; never raw FHIR JSON or PHI)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    claim_id: UUID
    tenant_id: str = Field(..., min_length=1, max_length=128)
    idempotency_key: str = Field(..., min_length=7, max_length=512)
    object_uri: str = Field(..., min_length=5, max_length=1024)
    sha256_checksum: str = Field(..., min_length=64, max_length=64)
    resource_type: str = Field(..., min_length=1, max_length=64)
    schema_version: str = Field(..., min_length=1, max_length=32)
    correlation_id: str = Field(..., min_length=1, max_length=128)
    attempt_count: int = Field(default=0, ge=0)
    status: ClaimStatus = ClaimStatus.PENDING
    created_at: datetime
    updated_at: datetime

    @field_validator("tenant_id")
    @classmethod
    def _check_tenant_id(cls, value: str) -> str:
        return _validate_idempotency_segment(value, "tenant_id")

    @field_validator("resource_type")
    @classmethod
    def _check_resource_type(cls, value: str) -> str:
        return _validate_idempotency_segment(value, "resource_type")

    @field_validator("object_uri")
    @classmethod
    def _check_object_uri(cls, value: str) -> str:
        if not _OBJECT_URI_RE.match(value):
            raise ValueError("'object_uri' must be a valid URI with an explicit scheme and no whitespace.")
        return value

    @field_validator("sha256_checksum")
    @classmethod
    def _check_sha256_checksum(cls, value: str) -> str:
        if not _SHA256_HEX_RE.match(value):
            raise ValueError("'sha256_checksum' must be a 64-character lowercase hexadecimal SHA-256 digest.")
        return value

    @field_validator("schema_version")
    @classmethod
    def _check_schema_version(cls, value: str) -> str:
        if not _SCHEMA_VERSION_RE.match(value):
            raise ValueError("'schema_version' must contain only alphanumeric, '.', '_', or '-' characters.")
        return value

    @field_validator("correlation_id")
    @classmethod
    def _check_correlation_id(cls, value: str) -> str:
        return _validate_non_blank_identifier(value, "correlation_id")

    @field_validator("created_at")
    @classmethod
    def _check_created_at(cls, value: datetime) -> datetime:
        return _validate_timezone_aware(value, "created_at")

    @field_validator("updated_at")
    @classmethod
    def _check_updated_at(cls, value: datetime) -> datetime:
        return _validate_timezone_aware(value, "updated_at")

    @model_validator(mode="after")
    def _validate_envelope_invariants(self) -> ClaimCheckEnvelope:
        if self.updated_at < self.created_at:
            raise ValueError("'updated_at' must be greater than or equal to 'created_at'.")

        parts = self.idempotency_key.split(":")
        if len(parts) != 4:
            raise ValueError(
                "'idempotency_key' must follow '{tenant_id}:{resource_type}:{resource_id}:{version_id}'."
            )
        for segment, name in zip(
            parts,
            ("tenant_id", "resource_type", "resource_id", "version_id"),
            strict=True,
        ):
            _validate_idempotency_segment(segment, f"idempotency_key.{name}")

        if parts[0] != self.tenant_id or parts[1] != self.resource_type:
            raise ValueError("'idempotency_key' prefix must match 'tenant_id' and 'resource_type'.")

        return self


class TelemetryMeasurement(BaseModel):
    """Single biomedical device measurement to be normalized to an HL7 FHIR R4 Observation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    code: str = Field(..., min_length=1, max_length=64)
    code_system: str = Field(default="http://loinc.org", min_length=1, max_length=256)
    display: str | None = Field(default=None, min_length=1, max_length=256)
    value: float = Field(..., allow_inf_nan=False)
    unit: str = Field(..., min_length=1, max_length=64)
    effective_at: datetime
    status: Literal["registered", "preliminary", "final", "amended"] = "final"

    @field_validator("code")
    @classmethod
    def _check_code(cls, value: str) -> str:
        return _validate_non_blank_identifier(value, "code")

    @field_validator("code_system")
    @classmethod
    def _check_code_system(cls, value: str) -> str:
        return _validate_non_blank_identifier(value, "code_system")

    @field_validator("display")
    @classmethod
    def _check_display(cls, value: str | None) -> str | None:
        if value is not None:
            return _validate_non_blank_identifier(value, "display")
        return value

    @field_validator("unit")
    @classmethod
    def _check_unit(cls, value: str) -> str:
        return _validate_non_blank_identifier(value, "unit")

    @field_validator("effective_at")
    @classmethod
    def _check_effective_at(cls, value: datetime) -> datetime:
        return _validate_timezone_aware(value, "effective_at")


class TelemetryIngestRequest(BaseModel):
    """Strict inbound clinical telemetry payload accepted at the ingestion boundary."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    tenant_id: str = Field(..., min_length=1, max_length=128)
    device_id: str = Field(..., min_length=1, max_length=128)
    patient_id: str = Field(..., min_length=1, max_length=128, repr=False)
    resource_type: str = Field(default="Observation", min_length=1, max_length=64)
    resource_id: str = Field(..., min_length=1, max_length=128)
    version_id: str = Field(default="1", min_length=1, max_length=64)
    schema_version: str = Field(default="1.0.0", min_length=1, max_length=32)
    recorded_at: datetime
    correlation_id: str | None = Field(default=None, min_length=1, max_length=128)
    encounter_id: str | None = Field(default=None, min_length=1, max_length=128)
    measurements: tuple[TelemetryMeasurement, ...] = Field(
        ...,
        min_length=1,
        max_length=MAX_MEASUREMENTS_PER_INGEST,
    )

    @field_validator("tenant_id")
    @classmethod
    def _check_tenant_id(cls, value: str) -> str:
        return _validate_idempotency_segment(value, "tenant_id")

    @field_validator("device_id")
    @classmethod
    def _check_device_id(cls, value: str) -> str:
        return _validate_non_blank_identifier(value, "device_id")

    @field_validator("patient_id")
    @classmethod
    def _check_patient_id(cls, value: str) -> str:
        return _validate_non_blank_identifier(value, "patient_id")

    @field_validator("resource_type")
    @classmethod
    def _check_resource_type(cls, value: str) -> str:
        return _validate_idempotency_segment(value, "resource_type")

    @field_validator("resource_id")
    @classmethod
    def _check_resource_id(cls, value: str) -> str:
        return _validate_idempotency_segment(value, "resource_id")

    @field_validator("version_id")
    @classmethod
    def _check_version_id(cls, value: str) -> str:
        return _validate_idempotency_segment(value, "version_id")

    @field_validator("schema_version")
    @classmethod
    def _check_schema_version(cls, value: str) -> str:
        if not _SCHEMA_VERSION_RE.match(value):
            raise ValueError("'schema_version' must contain only alphanumeric, '.', '_', or '-' characters.")
        return value

    @field_validator("recorded_at")
    @classmethod
    def _check_recorded_at(cls, value: datetime) -> datetime:
        return _validate_timezone_aware(value, "recorded_at")

    @field_validator("correlation_id")
    @classmethod
    def _check_correlation_id(cls, value: str | None) -> str | None:
        if value is not None:
            return _validate_non_blank_identifier(value, "correlation_id")
        return value

    @field_validator("encounter_id")
    @classmethod
    def _check_encounter_id(cls, value: str | None) -> str | None:
        if value is not None:
            return _validate_non_blank_identifier(value, "encounter_id")
        return value

    @model_validator(mode="after")
    def _check_payload_size_bounds(self) -> TelemetryIngestRequest:
        serialized_size = len(self.model_dump_json().encode("utf-8"))
        if serialized_size > MAX_TELEMETRY_PAYLOAD_BYTES:
            raise ValueError(
                f"Telemetry ingest payload exceeds maximum allowed size of {MAX_TELEMETRY_PAYLOAD_BYTES} bytes."
            )
        return self

    @property
    def idempotency_key(self) -> str:
        """Deterministic idempotency key derived from tenant, resource type, resource ID, and version."""
        return build_idempotency_key(
            tenant_id=self.tenant_id,
            resource_type=self.resource_type,
            resource_id=self.resource_id,
            version_id=self.version_id,
        )
