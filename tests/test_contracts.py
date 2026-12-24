"""Unit tests for shared Pydantic v2 contracts and fixed SQLAlchemy 2.0 schema."""

from __future__ import annotations

import hashlib
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy import UniqueConstraint
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from fhir_telemetry.contracts import (
    MAX_MEASUREMENTS_PER_INGEST,
    MAX_TELEMETRY_PAYLOAD_BYTES,
    ClaimCheckEnvelope,
    ClaimStatus,
    TelemetryIngestRequest,
    TelemetryMeasurement,
    build_idempotency_key,
)
from fhir_telemetry.models import (
    Base,
    FhirObservation,
    TelemetryClaim,
    TelemetryDlqAudit,
)

UTC = timezone.utc


def _sample_sha256() -> str:
    return hashlib.sha256(b'{"sample":"telemetry"}').hexdigest()


def _make_envelope(**overrides: object) -> ClaimCheckEnvelope:
    now = datetime(2026, 12, 24, 6, 0, 0, tzinfo=UTC)
    data: dict[str, object] = {
        "claim_id": uuid4(),
        "tenant_id": "hosp-alpha",
        "idempotency_key": "hosp-alpha:Observation:obs-001:1",
        "object_uri": "s3://telemetry-raw/hosp-alpha/obs-001.json",
        "sha256_checksum": _sample_sha256(),
        "resource_type": "Observation",
        "schema_version": "1.0.0",
        "correlation_id": str(uuid4()),
        "attempt_count": 0,
        "status": ClaimStatus.PENDING,
        "created_at": now,
        "updated_at": now,
    }
    data.update(overrides)
    return ClaimCheckEnvelope(**data)


def _make_measurement(**overrides: object) -> TelemetryMeasurement:
    data: dict[str, object] = {
        "code": "8867-4",
        "code_system": "http://loinc.org",
        "display": "Heart rate",
        "value": 72.5,
        "unit": "/min",
        "effective_at": datetime(2026, 12, 24, 6, 0, 0, tzinfo=UTC),
        "status": "final",
    }
    data.update(overrides)
    return TelemetryMeasurement(**data)


def _make_ingest_request(**overrides: object) -> TelemetryIngestRequest:
    data: dict[str, object] = {
        "tenant_id": "hosp-alpha",
        "device_id": "dev-monitor-42",
        "patient_id": "pat-secret-999",
        "resource_type": "Observation",
        "resource_id": "obs-001",
        "version_id": "1",
        "schema_version": "1.0.0",
        "recorded_at": datetime(2026, 12, 24, 6, 0, 0, tzinfo=UTC),
        "correlation_id": str(uuid4()),
        "measurements": (_make_measurement(),),
    }
    data.update(overrides)
    return TelemetryIngestRequest(**data)


class TestClaimStatusEnum:
    def test_exact_status_members_and_values(self) -> None:
        expected = [
            "PENDING",
            "PROCESSING",
            "COMPLETED",
            "FAILED_RETRYABLE",
            "DLQ_FAILED",
        ]
        assert [member.name for member in ClaimStatus] == expected
        assert [member.value for member in ClaimStatus] == expected
        assert len(ClaimStatus) == 5

    @pytest.mark.parametrize("invalid_status", ["DONE", "ERROR", "FAILED", "SUCCESS", "pending"])
    def test_rejects_non_contract_status_strings(self, invalid_status: str) -> None:
        with pytest.raises(ValueError):
            ClaimStatus(invalid_status)
        with pytest.raises(ValidationError):
            _make_envelope(status=invalid_status)


class TestIdempotencyKey:
    def test_deterministic_key_generation(self) -> None:
        key1 = build_idempotency_key("hosp-alpha", "Observation", "obs-001", "1")
        key2 = build_idempotency_key("hosp-alpha", "Observation", "obs-001", "1")
        assert key1 == "hosp-alpha:Observation:obs-001:1"
        assert key1 == key2

    def test_ingest_request_property_matches_builder(self) -> None:
        req = _make_ingest_request(
            tenant_id="tenant-7",
            resource_type="Observation",
            resource_id="reading-42",
            version_id="v2",
        )
        assert req.idempotency_key == "tenant-7:Observation:reading-42:v2"
        assert req.idempotency_key == build_idempotency_key(
            req.tenant_id,
            req.resource_type,
            req.resource_id,
            req.version_id,
        )

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"tenant_id": "", "resource_type": "Observation", "resource_id": "id1", "version_id": "1"},
            {"tenant_id": "bad:tenant", "resource_type": "Observation", "resource_id": "id1", "version_id": "1"},
            {"tenant_id": "t1", "resource_type": "Obs type", "resource_id": "id1", "version_id": "1"},
            {"tenant_id": "t1", "resource_type": "Observation", "resource_id": "id:1", "version_id": "1"},
            {"tenant_id": "t1", "resource_type": "Observation", "resource_id": "id1", "version_id": " 1"},
        ],
    )
    def test_rejects_invalid_segments_without_echoing_values(self, kwargs: dict[str, str]) -> None:
        with pytest.raises(ValueError) as exc_info:
            build_idempotency_key(**kwargs)
        assert "bad:tenant" not in str(exc_info.value)
        assert "Obs type" not in str(exc_info.value)


class TestClaimCheckEnvelope:
    def test_valid_envelope_construction(self) -> None:
        env = _make_envelope()
        assert env.status is ClaimStatus.PENDING
        assert env.attempt_count == 0
        assert len(env.sha256_checksum) == 64

    def test_envelope_is_frozen(self) -> None:
        env = _make_envelope()
        with pytest.raises(ValidationError):
            env.status = ClaimStatus.PROCESSING  # type: ignore[misc]

    def test_envelope_rejects_extra_fields(self) -> None:
        with pytest.raises(ValidationError):
            _make_envelope(raw_payload={"phi": "forbidden"})

    def test_envelope_rejects_mismatched_idempotency_prefix(self) -> None:
        with pytest.raises(ValidationError):
            _make_envelope(
                tenant_id="hosp-alpha",
                resource_type="Observation",
                idempotency_key="hosp-beta:Observation:obs-001:1",
            )

    def test_envelope_rejects_invalid_checksum_and_uri(self) -> None:
        with pytest.raises(ValidationError):
            _make_envelope(sha256_checksum="NOT_A_VALID_SHA256")
        with pytest.raises(ValidationError):
            _make_envelope(sha256_checksum=_sample_sha256().upper())
        with pytest.raises(ValidationError):
            _make_envelope(object_uri="/local/path/without/scheme")

    def test_envelope_rejects_naive_or_inverted_timestamps(self) -> None:
        now = datetime(2026, 12, 24, 6, 0, 0, tzinfo=UTC)
        with pytest.raises(ValidationError):
            _make_envelope(created_at=datetime(2026, 12, 24, 6, 0, 0))
        with pytest.raises(ValidationError):
            _make_envelope(created_at=now, updated_at=now - timedelta(seconds=1))


class TestTelemetryIngestModels:
    def test_valid_ingest_request_and_immutability(self) -> None:
        req = _make_ingest_request()
        assert isinstance(req.measurements, tuple)
        with pytest.raises(ValidationError):
            req.device_id = "other-device"  # type: ignore[misc]
        with pytest.raises(ValidationError):
            req.measurements[0].value = 99.0  # type: ignore[misc]

    def test_rejects_extra_fields_on_ingest_and_measurement(self) -> None:
        with pytest.raises(ValidationError):
            _make_ingest_request(extra_untrusted="nope")
        with pytest.raises(ValidationError):
            _make_measurement(extra_field="nope")

    def test_enforces_required_device_patient_and_timestamp(self) -> None:
        with pytest.raises(ValidationError):
            _make_ingest_request(device_id="")
        with pytest.raises(ValidationError):
            _make_ingest_request(patient_id="   ")
        with pytest.raises(ValidationError):
            _make_ingest_request(recorded_at=datetime(2026, 12, 24, 6, 0, 0))
        with pytest.raises(ValidationError):
            _make_measurement(effective_at=datetime(2026, 12, 24, 6, 0, 0))
        with pytest.raises(ValidationError):
            _make_ingest_request(measurements=())

    def test_rejects_non_finite_measurement_values(self) -> None:
        with pytest.raises(ValidationError):
            _make_measurement(value=float("nan"))
        with pytest.raises(ValidationError):
            _make_measurement(value=float("inf"))

    def test_enforces_payload_size_and_measurement_count_bounds(self) -> None:
        # Exceeding max measurement count
        too_many = tuple(_make_measurement() for _ in range(MAX_MEASUREMENTS_PER_INGEST + 1))
        with pytest.raises(ValidationError):
            _make_ingest_request(measurements=too_many)

        # Exceeding serialized byte limit while staying under measurement count
        large_code = "C" * 64
        large_unit = "U" * 64
        large_display = "X" * 256
        large_system = "https://loinc.example.org/" + ("a" * 230)
        bulky_measurements = tuple(
            _make_measurement(
                code=large_code,
                unit=large_unit,
                display=large_display,
                code_system=large_system,
            )
            for _ in range(MAX_MEASUREMENTS_PER_INGEST)
        )
        # Verify our test payload really exceeds MAX_TELEMETRY_PAYLOAD_BYTES
        approx_size = sum(len(m.model_dump_json().encode("utf-8")) for m in bulky_measurements)
        assert approx_size > MAX_TELEMETRY_PAYLOAD_BYTES
        with pytest.raises(ValidationError, match="exceeds maximum allowed size"):
            _make_ingest_request(measurements=bulky_measurements)

    def test_patient_id_hidden_from_repr(self) -> None:
        secret_patient = "pat-sensitive-phi-12345"
        req = _make_ingest_request(patient_id=secret_patient)
        assert secret_patient not in repr(req)


class TestOrmSchemaContract:
    def test_only_fixed_three_tables_exist(self) -> None:
        assert set(Base.metadata.tables.keys()) == {
            "telemetry_claims",
            "fhir_observations",
            "telemetry_dlq_audit",
        }

    def test_telemetry_claims_unique_constraint_and_indexes(self) -> None:
        table = TelemetryClaim.__table__
        unique_col_sets = [
            tuple(col.name for col in constraint.columns)
            for constraint in table.constraints
            if isinstance(constraint, UniqueConstraint)
        ]
        assert ("tenant_id", "idempotency_key") in unique_col_sets

        index_names = {idx.name for idx in table.indexes}
        assert "ix_telemetry_claims_status_updated_at" in index_names
        assert "ix_telemetry_claims_tenant_status_created_at" in index_names
        assert "ix_telemetry_claims_correlation_id" in index_names

    def test_foreign_keys_and_composite_indexes(self) -> None:
        obs_fks = {fk.target_fullname for fk in FhirObservation.__table__.foreign_keys}
        dlq_fks = {fk.target_fullname for fk in TelemetryDlqAudit.__table__.foreign_keys}
        assert obs_fks == {"telemetry_claims.claim_id"}
        assert dlq_fks == {"telemetry_claims.claim_id"}

        obs_indexes = {idx.name for idx in FhirObservation.__table__.indexes}
        assert "ix_fhir_observations_tenant_subject_effective" in obs_indexes
        assert "ix_fhir_observations_tenant_code_effective" in obs_indexes

        dlq_indexes = {idx.name for idx in TelemetryDlqAudit.__table__.indexes}
        assert "ix_telemetry_dlq_audit_claim_failed_at" in dlq_indexes
        assert "ix_telemetry_dlq_audit_tenant_stage_failed_at" in dlq_indexes

    def test_postgresql_ddl_compiles_cleanly(self) -> None:
        pg_dialect = postgresql.dialect()
        for table in Base.metadata.sorted_tables:
            ddl = str(CreateTable(table).compile(dialect=pg_dialect))
            assert table.name in ddl
