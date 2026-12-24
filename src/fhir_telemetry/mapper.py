"""Async HL7 FHIR R4 MapperService for clinical device telemetry normalization.

Strict PHI safety & mapping rules:
- Parses raw bytes only AFTER SHA-256 checksum verification by the caller.
- Normalizes biomedical vital signs to HL7 FHIR R4 Observation records matching FhirObservation.
- Supports LOINC 8867-4 (Heart rate, /min) and 59408-5 (SpO2, %), plus extensible terminology entries.
- Typed permanent errors (PayloadParseError, SchemaMappingError) never echo raw payloads or PHI.
- Supports injectable per-call timeout handling via asyncio.wait_for.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Final, Protocol, runtime_checkable
from uuid import uuid4

from pydantic import ValidationError

from fhir_telemetry.contracts import ClaimCheckEnvelope, TelemetryIngestRequest
from fhir_telemetry.models import FhirObservation

LOINC_SYSTEM: Final[str] = "http://loinc.org"
UCUM_SYSTEM: Final[str] = "http://unitsofmeasure.org"
OBSERVATION_CATEGORY_SYSTEM: Final[str] = (
    "http://terminology.hl7.org/CodeSystem/observation-category"
)
VITAL_SIGNS_PROFILE: Final[str] = "http://hl7.org/fhir/StructureDefinition/vitalsigns"


class MapperError(Exception):
    """Base error for FHIR mapping failures. Never includes raw FHIR JSON or PHI."""


class PayloadParseError(MapperError):
    """Permanent error raised when raw payload bytes are not valid UTF-8 JSON objects."""


class SchemaMappingError(MapperError):
    """Permanent error raised when payload fails telemetry schema or terminology mapping."""


class MapperTimeoutError(MapperError):
    """Transient error raised when FHIR mapping exceeds its per-call timeout."""


@dataclass(frozen=True)
class LoincTerminologyEntry:
    """Canonical LOINC + UCUM normalization rule for a biomedical telemetry measurement."""

    loinc_code: str
    display: str
    ucum_unit: str
    accepted_units: frozenset[str]
    min_value: float
    max_value: float


_HEART_RATE_ENTRY = LoincTerminologyEntry(
    loinc_code="8867-4",
    display="Heart rate",
    ucum_unit="/min",
    accepted_units=frozenset({"/min", "bpm", "beats/min", "{beats}/min"}),
    min_value=0.0,
    max_value=400.0,
)

_SPO2_ENTRY = LoincTerminologyEntry(
    loinc_code="59408-5",
    display="Oxygen saturation in Arterial blood by Pulse oximetry",
    ucum_unit="%",
    accepted_units=frozenset({"%", "percent", "pct"}),
    min_value=0.0,
    max_value=100.0,
)

_RESPIRATORY_RATE_ENTRY = LoincTerminologyEntry(
    loinc_code="9279-1",
    display="Respiratory rate",
    ucum_unit="/min",
    accepted_units=frozenset({"/min", "breaths/min", "{breaths}/min"}),
    min_value=0.0,
    max_value=200.0,
)

_BODY_TEMP_ENTRY = LoincTerminologyEntry(
    loinc_code="8310-5",
    display="Body temperature",
    ucum_unit="Cel",
    accepted_units=frozenset({"Cel", "C", "degC"}),
    min_value=20.0,
    max_value=50.0,
)

DEFAULT_LOINC_TERMINOLOGY: Final[dict[str, LoincTerminologyEntry]] = {
    # Heart Rate aliases -> LOINC 8867-4 (/min)
    "8867-4": _HEART_RATE_ENTRY,
    "hr": _HEART_RATE_ENTRY,
    "heart_rate": _HEART_RATE_ENTRY,
    # SpO2 aliases -> LOINC 59408-5 (%)
    "59408-5": _SPO2_ENTRY,
    "2708-6": _SPO2_ENTRY,
    "spo2": _SPO2_ENTRY,
    "oxygen_saturation": _SPO2_ENTRY,
    # Additional vital signs
    "9279-1": _RESPIRATORY_RATE_ENTRY,
    "resp_rate": _RESPIRATORY_RATE_ENTRY,
    "8310-5": _BODY_TEMP_ENTRY,
    "body_temp": _BODY_TEMP_ENTRY,
}


@runtime_checkable
class FhirMapperService(Protocol):
    """Async protocol for transforming raw telemetry bytes into normalized FhirObservation rows."""

    async def map_payload(
        self,
        envelope: ClaimCheckEnvelope,
        raw_payload: bytes,
        *,
        timeout_seconds: float | None = None,
    ) -> list[FhirObservation]:
        """Parse and map raw telemetry JSON bytes into normalized HL7 FHIR R4 Observation models."""
        ...


class DefaultFhirMapperService:
    """Concrete HL7 FHIR R4 Observation mapper with LOINC/UCUM normalization and per-call timeout."""

    def __init__(
        self,
        *,
        terminology: Mapping[str, LoincTerminologyEntry] | None = None,
        default_timeout_seconds: float | None = 10.0,
    ) -> None:
        if default_timeout_seconds is not None and default_timeout_seconds <= 0:
            raise ValueError("'default_timeout_seconds' must be > 0 when specified.")
        source_map = terminology if terminology is not None else DEFAULT_LOINC_TERMINOLOGY
        self._terminology: dict[str, LoincTerminologyEntry] = {
            k.strip().lower(): v for k, v in source_map.items()
        }
        self._default_timeout_seconds = default_timeout_seconds

    async def map_payload(
        self,
        envelope: ClaimCheckEnvelope,
        raw_payload: bytes,
        *,
        timeout_seconds: float | None = None,
    ) -> list[FhirObservation]:
        effective_timeout = (
            timeout_seconds if timeout_seconds is not None else self._default_timeout_seconds
        )
        if effective_timeout is not None:
            if effective_timeout <= 0:
                raise ValueError("'timeout_seconds' must be > 0 when specified.")
            try:
                return await asyncio.wait_for(
                    self._map_payload_impl(envelope, raw_payload),
                    timeout=effective_timeout,
                )
            except TimeoutError:
                raise MapperTimeoutError("FHIR payload mapping exceeded timeout.") from None

        return await self._map_payload_impl(envelope, raw_payload)

    async def _map_payload_impl(
        self,
        envelope: ClaimCheckEnvelope,
        raw_payload: bytes,
    ) -> list[FhirObservation]:
        try:
            decoded = raw_payload.decode("utf-8")
            parsed = json.loads(decoded)
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise PayloadParseError("Raw telemetry payload is not valid UTF-8 JSON.") from None

        if not isinstance(parsed, dict):
            raise PayloadParseError("Raw telemetry payload root must be a JSON object.")

        try:
            ingest = TelemetryIngestRequest.model_validate(parsed)
        except ValidationError:
            raise SchemaMappingError(
                "Raw telemetry payload failed strict ingest schema validation."
            ) from None

        if ingest.tenant_id != envelope.tenant_id:
            raise SchemaMappingError("Payload tenant does not match ClaimCheckEnvelope tenant.")
        if ingest.idempotency_key != envelope.idempotency_key:
            raise SchemaMappingError(
                "Payload idempotency key does not match ClaimCheckEnvelope idempotency key."
            )

        now_utc = datetime.now(timezone.utc)
        subject_ref = f"Patient/{ingest.patient_id}"
        device_ref = f"Device/{ingest.device_id}"
        observations: list[FhirObservation] = []

        for idx, measurement in enumerate(ingest.measurements):
            norm = self._terminology.get(measurement.code.strip().lower())
            if norm is None:
                raise SchemaMappingError(
                    "Unsupported biomedical measurement code at measurement index "
                    f"{idx}."
                )

            normalized_unit_lookup = {u.lower() for u in norm.accepted_units}
            if measurement.unit.strip().lower() not in normalized_unit_lookup:
                raise SchemaMappingError(
                    f"Incompatible unit for LOINC {norm.loinc_code} at measurement index {idx}."
                )

            if not (norm.min_value <= measurement.value <= norm.max_value):
                raise SchemaMappingError(
                    f"Measurement value out of valid clinical bounds for LOINC {norm.loinc_code} at index {idx}."
                )

            effective_utc = measurement.effective_at.astimezone(timezone.utc)
            fhir_resource_id = self._build_fhir_resource_id(ingest.resource_id, idx)

            fhir_doc: dict[str, Any] = {
                "resourceType": "Observation",
                "id": fhir_resource_id,
                "meta": {
                    "versionId": ingest.version_id,
                    "profile": [VITAL_SIGNS_PROFILE],
                },
                "status": measurement.status,
                "category": [
                    {
                        "coding": [
                            {
                                "system": OBSERVATION_CATEGORY_SYSTEM,
                                "code": "vital-signs",
                                "display": "Vital Signs",
                            }
                        ]
                    }
                ],
                "code": {
                    "coding": [
                        {
                            "system": LOINC_SYSTEM,
                            "code": norm.loinc_code,
                            "display": norm.display,
                        }
                    ],
                    "text": norm.display,
                },
                "subject": {"reference": subject_ref},
                "device": {"reference": device_ref},
                "effectiveDateTime": effective_utc.isoformat().replace("+00:00", "Z"),
                "valueQuantity": {
                    "value": measurement.value,
                    "unit": norm.ucum_unit,
                    "system": UCUM_SYSTEM,
                    "code": norm.ucum_unit,
                },
            }

            observations.append(
                FhirObservation(
                    observation_id=uuid4(),
                    claim_id=envelope.claim_id,
                    tenant_id=envelope.tenant_id,
                    fhir_resource_id=fhir_resource_id,
                    fhir_version_id=ingest.version_id,
                    status=measurement.status,
                    code_system=LOINC_SYSTEM,
                    code=norm.loinc_code,
                    display=norm.display,
                    subject_ref=subject_ref,
                    device_ref=device_ref,
                    value_quantity=measurement.value,
                    value_unit=norm.ucum_unit,
                    effective_at=effective_utc,
                    fhir_payload=fhir_doc,
                    created_at=now_utc,
                )
            )

        return observations

    @staticmethod
    def _build_fhir_resource_id(resource_id: str, index: int) -> str:
        suffix = f"-{index}"
        max_prefix_len = 128 - len(suffix)
        return f"{resource_id[:max_prefix_len]}{suffix}"
