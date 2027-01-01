"""HL7 FHIR R4 Vital Signs and Kenya Core (ke.fhir.core 1.0.0) conformance tests."""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

import pytest
from pydantic import ValidationError

from fhir_telemetry.contracts import (
    ClaimCheckEnvelope,
    ClaimStatus,
    TelemetryIngestRequest,
    build_idempotency_key,
)
from fhir_telemetry.mapper import (
    FHIR_ID_PATTERN,
    FHIR_MAX_ID_LENGTH,
    KENYA_CORE_OBSERVATION_PROFILE,
    LOINC_SYSTEM,
    OBSERVATION_CATEGORY_SYSTEM,
    UCUM_SYSTEM,
    VITAL_SIGNS_PROFILE,
    DefaultFhirMapperService,
)

UTC = timezone.utc
_ISO_UTC_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$")
_FHIR_OBS_STATUSES = frozenset(
    {"registered", "preliminary", "final", "amended", "corrected", "cancelled", "entered-in-error", "unknown"}
)


def _make_payload_and_envelope(
    *,
    tenant_id: str = "hosp-knh",
    device_id: str = "example-device-monitor-01",
    patient_id: str = "CR1700000000000-001",
    resource_id: str = "vitals-bed-04",
    version_id: str = "1",
    encounter_id: str | None = None,
    measurements: list[dict[str, Any]] | None = None,
) -> tuple[ClaimCheckEnvelope, bytes]:
    now = datetime(2026, 12, 30, 18, 0, 0, tzinfo=UTC)
    payload: dict[str, Any] = {
        "tenant_id": tenant_id,
        "device_id": device_id,
        "patient_id": patient_id,
        "resource_type": "Observation",
        "resource_id": resource_id,
        "version_id": version_id,
        "schema_version": "1.0.0",
        "recorded_at": "2026-12-30T18:00:00Z",
        "correlation_id": "corr-conformance-001",
        "measurements": measurements
        if measurements is not None
        else [
            {
                "code": "HR",
                "code_system": LOINC_SYSTEM,
                "display": "Heart rate",
                "value": 74.0,
                "unit": "bpm",
                "effective_at": "2026-12-30T18:00:00Z",
                "status": "final",
            },
            {
                "code": "SPO2",
                "code_system": LOINC_SYSTEM,
                "display": "SpO2",
                "value": 98.0,
                "unit": "%",
                "effective_at": "2026-12-30T18:00:05Z",
                "status": "final",
            },
            {
                "code": "resp_rate",
                "code_system": LOINC_SYSTEM,
                "display": "Respiratory rate",
                "value": 16.0,
                "unit": "/min",
                "effective_at": "2026-12-30T18:00:10Z",
                "status": "final",
            },
            {
                "code": "body_temp",
                "code_system": LOINC_SYSTEM,
                "display": "Body temperature",
                "value": 36.8,
                "unit": "Cel",
                "effective_at": "2026-12-30T18:00:15Z",
                "status": "final",
            },
        ],
    }
    if encounter_id is not None:
        payload["encounter_id"] = encounter_id

    idem = build_idempotency_key(tenant_id, "Observation", resource_id, version_id)
    envelope = ClaimCheckEnvelope(
        claim_id=uuid4(),
        tenant_id=tenant_id,
        idempotency_key=idem,
        object_uri="s3://clinical-telemetry/test.json",
        sha256_checksum="a" * 64,
        resource_type="Observation",
        schema_version="1.0.0",
        correlation_id="corr-conformance-001",
        attempt_count=0,
        status=ClaimStatus.PENDING,
        created_at=now,
        updated_at=now,
    )
    return envelope, json.dumps(payload, separators=(",", ":")).encode("utf-8")


class TestFhirR4IdConformance:
    async def test_valid_short_resource_id_is_preserved_unchanged(self) -> None:
        mapper = DefaultFhirMapperService()
        env, raw = _make_payload_and_envelope(resource_id="vitals-bed-04.a")
        obs = await mapper.map_payload(env, raw)

        assert obs[0].fhir_resource_id == "vitals-bed-04.a-0"
        assert obs[1].fhir_resource_id == "vitals-bed-04.a-1"
        for item in obs:
            assert FHIR_ID_PATTERN.fullmatch(item.fhir_resource_id)
            assert item.fhir_payload["id"] == item.fhir_resource_id

    async def test_exact_64_char_id_passes_without_hashing(self) -> None:
        mapper = DefaultFhirMapperService()
        resource_id = "r" * 62  # + "-0" == 64 chars
        env, raw = _make_payload_and_envelope(resource_id=resource_id)
        obs = await mapper.map_payload(env, raw)

        assert obs[0].fhir_resource_id == f"{resource_id}-0"
        assert len(obs[0].fhir_resource_id) == FHIR_MAX_ID_LENGTH
        assert FHIR_ID_PATTERN.fullmatch(obs[0].fhir_resource_id)

    async def test_long_resource_ids_are_bounded_to_64_chars_without_collisions(self) -> None:
        mapper = DefaultFhirMapperService()
        rid_a = ("a" * 75) + "00001"
        rid_b = ("a" * 75) + "00002"
        env_a, raw_a = _make_payload_and_envelope(resource_id=rid_a)
        env_b, raw_b = _make_payload_and_envelope(resource_id=rid_b)

        obs_a = await mapper.map_payload(env_a, raw_a)
        obs_b = await mapper.map_payload(env_b, raw_b)

        for item in (*obs_a, *obs_b):
            assert len(item.fhir_resource_id) <= FHIR_MAX_ID_LENGTH
            assert FHIR_ID_PATTERN.fullmatch(item.fhir_resource_id)

        assert obs_a[0].fhir_resource_id != obs_b[0].fhir_resource_id
        # Deterministic across repeated calls
        obs_a_repeat = await mapper.map_payload(env_a, raw_a)
        assert obs_a_repeat[0].fhir_resource_id == obs_a[0].fhir_resource_id

    @pytest.mark.parametrize("resource_id", ["bed_04_monitor_1", "obs/ward#2", "___"])
    async def test_disallowed_characters_are_sanitized_to_valid_fhir_id(
        self,
        resource_id: str,
    ) -> None:
        mapper = DefaultFhirMapperService()
        env, raw = _make_payload_and_envelope(resource_id=resource_id)
        obs = await mapper.map_payload(env, raw)

        for item in obs:
            assert len(item.fhir_resource_id) <= FHIR_MAX_ID_LENGTH
            assert FHIR_ID_PATTERN.fullmatch(item.fhir_resource_id)

    async def test_sanitized_underscore_id_does_not_collide_with_hyphen_id(self) -> None:
        mapper = DefaultFhirMapperService()
        env_us, raw_us = _make_payload_and_envelope(resource_id="bed_04")
        env_hy, raw_hy = _make_payload_and_envelope(resource_id="bed-04")

        obs_us = await mapper.map_payload(env_us, raw_us)
        obs_hy = await mapper.map_payload(env_hy, raw_hy)

        assert obs_hy[0].fhir_resource_id == "bed-04-0"
        assert FHIR_ID_PATTERN.fullmatch(obs_us[0].fhir_resource_id)
        assert obs_us[0].fhir_resource_id != obs_hy[0].fhir_resource_id


class TestDualSpo2LoincConformance:
    @pytest.mark.parametrize("input_code", ["SPO2", "59408-5", "2708-6", "oxygen_saturation"])
    async def test_spo2_emits_both_59408_5_and_2708_6_codings(self, input_code: str) -> None:
        mapper = DefaultFhirMapperService()
        env, raw = _make_payload_and_envelope(
            measurements=[
                {
                    "code": input_code,
                    "code_system": LOINC_SYSTEM,
                    "display": "SpO2",
                    "value": 97.0,
                    "unit": "%",
                    "effective_at": "2026-12-30T18:00:00Z",
                    "status": "final",
                }
            ]
        )
        obs_list = await mapper.map_payload(env, raw)
        assert len(obs_list) == 1
        spo2 = obs_list[0]

        assert spo2.code == "59408-5"
        codings = spo2.fhir_payload["code"]["coding"]
        assert len(codings) == 2
        assert codings[0] == {
            "system": LOINC_SYSTEM,
            "code": "59408-5",
            "display": "Oxygen saturation in Arterial blood by Pulse oximetry",
        }
        assert codings[1] == {
            "system": LOINC_SYSTEM,
            "code": "2708-6",
            "display": "Oxygen saturation in Arterial blood",
        }
        assert spo2.fhir_payload["valueQuantity"] == {
            "value": 97.0,
            "unit": "%",
            "system": UCUM_SYSTEM,
            "code": "%",
        }

    async def test_default_output_unchanged_for_non_spo2_vitals_and_omitted_encounter(self) -> None:
        mapper = DefaultFhirMapperService()
        env, raw = _make_payload_and_envelope()
        obs_list = await mapper.map_payload(env, raw)

        expected_keys = {
            "resourceType",
            "id",
            "meta",
            "status",
            "category",
            "code",
            "subject",
            "device",
            "effectiveDateTime",
            "valueQuantity",
        }
        for item in obs_list:
            doc = item.fhir_payload
            assert set(doc.keys()) == expected_keys
            assert doc["meta"]["profile"] == [VITAL_SIGNS_PROFILE]
            assert "encounter" not in doc

        # HR, RR, Body Temp keep single LOINC coding
        assert len(obs_list[0].fhir_payload["code"]["coding"]) == 1
        assert obs_list[0].fhir_payload["code"]["coding"][0]["code"] == "8867-4"
        assert len(obs_list[2].fhir_payload["code"]["coding"]) == 1
        assert obs_list[2].fhir_payload["code"]["coding"][0]["code"] == "9279-1"
        assert len(obs_list[3].fhir_payload["code"]["coding"]) == 1
        assert obs_list[3].fhir_payload["code"]["coding"][0]["code"] == "8310-5"


class TestKenyaCoreAndEncounterConformance:
    async def test_opt_in_kenya_core_mode_emits_kenya_core_observation_profile(self) -> None:
        mapper = DefaultFhirMapperService(kenya_core=True)
        env, raw = _make_payload_and_envelope(encounter_id="enc-knh-2026-001")
        obs_list = await mapper.map_payload(env, raw)

        assert len(obs_list) == 4
        for item in obs_list:
            doc = item.fhir_payload
            assert doc["resourceType"] == "Observation"
            assert FHIR_ID_PATTERN.fullmatch(doc["id"])
            # KenyaCoreObservation fixes meta.profile to the single canonical URI
            assert doc["meta"]["profile"] == [KENYA_CORE_OBSERVATION_PROFILE]
            assert doc["status"] in _FHIR_OBS_STATUSES
            assert len(doc["category"]) >= 1
            assert doc["category"][0]["coding"][0]["system"] == OBSERVATION_CATEGORY_SYSTEM
            assert doc["category"][0]["coding"][0]["code"] == "vital-signs"
            assert len(doc["code"]["coding"]) >= 1
            assert doc["subject"] == {"reference": "Patient/CR1700000000000-001"}
            assert doc["encounter"] == {"reference": "Encounter/enc-knh-2026-001"}
            assert doc["device"] == {"reference": "Device/example-device-monitor-01"}
            assert _ISO_UTC_RE.fullmatch(doc["effectiveDateTime"])
            assert doc["valueQuantity"]["system"] == UCUM_SYSTEM

    async def test_optional_encounter_id_works_in_default_mode_too(self) -> None:
        mapper = DefaultFhirMapperService()
        env, raw = _make_payload_and_envelope(encounter_id="enc-ward-09")
        obs_list = await mapper.map_payload(env, raw)

        for item in obs_list:
            assert item.fhir_payload["meta"]["profile"] == [VITAL_SIGNS_PROFILE]
            assert item.fhir_payload["encounter"] == {"reference": "Encounter/enc-ward-09"}

    @pytest.mark.parametrize("bad_encounter_id", ["", "   ", " enc-1", "enc-1 ", "enc\n1"])
    async def test_contract_rejects_blank_or_padded_encounter_id_without_echoing_value(
        self,
        bad_encounter_id: str,
    ) -> None:
        with pytest.raises(ValidationError) as exc_info:
            TelemetryIngestRequest(
                tenant_id="hosp-knh",
                device_id="dev-1",
                patient_id="pat-1",
                resource_id="obs-1",
                recorded_at=datetime(2026, 12, 30, 18, 0, 0, tzinfo=UTC),
                encounter_id=bad_encounter_id,
                measurements=(
                    {
                        "code": "8867-4",
                        "value": 72.0,
                        "unit": "/min",
                        "effective_at": datetime(2026, 12, 30, 18, 0, 0, tzinfo=UTC),
                    },
                ),
            )
        for err in exc_info.value.errors(include_input=False):
            if bad_encounter_id.strip():
                assert bad_encounter_id.strip() not in err["msg"]

        # Mapper boundary also strips raw values from SchemaMappingError
        mapper = DefaultFhirMapperService()
        env, raw = _make_payload_and_envelope(encounter_id=bad_encounter_id)
        with pytest.raises(Exception) as map_exc:
            await mapper.map_payload(env, raw)
        if bad_encounter_id.strip():
            assert bad_encounter_id.strip() not in str(map_exc.value)
