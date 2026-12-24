"""Unit tests for ObjectStoreClient, Claim-Check key builder, streaming SHA-256, and WORM semantics."""

from __future__ import annotations

import base64
import hashlib
import json
from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
from pydantic import ValidationError

from fhir_telemetry.contracts import build_idempotency_key
from fhir_telemetry.storage import (
    EncryptionPolicyError,
    InMemoryObjectStoreClient,
    IntegrityVerificationError,
    ObjectAlreadyExistsError,
    ObjectNotFoundError,
    ObjectReceipt,
    ObjectStoreClient,
    S3ObjectStoreClient,
    build_object_key,
)

UTC = timezone.utc


def _phi_payload_bytes() -> bytes:
    """Sample raw clinical telemetry payload containing PHI that must never leak in errors."""
    return json.dumps(
        {
            "resourceType": "Observation",
            "patient_name": "Jane Confidential Doe",
            "patient_id": "pat-ssn-999-88-7777",
            "device_id": "dev-icu-07",
            "value": 98.6,
        },
        separators=(",", ":"),
    ).encode("utf-8")


async def _chunked_stream(data: bytes, chunk_size: int = 17) -> AsyncIterator[bytes]:
    for idx in range(0, len(data), chunk_size):
        yield data[idx : idx + chunk_size]


class _FakeS3ClientError(Exception):
    """Mimics botocore.exceptions.ClientError shape without requiring botocore."""

    def __init__(self, code: str, http_status: int, message: str = "S3 error") -> None:
        super().__init__(message)
        self.response = {
            "Error": {"Code": code, "Message": message},
            "ResponseMetadata": {"HTTPStatusCode": http_status},
        }


class _FakeAsyncS3Backend:
    """Lightweight in-memory S3 backend capturing exact request kwargs for assertions."""

    def __init__(self, *, omit_sse_header: bool = False) -> None:
        self.objects: dict[tuple[str, str], dict[str, Any]] = {}
        self.put_calls: list[dict[str, Any]] = []
        self.omit_sse_header = omit_sse_header

    async def put_object(self, **kwargs: Any) -> dict[str, Any]:
        self.put_calls.append(kwargs)
        key = (kwargs["Bucket"], kwargs["Key"])
        if kwargs.get("IfNoneMatch") == "*" and key in self.objects:
            raise _FakeS3ClientError("PreconditionFailed", 412, "At least one precondition failed")

        body = bytes(kwargs["Body"])
        self.objects[key] = {
            "Body": bytearray(body),
            "ContentType": kwargs["ContentType"],
            "ContentLength": len(body),
            "ETag": f'"{hashlib.sha256(body).hexdigest()[:32]}"',
            "ServerSideEncryption": None if self.omit_sse_header else kwargs.get("ServerSideEncryption"),
            "ChecksumSHA256": kwargs.get("ChecksumSHA256"),
            "Metadata": dict(kwargs.get("Metadata") or {}),
        }
        return {
            "ETag": self.objects[key]["ETag"],
            "ServerSideEncryption": self.objects[key]["ServerSideEncryption"],
            "ChecksumSHA256": self.objects[key]["ChecksumSHA256"],
        }

    async def get_object(self, **kwargs: Any) -> dict[str, Any]:
        key = (kwargs["Bucket"], kwargs["Key"])
        entry = self.objects.get(key)
        if entry is None:
            raise _FakeS3ClientError("NoSuchKey", 404, "The specified key does not exist")
        return {
            "Body": _chunked_stream(bytes(entry["Body"]), chunk_size=13),
            "ContentType": entry["ContentType"],
            "ContentLength": entry["ContentLength"],
            "ETag": entry["ETag"],
            "ServerSideEncryption": entry["ServerSideEncryption"],
            "ChecksumSHA256": entry["ChecksumSHA256"],
            "Metadata": dict(entry["Metadata"]),
        }

    async def head_object(self, **kwargs: Any) -> dict[str, Any]:
        key = (kwargs["Bucket"], kwargs["Key"])
        entry = self.objects.get(key)
        if entry is None:
            raise _FakeS3ClientError("404", 404, "Not Found")
        return {
            "ContentType": entry["ContentType"],
            "ContentLength": entry["ContentLength"],
            "ETag": entry["ETag"],
            "ServerSideEncryption": entry["ServerSideEncryption"],
            "ChecksumSHA256": entry["ChecksumSHA256"],
            "Metadata": dict(entry["Metadata"]),
        }


class TestDeterministicObjectKey:
    def test_exact_key_format_and_utc_normalization(self) -> None:
        idem = build_idempotency_key("hosp-alpha", "Observation", "obs-001", "1")
        # 2026-12-23 23:30 UTC-5 == 2026-12-24 04:30 UTC
        est = timezone(timedelta(hours=-5))
        ts = datetime(2026, 12, 23, 23, 30, 0, tzinfo=est)

        key1 = build_object_key("hosp-alpha", idem, ts)
        key2 = build_object_key("hosp-alpha", idem, ts.astimezone(UTC))

        assert key1 == "tenants/hosp-alpha/raw/2026/12/24/hosp-alpha:Observation:obs-001:1.json"
        assert key1 == key2

    def test_rejects_naive_timestamp_and_path_traversal_without_leaking_values(self) -> None:
        idem = build_idempotency_key("hosp-alpha", "Observation", "obs-001", "1")
        with pytest.raises(ValueError, match="timezone-aware"):
            build_object_key("hosp-alpha", idem, datetime(2026, 12, 24, 6, 0, 0))

        secret_traversal = "../pat-ssn-999-88-7777"
        with pytest.raises(ValueError) as exc_info:
            build_object_key(secret_traversal, idem, datetime(2026, 12, 24, 6, 0, 0, tzinfo=UTC))
        assert secret_traversal not in str(exc_info.value)

        with pytest.raises(ValueError, match="tenant prefix must match"):
            build_object_key("hosp-beta", idem, datetime(2026, 12, 24, 6, 0, 0, tzinfo=UTC))


class TestObjectReceiptContract:
    def test_receipt_is_frozen_and_forbids_extra_fields(self) -> None:
        digest = hashlib.sha256(b"test").hexdigest()
        receipt = ObjectReceipt(
            object_uri="s3://clinical-telemetry/tenants/t1/raw/2026/12/24/t1:Observation:o1:1.json",
            sha256_checksum=digest,
            byte_size=4,
            etag='"abc123"',
            content_type="application/json",
        )
        with pytest.raises(ValidationError):
            receipt.byte_size = 10  # type: ignore[misc]
        with pytest.raises(ValidationError):
            ObjectReceipt(
                object_uri=receipt.object_uri,
                sha256_checksum=digest,
                byte_size=4,
                etag='"abc123"',
                content_type="application/json",
                extra_field="forbidden",  # type: ignore[call-arg]
            )


class TestInMemoryObjectStoreClient:
    async def test_upload_receipt_head_exists_and_streaming_download(self) -> None:
        client = InMemoryObjectStoreClient(bucket="clinical-telemetry", chunk_size=16)
        assert isinstance(client, ObjectStoreClient)

        payload = _phi_payload_bytes()
        expected_sha = hashlib.sha256(payload).hexdigest()
        idem = build_idempotency_key("hosp-alpha", "Observation", "obs-100", "1")
        key = build_object_key("hosp-alpha", idem, datetime(2026, 12, 24, 7, 0, 0, tzinfo=UTC))
        expected_uri = f"s3://clinical-telemetry/{key}"

        assert await client.exists(expected_uri) is False

        # Upload via async byte stream to exercise streaming SHA-256 hashing
        receipt = await client.put_object(key, _chunked_stream(payload, chunk_size=19))
        assert receipt.object_uri == expected_uri
        assert receipt.sha256_checksum == expected_sha
        assert receipt.byte_size == len(payload)
        assert receipt.content_type == "application/json"
        assert receipt.etag

        assert await client.exists(expected_uri) is True
        head = await client.head_object(expected_uri)
        assert head == receipt

        downloaded = await client.get_object(expected_uri, expected_sha256=expected_sha)
        assert downloaded == payload

    async def test_write_once_enforcement_rejects_duplicate_and_preserves_original(self) -> None:
        client = InMemoryObjectStoreClient(bucket="clinical-telemetry")
        original = _phi_payload_bytes()
        overwrite_attempt = b'{"patient_name":"Overwritten PHI Secret"}'
        idem = build_idempotency_key("hosp-alpha", "Observation", "obs-200", "1")
        key = build_object_key("hosp-alpha", idem, datetime(2026, 12, 24, 7, 0, 0, tzinfo=UTC))

        receipt = await client.put_object(key, original)

        with pytest.raises(ObjectAlreadyExistsError) as exc_info:
            await client.put_object(key, overwrite_attempt)

        err_msg = str(exc_info.value)
        assert "Jane Confidential Doe" not in err_msg
        assert "Overwritten PHI Secret" not in err_msg
        assert "pat-ssn-999-88-7777" not in err_msg

        # Original bytes remain intact
        assert await client.get_object(receipt.object_uri, expected_sha256=receipt.sha256_checksum) == original

    async def test_download_integrity_verification_detects_corruption_without_leaking_phi(self) -> None:
        client = InMemoryObjectStoreClient(bucket="clinical-telemetry", chunk_size=16)
        payload = _phi_payload_bytes()
        idem = build_idempotency_key("hosp-alpha", "Observation", "obs-300", "1")
        key = build_object_key("hosp-alpha", idem, datetime(2026, 12, 24, 7, 0, 0, tzinfo=UTC))

        receipt = await client.put_object(key, payload)

        # Case 1: Caller-supplied expected checksum mismatch
        wrong_sha = hashlib.sha256(b"different-bytes").hexdigest()
        with pytest.raises(IntegrityVerificationError) as exc_info:
            await client.get_object(receipt.object_uri, expected_sha256=wrong_sha)
        assert "Jane Confidential Doe" not in str(exc_info.value)
        assert "pat-ssn-999-88-7777" not in str(exc_info.value)

        # Case 2: Silent bit-flip corruption inside underlying storage
        client._objects[key].payload[0] ^= 0xFF
        with pytest.raises(IntegrityVerificationError) as exc_info2:
            await client.get_object(receipt.object_uri)
        assert "Jane Confidential Doe" not in str(exc_info2.value)
        assert "pat-ssn-999-88-7777" not in str(exc_info2.value)

    async def test_missing_object_raises_not_found_without_leaking_phi(self) -> None:
        client = InMemoryObjectStoreClient(bucket="clinical-telemetry")
        missing_uri = "s3://clinical-telemetry/tenants/hosp-alpha/raw/2026/12/24/hosp-alpha:Observation:missing:1.json"

        assert await client.exists(missing_uri) is False

        with pytest.raises(ObjectNotFoundError) as exc_get:
            await client.get_object(missing_uri)
        assert "Jane Confidential Doe" not in str(exc_get.value)

        with pytest.raises(ObjectNotFoundError):
            await client.head_object(missing_uri)

    def test_encryption_policy_enforced_when_kms_key_missing(self) -> None:
        with pytest.raises(EncryptionPolicyError):
            InMemoryObjectStoreClient(bucket="clinical-telemetry", kms_key_id=None, require_encryption=True)
        with pytest.raises(EncryptionPolicyError):
            InMemoryObjectStoreClient(bucket="clinical-telemetry", kms_key_id="   ", require_encryption=True)


class TestS3ObjectStoreClient:
    async def test_s3_client_enforces_worm_kms_and_sha256_headers(self) -> None:
        backend = _FakeAsyncS3Backend()
        client = S3ObjectStoreClient(
            bucket="clinical-telemetry-prod",
            kms_key_id="arn:aws:kms:us-east-1:123456789012:key/test-key",
            s3_backend=backend,
            chunk_size=16,
        )
        assert isinstance(client, ObjectStoreClient)

        payload = _phi_payload_bytes()
        expected_sha = hashlib.sha256(payload).hexdigest()
        expected_b64 = base64.b64encode(bytes.fromhex(expected_sha)).decode("ascii")
        idem = build_idempotency_key("hosp-alpha", "Observation", "obs-s3-1", "1")
        key = build_object_key("hosp-alpha", idem, datetime(2026, 12, 24, 7, 0, 0, tzinfo=UTC))

        receipt = await client.put_object(key, payload)
        assert receipt.sha256_checksum == expected_sha
        assert receipt.object_uri == f"s3://clinical-telemetry-prod/{key}"

        # Assert exact S3 WORM, KMS, and SHA-256 request parameters
        assert len(backend.put_calls) == 1
        call = backend.put_calls[0]
        assert call["IfNoneMatch"] == "*"
        assert call["ServerSideEncryption"] == "aws:kms"
        assert call["SSEKMSKeyId"] == "arn:aws:kms:us-east-1:123456789012:key/test-key"
        assert call["ChecksumAlgorithm"] == "SHA256"
        assert call["ChecksumSHA256"] == expected_b64

        assert await client.exists(receipt.object_uri) is True
        head = await client.head_object(receipt.object_uri)
        assert head == receipt
        assert await client.get_object(receipt.object_uri, expected_sha256=expected_sha) == payload

        # Duplicate write maps HTTP 412 -> ObjectAlreadyExistsError
        with pytest.raises(ObjectAlreadyExistsError) as exc_dup:
            await client.put_object(key, payload)
        assert "Jane Confidential Doe" not in str(exc_dup.value)

        # Tampered S3 body -> IntegrityVerificationError
        backend.objects[("clinical-telemetry-prod", key)]["Body"][5] ^= 0xFF
        with pytest.raises(IntegrityVerificationError) as exc_corrupt:
            await client.get_object(receipt.object_uri, expected_sha256=expected_sha)
        assert "Jane Confidential Doe" not in str(exc_corrupt.value)

    async def test_s3_client_error_mapping_and_encryption_policy(self) -> None:
        with pytest.raises(EncryptionPolicyError):
            S3ObjectStoreClient(bucket="clinical-telemetry-prod", kms_key_id="")

        # Missing backend raises NotImplementedError cleanly without external SDK dependency
        unwired = S3ObjectStoreClient(bucket="clinical-telemetry-prod", kms_key_id="kms-key-1")
        idem = build_idempotency_key("hosp-alpha", "Observation", "obs-s3-2", "1")
        key = build_object_key("hosp-alpha", idem, datetime(2026, 12, 24, 7, 0, 0, tzinfo=UTC))
        with pytest.raises(NotImplementedError):
            await unwired.put_object(key, b"{}")

        # Missing object -> ObjectNotFoundError
        backend = _FakeAsyncS3Backend()
        client = S3ObjectStoreClient(
            bucket="clinical-telemetry-prod",
            kms_key_id="kms-key-1",
            s3_backend=backend,
        )
        missing_uri = f"s3://clinical-telemetry-prod/{key}"
        assert await client.exists(missing_uri) is False
        with pytest.raises(ObjectNotFoundError):
            await client.get_object(missing_uri)

        # Response missing aws:kms header -> EncryptionPolicyError
        unencrypted_backend = _FakeAsyncS3Backend(omit_sse_header=True)
        strict_client = S3ObjectStoreClient(
            bucket="clinical-telemetry-prod",
            kms_key_id="kms-key-1",
            s3_backend=unencrypted_backend,
        )
        with pytest.raises(EncryptionPolicyError) as exc_enc:
            await strict_client.put_object(key, _phi_payload_bytes())
        assert "Jane Confidential Doe" not in str(exc_enc.value)
