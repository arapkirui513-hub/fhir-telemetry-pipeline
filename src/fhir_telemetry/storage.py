"""Async Object Store & Claim-Check storage abstraction with streaming SHA-256 verification.

Enforces:
- Deterministic object keys: tenants/{tenant_id}/raw/{yyyy}/{mm}/{dd}/{idempotency_key}.json
- Streaming SHA-256 computation on upload and re-verification on download.
- Write-once (WORM) semantics: duplicate writes raise ObjectAlreadyExistsError.
- KMS encryption policy validation (ServerSideEncryption="aws:kms").
- PHI-safe exceptions: raw FHIR JSON and PHI are never placed in exception messages.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import re
from collections.abc import AsyncIterable, Iterable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Final, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field, field_validator

DEFAULT_CHUNK_SIZE: Final[int] = 65_536
DEFAULT_CONTENT_TYPE: Final[str] = "application/json"

_SHA256_HEX_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9a-f]{64}$")
_OBJECT_URI_RE: Final[re.Pattern[str]] = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*://\S+$")
_BUCKET_RE: Final[re.Pattern[str]] = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")

PayloadInput = bytes | bytearray | memoryview | Iterable[bytes] | AsyncIterable[bytes]


class ObjectStoreError(Exception):
    """Base error for object storage failures. Never includes raw payload or PHI."""


class ObjectAlreadyExistsError(ObjectStoreError):
    """Raised when attempting to overwrite an existing write-once (WORM) object."""


class IntegrityVerificationError(ObjectStoreError):
    """Raised when a downloaded payload fails SHA-256 integrity verification."""


class EncryptionPolicyError(ObjectStoreError):
    """Raised when required KMS encryption policy is missing or violated."""


class ObjectNotFoundError(ObjectStoreError):
    """Raised when a requested Claim-Check object does not exist."""


class ObjectReceipt(BaseModel):
    """Immutable receipt returned after uploading or inspecting a Claim-Check object."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    object_uri: str = Field(..., min_length=5, max_length=1024)
    sha256_checksum: str = Field(..., min_length=64, max_length=64)
    byte_size: int = Field(..., ge=0)
    etag: str = Field(..., min_length=1, max_length=256)
    content_type: str = Field(..., min_length=1, max_length=128)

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


def _validate_key_segment(value: str, field_name: str) -> str:
    """Validate an object key segment without echoing untrusted values in exceptions."""
    if (
        not value
        or any(ch.isspace() or ord(ch) < 32 for ch in value)
        or "/" in value
        or "\\" in value
        or ".." in value
    ):
        raise ValueError(
            f"'{field_name}' must be non-empty and cannot contain path separators, '..', whitespace, or control characters."
        )
    return value


def build_object_key(tenant_id: str, idempotency_key: str, timestamp: datetime) -> str:
    """Build deterministic Claim-Check object key:
    tenants/{tenant_id}/raw/{yyyy}/{mm}/{dd}/{idempotency_key}.json
    """
    t_id = _validate_key_segment(tenant_id, "tenant_id")
    if ":" in t_id:
        raise ValueError("'tenant_id' cannot contain ':'.")

    idem = _validate_key_segment(idempotency_key, "idempotency_key")
    parts = idem.split(":")
    if len(parts) != 4 or any(not part for part in parts):
        raise ValueError(
            "'idempotency_key' must follow '{tenant_id}:{resource_type}:{resource_id}:{version_id}'."
        )
    if parts[0] != t_id:
        raise ValueError("'idempotency_key' tenant prefix must match 'tenant_id'.")

    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise ValueError("'timestamp' must be timezone-aware.")

    utc_dt = timestamp.astimezone(timezone.utc)
    return f"tenants/{t_id}/raw/{utc_dt:%Y}/{utc_dt:%m}/{utc_dt:%d}/{idem}.json"


def _validate_sha256_hex(checksum: str) -> str:
    if not _SHA256_HEX_RE.match(checksum):
        raise IntegrityVerificationError("Expected SHA-256 checksum is not a valid 64-character lowercase hex digest.")
    return checksum


def _sha256_hex_to_base64(sha256_hex: str) -> str:
    return base64.b64encode(bytes.fromhex(sha256_hex)).decode("ascii")


def _sha256_base64_to_hex(sha256_b64: str) -> str:
    try:
        raw = base64.b64decode(sha256_b64, validate=True)
    except Exception as exc:
        raise IntegrityVerificationError("Stored base64 SHA-256 checksum is malformed.") from exc
    if len(raw) != 32:
        raise IntegrityVerificationError("Stored base64 SHA-256 checksum has invalid digest length.")
    return raw.hex()


async def stream_and_hash(
    payload: PayloadInput,
    *,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> tuple[bytes, str, int]:
    """Stream payload chunks through hashlib.sha256() and return (raw_bytes, hex_digest, byte_size)."""
    if chunk_size <= 0:
        raise ValueError("'chunk_size' must be a positive integer.")

    hasher = hashlib.sha256()
    buffer = bytearray()

    if isinstance(payload, (bytes, bytearray, memoryview)):
        view = memoryview(payload)
        for offset in range(0, len(view), chunk_size):
            chunk = bytes(view[offset : offset + chunk_size])
            hasher.update(chunk)
            buffer.extend(chunk)
    elif isinstance(payload, AsyncIterable):
        async for chunk in payload:
            if not isinstance(chunk, (bytes, bytearray, memoryview)):
                raise TypeError("Async payload stream must yield bytes-like chunks.")
            chunk_bytes = bytes(chunk)
            hasher.update(chunk_bytes)
            buffer.extend(chunk_bytes)
    elif isinstance(payload, Iterable):
        for chunk in payload:
            if not isinstance(chunk, (bytes, bytearray, memoryview)):
                raise TypeError("Payload stream must yield bytes-like chunks.")
            chunk_bytes = bytes(chunk)
            hasher.update(chunk_bytes)
            buffer.extend(chunk_bytes)
    else:
        raise TypeError("Payload must be bytes-like or an iterable/async iterable of bytes.")

    raw_bytes = bytes(buffer)
    return raw_bytes, hasher.hexdigest(), len(raw_bytes)


def compute_sha256_streaming(data: bytes | bytearray | memoryview, *, chunk_size: int = DEFAULT_CHUNK_SIZE) -> str:
    """Compute lowercase hexadecimal SHA-256 digest in fixed-size chunks."""
    if chunk_size <= 0:
        raise ValueError("'chunk_size' must be a positive integer.")
    hasher = hashlib.sha256()
    view = memoryview(data)
    for offset in range(0, len(view), chunk_size):
        hasher.update(view[offset : offset + chunk_size])
    return hasher.hexdigest()


@runtime_checkable
class ObjectStoreClient(Protocol):
    """Async Claim-Check object storage contract."""

    async def put_object(
        self,
        key: str,
        payload: PayloadInput,
        *,
        content_type: str = DEFAULT_CONTENT_TYPE,
    ) -> ObjectReceipt:
        """Store payload write-once (WORM), returning a verified ObjectReceipt."""
        ...

    async def get_object(
        self,
        object_uri: str,
        *,
        expected_sha256: str | None = None,
    ) -> bytes:
        """Fetch payload and re-verify streaming SHA-256 integrity before returning bytes."""
        ...

    async def head_object(self, object_uri: str) -> ObjectReceipt:
        """Return metadata receipt for an existing object or raise ObjectNotFoundError."""
        ...

    async def exists(self, object_uri: str) -> bool:
        """Return True if the object exists, False otherwise."""
        ...


@dataclass
class _StoredObject:
    """Internal in-memory storage entry holding payload bytes and immutable receipt."""

    payload: bytearray
    receipt: ObjectReceipt


class InMemoryObjectStoreClient:
    """Write-once (WORM) in-memory ObjectStoreClient implementation for deterministic testing."""

    def __init__(
        self,
        *,
        bucket: str = "clinical-telemetry",
        scheme: str = "s3",
        kms_key_id: str | None = "kms-local-test-key",
        require_encryption: bool = True,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
    ) -> None:
        if not _BUCKET_RE.match(bucket):
            raise ValueError("'bucket' must be a valid lowercase bucket identifier.")
        if require_encryption and (kms_key_id is None or not kms_key_id.strip()):
            raise EncryptionPolicyError("KMS encryption key ID is required by encryption policy.")

        self._bucket = bucket
        self._scheme = scheme
        self._kms_key_id = kms_key_id
        self._require_encryption = require_encryption
        self._chunk_size = chunk_size
        self._objects: dict[str, _StoredObject] = {}
        self._lock = asyncio.Lock()

    def _key_to_uri(self, key: str) -> str:
        normalized = key.lstrip("/")
        if not normalized or ".." in normalized.split("/"):
            raise ValueError("'key' must be a non-empty normalized object key.")
        return f"{self._scheme}://{self._bucket}/{normalized}"

    def _uri_to_key(self, object_uri: str) -> str:
        prefix = f"{self._scheme}://{self._bucket}/"
        if not object_uri.startswith(prefix) or len(object_uri) == len(prefix):
            raise ObjectNotFoundError("Requested object URI does not match configured store prefix.")
        return object_uri[len(prefix) :]

    async def put_object(
        self,
        key: str,
        payload: PayloadInput,
        *,
        content_type: str = DEFAULT_CONTENT_TYPE,
    ) -> ObjectReceipt:
        if self._require_encryption and (self._kms_key_id is None or not self._kms_key_id.strip()):
            raise EncryptionPolicyError("Upload blocked: KMS encryption policy is not satisfied.")

        object_uri = self._key_to_uri(key)
        normalized_key = self._uri_to_key(object_uri)

        raw_bytes, sha256_hex, byte_size = await stream_and_hash(payload, chunk_size=self._chunk_size)
        etag = f'"{hashlib.sha256(raw_bytes).hexdigest()[:32]}"'

        receipt = ObjectReceipt(
            object_uri=object_uri,
            sha256_checksum=sha256_hex,
            byte_size=byte_size,
            etag=etag,
            content_type=content_type,
        )

        async with self._lock:
            if normalized_key in self._objects:
                raise ObjectAlreadyExistsError(
                    f"Write-once violation: object already exists at URI '{object_uri}'."
                )
            self._objects[normalized_key] = _StoredObject(
                payload=bytearray(raw_bytes),
                receipt=receipt,
            )

        return receipt

    async def get_object(
        self,
        object_uri: str,
        *,
        expected_sha256: str | None = None,
    ) -> bytes:
        normalized_expected = _validate_sha256_hex(expected_sha256) if expected_sha256 is not None else None
        key = self._uri_to_key(object_uri)

        async with self._lock:
            entry = self._objects.get(key)
            if entry is None:
                raise ObjectNotFoundError(f"Object not found at URI '{object_uri}'.")
            raw_bytes = bytes(entry.payload)
            recorded_checksum = entry.receipt.sha256_checksum

        computed = compute_sha256_streaming(raw_bytes, chunk_size=self._chunk_size)

        if not hmac.compare_digest(computed, recorded_checksum):
            raise IntegrityVerificationError(
                f"SHA-256 verification failed against stored receipt checksum for URI '{object_uri}'."
            )
        if normalized_expected is not None and not hmac.compare_digest(computed, normalized_expected):
            raise IntegrityVerificationError(
                f"SHA-256 verification failed against expected claim checksum for URI '{object_uri}'."
            )

        return raw_bytes

    async def head_object(self, object_uri: str) -> ObjectReceipt:
        key = self._uri_to_key(object_uri)
        async with self._lock:
            entry = self._objects.get(key)
            if entry is None:
                raise ObjectNotFoundError(f"Object not found at URI '{object_uri}'.")
            return entry.receipt

    async def exists(self, object_uri: str) -> bool:
        try:
            key = self._uri_to_key(object_uri)
        except ObjectNotFoundError:
            return False
        async with self._lock:
            return key in self._objects


@runtime_checkable
class AsyncS3Backend(Protocol):
    """Minimal structural protocol for an injected async S3 client (e.g., aioboto3/aiobotocore)."""

    async def put_object(self, **kwargs: Any) -> dict[str, Any]: ...

    async def get_object(self, **kwargs: Any) -> dict[str, Any]: ...

    async def head_object(self, **kwargs: Any) -> dict[str, Any]: ...


def _extract_s3_error_code(exc: Exception) -> tuple[str | None, int | None]:
    """Extract AWS/S3 error code and HTTP status from botocore-like exceptions safely."""
    response = getattr(exc, "response", None)
    if isinstance(response, dict):
        err = response.get("Error") or {}
        meta = response.get("ResponseMetadata") or {}
        code = err.get("Code")
        status = meta.get("HTTPStatusCode")
        return (str(code) if code is not None else None, int(status) if status is not None else None)
    return (None, None)


class S3ObjectStoreClient:
    """S3-compatible ObjectStoreClient enforcing WORM, KMS encryption, and SHA-256 integrity.

    Designed with dependency injection (`AsyncS3Backend`) so production deployments can pass an
    aiobotocore/aioboto3 client without coupling core contracts to heavy SDK dependencies.
    """

    def __init__(
        self,
        *,
        bucket: str,
        kms_key_id: str,
        s3_backend: AsyncS3Backend | None = None,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
    ) -> None:
        if not _BUCKET_RE.match(bucket):
            raise ValueError("'bucket' must be a valid lowercase S3 bucket name.")
        if not kms_key_id or not kms_key_id.strip():
            raise EncryptionPolicyError("S3ObjectStoreClient requires a non-empty KMS key ID.")

        self._bucket = bucket
        self._kms_key_id = kms_key_id.strip()
        self._backend = s3_backend
        self._chunk_size = chunk_size

    def _require_backend(self) -> AsyncS3Backend:
        if self._backend is None:
            raise NotImplementedError(
                "No AsyncS3Backend configured; inject an aiobotocore/S3-compatible async client."
            )
        return self._backend

    def _key_to_uri(self, key: str) -> str:
        normalized = key.lstrip("/")
        if not normalized or ".." in normalized.split("/"):
            raise ValueError("'key' must be a non-empty normalized S3 object key.")
        return f"s3://{self._bucket}/{normalized}"

    def _uri_to_key(self, object_uri: str) -> str:
        prefix = f"s3://{self._bucket}/"
        if not object_uri.startswith(prefix) or len(object_uri) == len(prefix):
            raise ObjectNotFoundError("Requested S3 URI does not belong to configured bucket.")
        return object_uri[len(prefix) :]

    async def put_object(
        self,
        key: str,
        payload: PayloadInput,
        *,
        content_type: str = DEFAULT_CONTENT_TYPE,
    ) -> ObjectReceipt:
        backend = self._require_backend()
        object_uri = self._key_to_uri(key)
        normalized_key = self._uri_to_key(object_uri)

        raw_bytes, sha256_hex, byte_size = await stream_and_hash(payload, chunk_size=self._chunk_size)
        checksum_b64 = _sha256_hex_to_base64(sha256_hex)

        try:
            response = await backend.put_object(
                Bucket=self._bucket,
                Key=normalized_key,
                Body=raw_bytes,
                ContentType=content_type,
                IfNoneMatch="*",
                ServerSideEncryption="aws:kms",
                SSEKMSKeyId=self._kms_key_id,
                ChecksumAlgorithm="SHA256",
                ChecksumSHA256=checksum_b64,
                Metadata={"sha256": sha256_hex},
            )
        except Exception as exc:
            code, status = _extract_s3_error_code(exc)
            if status == 412 or code in {"PreconditionFailed", "ConditionalRequestConflict"}:
                raise ObjectAlreadyExistsError(
                    f"Write-once violation: S3 object already exists at URI '{object_uri}'."
                ) from None
            if status == 400 and code in {"BadDigest", "InvalidDigest", "XAmzContentSHA256Mismatch"}:
                raise IntegrityVerificationError(
                    f"S3 rejected upload checksum for URI '{object_uri}'."
                ) from None
            raise ObjectStoreError(
                f"S3 put_object failed for URI '{object_uri}' (code={code or 'UNKNOWN'})."
            ) from None

        if response.get("ServerSideEncryption") != "aws:kms":
            raise EncryptionPolicyError(
                f"S3 response did not confirm aws:kms encryption for URI '{object_uri}'."
            )

        returned_b64 = response.get("ChecksumSHA256")
        if returned_b64 is not None:
            returned_hex = _sha256_base64_to_hex(str(returned_b64))
            if not hmac.compare_digest(returned_hex, sha256_hex):
                raise IntegrityVerificationError(
                    f"S3 returned mismatched SHA-256 checksum for URI '{object_uri}'."
                )

        etag = str(response.get("ETag") or f'"{sha256_hex[:32]}"')
        return ObjectReceipt(
            object_uri=object_uri,
            sha256_checksum=sha256_hex,
            byte_size=byte_size,
            etag=etag,
            content_type=content_type,
        )

    async def get_object(
        self,
        object_uri: str,
        *,
        expected_sha256: str | None = None,
    ) -> bytes:
        backend = self._require_backend()
        normalized_expected = _validate_sha256_hex(expected_sha256) if expected_sha256 is not None else None
        key = self._uri_to_key(object_uri)

        try:
            response = await backend.get_object(
                Bucket=self._bucket,
                Key=key,
                ChecksumMode="ENABLED",
            )
        except Exception as exc:
            code, status = _extract_s3_error_code(exc)
            if status == 404 or code in {"NoSuchKey", "NotFound", "404"}:
                raise ObjectNotFoundError(f"S3 object not found at URI '{object_uri}'.") from None
            raise ObjectStoreError(
                f"S3 get_object failed for URI '{object_uri}' (code={code or 'UNKNOWN'})."
            ) from None

        if response.get("ServerSideEncryption") != "aws:kms":
            raise EncryptionPolicyError(
                f"S3 object at URI '{object_uri}' is missing required aws:kms encryption."
            )

        body = response.get("Body")
        if body is None:
            raise ObjectStoreError(f"S3 response contained no body for URI '{object_uri}'.")

        raw_bytes, computed_hex = await self._read_and_hash_s3_body(body)

        metadata = response.get("Metadata") or {}
        stored_meta_hex = metadata.get("sha256")
        if stored_meta_hex is not None and not hmac.compare_digest(computed_hex, str(stored_meta_hex)):
            raise IntegrityVerificationError(
                f"Downloaded payload failed metadata SHA-256 verification for URI '{object_uri}'."
            )

        stored_b64 = response.get("ChecksumSHA256")
        if stored_b64 is not None:
            stored_hex = _sha256_base64_to_hex(str(stored_b64))
            if not hmac.compare_digest(computed_hex, stored_hex):
                raise IntegrityVerificationError(
                    f"Downloaded payload failed S3 ChecksumSHA256 verification for URI '{object_uri}'."
                )

        if normalized_expected is not None and not hmac.compare_digest(computed_hex, normalized_expected):
            raise IntegrityVerificationError(
                f"Downloaded payload failed expected SHA-256 verification for URI '{object_uri}'."
            )

        return raw_bytes

    async def _read_and_hash_s3_body(self, body: Any) -> tuple[bytes, str]:
        """Stream bytes from an S3 response body (async stream, read()-able, or bytes) and hash."""
        if isinstance(body, (bytes, bytearray, memoryview)):
            raw_bytes, digest, _ = await stream_and_hash(body, chunk_size=self._chunk_size)
            return raw_bytes, digest

        if hasattr(body, "iter_chunks"):
            raw_bytes, digest, _ = await stream_and_hash(
                body.iter_chunks(chunk_size=self._chunk_size),
                chunk_size=self._chunk_size,
            )
            return raw_bytes, digest

        if isinstance(body, AsyncIterable):
            raw_bytes, digest, _ = await stream_and_hash(body, chunk_size=self._chunk_size)
            return raw_bytes, digest

        if hasattr(body, "read"):
            hasher = hashlib.sha256()
            buf = bytearray()
            while True:
                chunk = await body.read(self._chunk_size)
                if not chunk:
                    break
                chunk_bytes = bytes(chunk)
                hasher.update(chunk_bytes)
                buf.extend(chunk_bytes)
            return bytes(buf), hasher.hexdigest()

        raise TypeError("Unsupported S3 body stream type.")

    async def head_object(self, object_uri: str) -> ObjectReceipt:
        backend = self._require_backend()
        key = self._uri_to_key(object_uri)

        try:
            response = await backend.head_object(
                Bucket=self._bucket,
                Key=key,
                ChecksumMode="ENABLED",
            )
        except Exception as exc:
            code, status = _extract_s3_error_code(exc)
            if status == 404 or code in {"NoSuchKey", "NotFound", "404"}:
                raise ObjectNotFoundError(f"S3 object not found at URI '{object_uri}'.") from None
            raise ObjectStoreError(
                f"S3 head_object failed for URI '{object_uri}' (code={code or 'UNKNOWN'})."
            ) from None

        if response.get("ServerSideEncryption") != "aws:kms":
            raise EncryptionPolicyError(
                f"S3 object at URI '{object_uri}' is missing required aws:kms encryption."
            )

        metadata = response.get("Metadata") or {}
        checksum_hex: str | None = metadata.get("sha256")
        if checksum_hex is None and response.get("ChecksumSHA256") is not None:
            checksum_hex = _sha256_base64_to_hex(str(response["ChecksumSHA256"]))
        if checksum_hex is None:
            raise IntegrityVerificationError(
                f"S3 head_object response missing SHA-256 checksum for URI '{object_uri}'."
            )

        return ObjectReceipt(
            object_uri=object_uri,
            sha256_checksum=_validate_sha256_hex(str(checksum_hex)),
            byte_size=int(response["ContentLength"]),
            etag=str(response["ETag"]),
            content_type=str(response.get("ContentType") or DEFAULT_CONTENT_TYPE),
        )

    async def exists(self, object_uri: str) -> bool:
        try:
            await self.head_object(object_uri)
            return True
        except ObjectNotFoundError:
            return False
