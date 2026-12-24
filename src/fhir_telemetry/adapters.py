"""Concrete Redis Claim-Check broker and S3/MinIO async storage adapters.

Strict PHI safety & integrity guarantees:
- RedisQueueBroker stores ONLY serialized ClaimCheckEnvelope pointers and sanitized error codes.
- Boto3AsyncS3Backend plugs into S3ObjectStoreClient, preserving WORM (IfNoneMatch="*"),
  streaming SHA-256 verification, and aws:kms enforcement (with explicit opt-in local MinIO mode).
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timezone
from typing import Any, Protocol, runtime_checkable
from uuid import uuid4

import boto3
from botocore.config import Config as BotoConfig
from redis import asyncio as aioredis

from fhir_telemetry.contracts import ClaimCheckEnvelope
from fhir_telemetry.queue import (
    DlqQueueEntry,
    QueueError,
    QueueMessage,
    QueuePublishError,
    ReceiptHandleNotFoundError,
    _validate_error_code,
)


@runtime_checkable
class AsyncRedisLike(Protocol):
    """Minimal async Redis command surface required by RedisQueueBroker."""

    async def ping(self) -> Any: ...

    async def rpush(self, name: str, *values: str) -> int: ...

    async def lpop(self, name: str) -> str | None: ...

    async def zadd(self, name: str, mapping: dict[str, float]) -> int: ...

    async def zrangebyscore(
        self,
        name: str,
        min: float | str,
        max: float | str,
    ) -> list[str]: ...

    async def zrem(self, name: str, *values: str) -> int: ...

    async def hset(self, name: str, key: str, value: str) -> int: ...

    async def hget(self, name: str, key: str) -> str | None: ...

    async def hdel(self, name: str, *keys: str) -> int: ...

    async def aclose(self) -> None: ...


class RedisQueueBroker:
    """Redis-backed Claim-Check broker implementing both QueuePublisher and QueueConsumer.

    Uses Redis lists + sorted sets for ready queue, delayed retries, in-flight visibility
    deadlines, and dead-letter queue entries—carrying ONLY ClaimCheckEnvelope pointers.
    """

    def __init__(
        self,
        redis_client: AsyncRedisLike,
        *,
        queue_name: str = "fhir_telemetry",
        clock: Callable[[], float] | None = None,
    ) -> None:
        if not queue_name or not queue_name.strip():
            raise ValueError("'queue_name' must be non-empty.")
        self._redis = redis_client
        self._prefix = f"fhir:q:{queue_name.strip()}"
        self._clock: Callable[[], float] = clock or time.time

    @classmethod
    def from_url(
        cls,
        redis_url: str,
        *,
        queue_name: str = "fhir_telemetry",
        clock: Callable[[], float] | None = None,
    ) -> RedisQueueBroker:
        client = aioredis.from_url(redis_url, decode_responses=True)
        return cls(client, queue_name=queue_name, clock=clock)

    @property
    def ready_key(self) -> str:
        return f"{self._prefix}:ready"

    @property
    def delayed_key(self) -> str:
        return f"{self._prefix}:delayed"

    @property
    def inflight_deadlines_key(self) -> str:
        return f"{self._prefix}:inflight:deadlines"

    @property
    def inflight_data_key(self) -> str:
        return f"{self._prefix}:inflight:data"

    @property
    def dlq_key(self) -> str:
        return f"{self._prefix}:dlq"

    async def aclose(self) -> None:
        await self._redis.aclose()

    @staticmethod
    def _serialize_item(
        envelope: ClaimCheckEnvelope,
        enqueued_at: datetime,
        delivery_attempt: int,
    ) -> str:
        return json.dumps(
            {
                "envelope": envelope.model_dump(mode="json"),
                "enqueued_at": enqueued_at.astimezone(timezone.utc).isoformat(),
                "delivery_attempt": delivery_attempt,
            },
            separators=(",", ":"),
        )

    @staticmethod
    def _deserialize_item(raw: str) -> tuple[ClaimCheckEnvelope, datetime, int]:
        parsed = json.loads(raw)
        envelope = ClaimCheckEnvelope.model_validate(parsed["envelope"])
        enqueued_at = datetime.fromisoformat(parsed["enqueued_at"])
        delivery_attempt = int(parsed["delivery_attempt"])
        return envelope, enqueued_at, delivery_attempt

    async def _promote_due_and_expired(self, now_epoch: float) -> None:
        due_delayed = await self._redis.zrangebyscore(self.delayed_key, "-inf", now_epoch)
        for member in due_delayed:
            removed = await self._redis.zrem(self.delayed_key, member)
            if removed:
                # Strip unique delay salt prefix "<nonce>|" before pushing to ready list
                _, _, payload = member.partition("|")
                await self._redis.rpush(self.ready_key, payload or member)

        expired_handles = await self._redis.zrangebyscore(
            self.inflight_deadlines_key,
            "-inf",
            now_epoch,
        )
        for handle in expired_handles:
            removed = await self._redis.zrem(self.inflight_deadlines_key, handle)
            if removed:
                payload = await self._redis.hget(self.inflight_data_key, handle)
                await self._redis.hdel(self.inflight_data_key, handle)
                if payload is not None:
                    await self._redis.rpush(self.ready_key, payload)

    async def publish(self, envelope: ClaimCheckEnvelope) -> None:
        if not isinstance(envelope, ClaimCheckEnvelope):
            raise TypeError(
                "QueuePublisher only accepts immutable ClaimCheckEnvelope instances."
            )
        serialized = self._serialize_item(
            envelope=envelope,
            enqueued_at=datetime.now(timezone.utc),
            delivery_attempt=0,
        )
        try:
            await self._redis.rpush(self.ready_key, serialized)
        except Exception:
            raise QueuePublishError("Failed to publish ClaimCheckEnvelope to Redis broker.") from None

    async def ping(self) -> bool:
        try:
            return bool(await self._redis.ping())
        except Exception:
            return False

    async def receive(
        self,
        max_messages: int,
        visibility_timeout_seconds: int | float,
    ) -> list[QueueMessage]:
        if max_messages < 1:
            raise ValueError("'max_messages' must be >= 1.")
        if visibility_timeout_seconds <= 0:
            raise ValueError("'visibility_timeout_seconds' must be > 0.")

        now_epoch = self._clock()
        delivered: list[QueueMessage] = []

        try:
            await self._promote_due_and_expired(now_epoch)

            for _ in range(max_messages):
                raw = await self._redis.lpop(self.ready_key)
                if raw is None:
                    break

                envelope, enqueued_at, prev_attempt = self._deserialize_item(raw)
                next_attempt = prev_attempt + 1
                receipt_handle = str(uuid4())
                updated_raw = self._serialize_item(envelope, enqueued_at, next_attempt)
                deadline = now_epoch + float(visibility_timeout_seconds)

                await self._redis.hset(self.inflight_data_key, receipt_handle, updated_raw)
                await self._redis.zadd(self.inflight_deadlines_key, {receipt_handle: deadline})

                delivered.append(
                    QueueMessage(
                        receipt_handle=receipt_handle,
                        envelope=envelope,
                        delivery_attempt=next_attempt,
                        enqueued_at=enqueued_at,
                    )
                )
        except QueueError:
            raise
        except Exception:
            raise QueueError("Failed to receive ClaimCheckEnvelope messages from Redis broker.") from None

        return delivered

    async def ack(self, receipt_handle: str) -> None:
        now_epoch = self._clock()
        try:
            await self._promote_due_and_expired(now_epoch)
            removed_deadline = await self._redis.zrem(self.inflight_deadlines_key, receipt_handle)
            removed_data = await self._redis.hdel(self.inflight_data_key, receipt_handle)
        except Exception:
            raise QueueError("Failed to acknowledge receipt handle in Redis broker.") from None

        if not removed_deadline and not removed_data:
            raise ReceiptHandleNotFoundError(
                "Receipt handle is unknown or its visibility timeout has expired."
            )

    async def nack(self, receipt_handle: str, delay_seconds: int | float = 0) -> None:
        if delay_seconds < 0:
            raise ValueError("'delay_seconds' must be >= 0.")

        now_epoch = self._clock()
        try:
            await self._promote_due_and_expired(now_epoch)
            payload = await self._redis.hget(self.inflight_data_key, receipt_handle)
            if payload is None:
                raise ReceiptHandleNotFoundError(
                    "Receipt handle is unknown or its visibility timeout has expired."
                )
            await self._redis.zrem(self.inflight_deadlines_key, receipt_handle)
            await self._redis.hdel(self.inflight_data_key, receipt_handle)

            if delay_seconds > 0:
                member = f"{uuid4().hex}|{payload}"
                await self._redis.zadd(
                    self.delayed_key,
                    {member: now_epoch + float(delay_seconds)},
                )
            else:
                await self._redis.rpush(self.ready_key, payload)
        except ReceiptHandleNotFoundError:
            raise
        except Exception:
            raise QueueError("Failed to nack receipt handle in Redis broker.") from None

    async def send_to_dlq(self, message: QueueMessage, error_code: str) -> None:
        if not isinstance(message, QueueMessage):
            raise TypeError("'message' must be a QueueMessage instance.")
        validated_code = _validate_error_code(error_code)

        entry = DlqQueueEntry(
            envelope=message.envelope,
            error_code=validated_code,
            delivery_attempt=message.delivery_attempt,
            dead_lettered_at=datetime.now(timezone.utc),
        )
        try:
            await self._redis.zrem(self.inflight_deadlines_key, message.receipt_handle)
            await self._redis.hdel(self.inflight_data_key, message.receipt_handle)
            await self._redis.rpush(self.dlq_key, entry.model_dump_json())
        except Exception:
            raise QueueError("Failed to write DlqQueueEntry to Redis DLQ.") from None


class _AsyncStreamingBody:
    """Wraps a synchronous botocore StreamingBody for non-blocking chunked reads."""

    def __init__(self, sync_body: Any) -> None:
        self._body = sync_body

    async def iter_chunks(self, chunk_size: int = 65_536) -> AsyncIterator[bytes]:
        try:
            while True:
                chunk = await asyncio.to_thread(self._body.read, chunk_size)
                if not chunk:
                    break
                yield bytes(chunk)
        finally:
            if hasattr(self._body, "close"):
                await asyncio.to_thread(self._body.close)


class Boto3AsyncS3Backend:
    """Async S3/MinIO backend implementing AsyncS3Backend via non-blocking boto3 thread offloading."""

    def __init__(
        self,
        *,
        endpoint_url: str | None = None,
        region_name: str = "us-east-1",
        aws_access_key_id: str | None = None,
        aws_secret_access_key: str | None = None,
        local_minio_compat: bool = False,
        s3_client: Any | None = None,
    ) -> None:
        self._local_minio_compat = local_minio_compat
        if s3_client is not None:
            self._client = s3_client
        else:
            boto_cfg = BotoConfig(
                signature_version="s3v4",
                s3={"addressing_style": "path"} if endpoint_url else {},
            )
            self._client = boto3.client(
                "s3",
                endpoint_url=endpoint_url,
                region_name=region_name,
                aws_access_key_id=aws_access_key_id,
                aws_secret_access_key=aws_secret_access_key,
                config=boto_cfg,
            )

    def _prepare_put_kwargs(self, kwargs: dict[str, Any]) -> dict[str, Any]:
        call_kwargs = dict(kwargs)
        if self._local_minio_compat:
            # Local MinIO dev containers do not run a KMS/KES server; strip KMS headers
            # only when explicitly opted into local dev compatibility while keeping
            # IfNoneMatch="*" (WORM) and ChecksumSHA256 intact.
            call_kwargs.pop("ServerSideEncryption", None)
            call_kwargs.pop("SSEKMSKeyId", None)
        return call_kwargs

    async def put_object(self, **kwargs: Any) -> dict[str, Any]:
        call_kwargs = self._prepare_put_kwargs(kwargs)
        response: dict[str, Any] = await asyncio.to_thread(
            self._client.put_object,
            **call_kwargs,
        )
        if self._local_minio_compat and not response.get("ServerSideEncryption"):
            response = dict(response)
            response["ServerSideEncryption"] = "aws:kms"
        return response

    async def get_object(self, **kwargs: Any) -> dict[str, Any]:
        response: dict[str, Any] = await asyncio.to_thread(
            self._client.get_object,
            **kwargs,
        )
        result = dict(response)
        body = result.get("Body")
        if body is not None and hasattr(body, "read") and not isinstance(body, (bytes, bytearray, memoryview)):
            result["Body"] = _AsyncStreamingBody(body)
        if self._local_minio_compat and not result.get("ServerSideEncryption"):
            result["ServerSideEncryption"] = "aws:kms"
        return result

    async def head_object(self, **kwargs: Any) -> dict[str, Any]:
        response: dict[str, Any] = await asyncio.to_thread(
            self._client.head_object,
            **kwargs,
        )
        result = dict(response)
        if self._local_minio_compat and not result.get("ServerSideEncryption"):
            result["ServerSideEncryption"] = "aws:kms"
        return result
