"""Claim-Check queue publisher, consumer, and in-memory broker abstractions.

Strict PHI safety rule:
- Message brokers carry ONLY lightweight ClaimCheckEnvelope pointers.
- Dead-letter entries carry ONLY ClaimCheckEnvelope + sanitized machine error_code.
- Never publish or dead-letter raw FHIR JSON or PHI.
"""

from __future__ import annotations

import asyncio
import re
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Final, Protocol, runtime_checkable
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

from fhir_telemetry.contracts import ClaimCheckEnvelope

_ERROR_CODE_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Z0-9][A-Z0-9_.-]{0,63}$")


class QueueError(Exception):
    """Base error for queue broker operations. Never includes raw payloads or PHI."""


class QueuePublishError(QueueError):
    """Raised when publishing a ClaimCheckEnvelope fails. Never includes raw payloads or PHI."""


class ReceiptHandleNotFoundError(QueueError):
    """Raised when ack/nack references an unknown or expired receipt handle."""


def _validate_error_code(error_code: str) -> str:
    """Ensure DLQ error codes are strictly sanitized machine codes (no raw JSON or PHI)."""
    if not isinstance(error_code, str) or not _ERROR_CODE_RE.match(error_code):
        raise ValueError(
            "'error_code' must be a sanitized uppercase machine code (A-Z, 0-9, '_', '.', '-', max 64 chars)."
        )
    return error_code


class QueueMessage(BaseModel):
    """Immutable broker delivery wrapper carrying only a ClaimCheckEnvelope pointer."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    receipt_handle: str = Field(..., min_length=1, max_length=256)
    envelope: ClaimCheckEnvelope
    delivery_attempt: int = Field(..., ge=1)
    enqueued_at: datetime

    @field_validator("enqueued_at")
    @classmethod
    def _check_enqueued_at(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("'enqueued_at' must be timezone-aware.")
        return value


class DlqQueueEntry(BaseModel):
    """Immutable dead-letter queue record containing only ClaimCheckEnvelope + sanitized error_code."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    envelope: ClaimCheckEnvelope
    error_code: str = Field(..., min_length=1, max_length=64)
    delivery_attempt: int = Field(..., ge=1)
    dead_lettered_at: datetime

    @field_validator("error_code")
    @classmethod
    def _check_error_code(cls, value: str) -> str:
        return _validate_error_code(value)

    @field_validator("dead_lettered_at")
    @classmethod
    def _check_dead_lettered_at(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("'dead_lettered_at' must be timezone-aware.")
        return value


@runtime_checkable
class QueuePublisher(Protocol):
    """Async message queue publisher protocol accepting only ClaimCheckEnvelope pointers."""

    async def publish(self, envelope: ClaimCheckEnvelope) -> None:
        """Publish a lightweight ClaimCheckEnvelope for asynchronous worker processing."""
        ...

    async def ping(self) -> bool:
        """Check broker connectivity for readiness probes."""
        ...


@runtime_checkable
class QueueConsumer(Protocol):
    """Async message queue consumer protocol supporting visibility timeouts, ack/nack, and DLQ."""

    async def receive(
        self,
        max_messages: int,
        visibility_timeout_seconds: int,
    ) -> list[QueueMessage]:
        """Receive up to max_messages Claim-Check messages with a visibility timeout."""
        ...

    async def ack(self, receipt_handle: str) -> None:
        """Acknowledge successful processing and delete the in-flight message."""
        ...

    async def nack(self, receipt_handle: str, delay_seconds: int | float = 0) -> None:
        """Return an in-flight message to the queue with an optional retry delay."""
        ...

    async def send_to_dlq(self, message: QueueMessage, error_code: str) -> None:
        """Route a failed ClaimCheckEnvelope to the dead-letter queue with a sanitized error code."""
        ...


class InMemoryQueuePublisher:
    """In-memory QueuePublisher for deterministic unit and API integration tests."""

    def __init__(self, *, healthy: bool = True, fail_on_publish: bool = False) -> None:
        self.healthy = healthy
        self.fail_on_publish = fail_on_publish
        self._published: list[ClaimCheckEnvelope] = []

    @property
    def published(self) -> tuple[ClaimCheckEnvelope, ...]:
        """Return an immutable snapshot of published ClaimCheckEnvelope pointers."""
        return tuple(self._published)

    async def publish(self, envelope: ClaimCheckEnvelope) -> None:
        if not isinstance(envelope, ClaimCheckEnvelope):
            raise TypeError(
                "QueuePublisher only accepts immutable ClaimCheckEnvelope instances."
            )
        if self.fail_on_publish or not self.healthy:
            raise QueuePublishError("In-memory queue publisher is currently unavailable.")
        self._published.append(envelope)

    async def ping(self) -> bool:
        return self.healthy


@dataclass
class _QueuedItem:
    """Internal queue entry tracking delivery count and visibility availability."""

    envelope: ClaimCheckEnvelope
    enqueued_at: datetime
    delivery_attempt: int
    available_at: float


class InMemoryQueueBroker:
    """In-memory async Claim-Check broker implementing both QueuePublisher and QueueConsumer.

    Supports visibility timeouts, in-flight tracking, ack, delayed nack, and PHI-safe DLQ routing.
    """

    def __init__(
        self,
        *,
        healthy: bool = True,
        fail_on_publish: bool = False,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.healthy = healthy
        self.fail_on_publish = fail_on_publish
        self._clock: Callable[[], float] = clock or time.monotonic
        self._lock = asyncio.Lock()
        self._published_history: list[ClaimCheckEnvelope] = []
        self._ready: deque[_QueuedItem] = deque()
        self._in_flight: dict[str, tuple[_QueuedItem, float]] = {}
        self._dlq: list[DlqQueueEntry] = []

    @property
    def published(self) -> tuple[ClaimCheckEnvelope, ...]:
        """Immutable snapshot of all ClaimCheckEnvelopes ever published."""
        return tuple(self._published_history)

    @property
    def dlq_entries(self) -> tuple[DlqQueueEntry, ...]:
        """Immutable snapshot of dead-lettered entries (envelope + sanitized error_code only)."""
        return tuple(self._dlq)

    @property
    def in_flight_count(self) -> int:
        return len(self._in_flight)

    @property
    def queued_count(self) -> int:
        return len(self._ready)

    def _reclaim_expired_locked(self, now_mono: float) -> None:
        expired_handles = [
            handle
            for handle, (_item, deadline) in self._in_flight.items()
            if deadline <= now_mono
        ]
        for handle in expired_handles:
            item, _deadline = self._in_flight.pop(handle)
            item.available_at = now_mono
            self._ready.append(item)

    async def publish(self, envelope: ClaimCheckEnvelope) -> None:
        if not isinstance(envelope, ClaimCheckEnvelope):
            raise TypeError(
                "QueuePublisher only accepts immutable ClaimCheckEnvelope instances."
            )
        if self.fail_on_publish or not self.healthy:
            raise QueuePublishError("In-memory queue broker is currently unavailable.")

        now_mono = self._clock()
        now_utc = datetime.now(timezone.utc)
        async with self._lock:
            self._published_history.append(envelope)
            self._ready.append(
                _QueuedItem(
                    envelope=envelope,
                    enqueued_at=now_utc,
                    delivery_attempt=0,
                    available_at=now_mono,
                )
            )

    async def ping(self) -> bool:
        return self.healthy

    async def receive(
        self,
        max_messages: int,
        visibility_timeout_seconds: int | float,
    ) -> list[QueueMessage]:
        if max_messages < 1:
            raise ValueError("'max_messages' must be >= 1.")
        if visibility_timeout_seconds <= 0:
            raise ValueError("'visibility_timeout_seconds' must be > 0.")

        now_mono = self._clock()
        delivered: list[QueueMessage] = []

        async with self._lock:
            self._reclaim_expired_locked(now_mono)
            deferred: deque[_QueuedItem] = deque()

            while self._ready and len(delivered) < max_messages:
                item = self._ready.popleft()
                if item.available_at > now_mono:
                    deferred.append(item)
                    continue

                item.delivery_attempt += 1
                receipt_handle = str(uuid4())
                deadline = now_mono + float(visibility_timeout_seconds)
                self._in_flight[receipt_handle] = (item, deadline)
                delivered.append(
                    QueueMessage(
                        receipt_handle=receipt_handle,
                        envelope=item.envelope,
                        delivery_attempt=item.delivery_attempt,
                        enqueued_at=item.enqueued_at,
                    )
                )

            while deferred:
                self._ready.appendleft(deferred.pop())

        return delivered

    async def ack(self, receipt_handle: str) -> None:
        now_mono = self._clock()
        async with self._lock:
            self._reclaim_expired_locked(now_mono)
            if receipt_handle not in self._in_flight:
                raise ReceiptHandleNotFoundError(
                    "Receipt handle is unknown or its visibility timeout has expired."
                )
            del self._in_flight[receipt_handle]

    async def nack(self, receipt_handle: str, delay_seconds: int | float = 0) -> None:
        if delay_seconds < 0:
            raise ValueError("'delay_seconds' must be >= 0.")

        now_mono = self._clock()
        async with self._lock:
            self._reclaim_expired_locked(now_mono)
            entry = self._in_flight.pop(receipt_handle, None)
            if entry is None:
                raise ReceiptHandleNotFoundError(
                    "Receipt handle is unknown or its visibility timeout has expired."
                )
            item, _deadline = entry
            item.available_at = now_mono + float(delay_seconds)
            self._ready.append(item)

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
        async with self._lock:
            self._in_flight.pop(message.receipt_handle, None)
            self._dlq.append(entry)
