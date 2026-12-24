"""Bounded-concurrency async worker pool for Claim-Check telemetry processing.

Enforces:
- Low prefetch limits (1-10) and bounded concurrency (1-32) via asyncio.Semaphore.
- Per-job timeouts strictly shorter than broker visibility timeouts.
- Decoupled handler callback accepting only immutable ClaimCheckEnvelope pointers.
- Graceful shutdown draining all in-flight jobs before exit.
- PHI-free structured logging (never logs raw FHIR JSON, payloads, or raw exception strings).
"""

from __future__ import annotations

import asyncio
import logging
import random
import re
from collections.abc import Awaitable, Callable
from typing import Final

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from fhir_telemetry.contracts import ClaimCheckEnvelope
from fhir_telemetry.queue import (
    QueueConsumer,
    QueueMessage,
    ReceiptHandleNotFoundError,
    _validate_error_code,
)
from fhir_telemetry.resilience import RetryPolicy

logger = logging.getLogger(__name__)

_QUEUE_NAME_RE: Final[re.Pattern[str]] = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$")

MessageHandler = Callable[[ClaimCheckEnvelope], Awaitable[None]]


class RetryableJobError(Exception):
    """Typed retryable worker failure carrying only a sanitized error_code (never PHI)."""

    def __init__(
        self,
        error_code: str = "RETRYABLE_JOB_ERROR",
        *,
        delay_seconds: int | float | None = None,
        retry_after_seconds: float | None = None,
    ) -> None:
        self.error_code = _validate_error_code(error_code)
        effective_delay = retry_after_seconds if retry_after_seconds is not None else delay_seconds
        if effective_delay is not None and effective_delay < 0:
            raise ValueError("'delay_seconds' / 'retry_after_seconds' must be >= 0.")
        self.delay_seconds = effective_delay
        self.retry_after_seconds = retry_after_seconds
        super().__init__(self.error_code)


class NonRetryableJobError(Exception):
    """Typed terminal worker failure routed directly to DLQ with a sanitized error_code."""

    def __init__(self, error_code: str = "NON_RETRYABLE_JOB_ERROR") -> None:
        self.error_code = _validate_error_code(error_code)
        super().__init__(self.error_code)


class WorkerConfig(BaseModel):
    """Immutable configuration for an isolated telemetry worker pool."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    queue_name: str = Field(..., min_length=1, max_length=64)
    concurrency: int = Field(default=4, ge=1, le=32)
    prefetch_limit: int = Field(default=4, ge=1, le=10)
    job_timeout_seconds: float = Field(default=25.0, gt=0)
    visibility_timeout_seconds: float = Field(default=60.0, gt=0)
    max_delivery_attempts: int = Field(default=5, ge=1, le=20)
    retry_delay_seconds: int = Field(default=0, ge=0)
    max_retry_delay_seconds: int = Field(default=300, ge=0)
    poll_interval_seconds: float = Field(default=0.05, gt=0, le=30.0)

    @field_validator("queue_name")
    @classmethod
    def _check_queue_name(cls, value: str) -> str:
        if not _QUEUE_NAME_RE.match(value):
            raise ValueError(
                "'queue_name' must start with an alphanumeric character and contain only letters, digits, '_', '.', or '-'."
            )
        return value

    @model_validator(mode="after")
    def _validate_timeout_ordering(self) -> WorkerConfig:
        if self.job_timeout_seconds >= self.visibility_timeout_seconds:
            raise ValueError(
                "'job_timeout_seconds' must be strictly less than 'visibility_timeout_seconds'."
            )
        if self.retry_delay_seconds > self.max_retry_delay_seconds:
            raise ValueError(
                "'retry_delay_seconds' must be less than or equal to 'max_retry_delay_seconds'."
            )
        return self


class TelemetryWorkerPool:
    """Bounded async worker pool consuming ClaimCheckEnvelope messages from a QueueConsumer."""

    def __init__(
        self,
        *,
        config: WorkerConfig,
        consumer: QueueConsumer,
        handler: MessageHandler,
        retry_policy: RetryPolicy | None = None,
        rng: Callable[[float, float], float] = random.uniform,
    ) -> None:
        self._config = config
        self._consumer = consumer
        self._handler = handler
        self._rng = rng
        if retry_policy is not None:
            self._retry_policy: RetryPolicy | None = retry_policy
        elif config.retry_delay_seconds > 0:
            max_delay = float(max(config.retry_delay_seconds, config.max_retry_delay_seconds))
            self._retry_policy = RetryPolicy(
                max_attempts=config.max_delivery_attempts,
                base_delay_seconds=float(config.retry_delay_seconds),
                max_delay_seconds=max_delay,
                max_retry_after_seconds=max(300.0, max_delay),
            )
        else:
            self._retry_policy = None
        self._semaphore = asyncio.Semaphore(config.concurrency)
        self._stop_event = asyncio.Event()
        self._in_flight_tasks: set[asyncio.Task[None]] = set()

        self._acked_count = 0
        self._nacked_count = 0
        self._dlq_count = 0
        self._timed_out_count = 0

    @property
    def config(self) -> WorkerConfig:
        return self._config

    @property
    def retry_policy(self) -> RetryPolicy | None:
        return self._retry_policy

    @property
    def acked_count(self) -> int:
        return self._acked_count

    @property
    def nacked_count(self) -> int:
        return self._nacked_count

    @property
    def dlq_count(self) -> int:
        return self._dlq_count

    @property
    def timed_out_count(self) -> int:
        return self._timed_out_count

    @property
    def in_flight_count(self) -> int:
        return len(self._in_flight_tasks)

    @property
    def is_stopping(self) -> bool:
        return self._stop_event.is_set()

    def request_stop(self) -> None:
        """Signal the worker loop to stop polling new messages while draining in-flight jobs."""
        self._stop_event.set()

    async def stop(self) -> None:
        """Gracefully stop polling and await completion of all in-flight jobs."""
        self._stop_event.set()
        await self._drain_in_flight()

    async def _drain_in_flight(self) -> None:
        while self._in_flight_tasks:
            pending = tuple(self._in_flight_tasks)
            await asyncio.gather(*pending, return_exceptions=True)
            for task in pending:
                if task.done():
                    self._in_flight_tasks.discard(task)

    def _visibility_timeout_arg(self) -> int:
        v = self._config.visibility_timeout_seconds
        return int(v) if float(v).is_integer() else v  # type: ignore[return-value]

    def _should_dead_letter(self, delivery_attempt: int) -> bool:
        if self._retry_policy is not None:
            return not self._retry_policy.should_retry(delivery_attempt)
        return delivery_attempt >= self._config.max_delivery_attempts

    def _compute_retry_delay(
        self,
        delivery_attempt: int,
        delay_override: int | float | None,
    ) -> int | float:
        if self._retry_policy is not None:
            return self._retry_policy.compute_backoff_delay(
                attempt=delivery_attempt,
                retry_after_seconds=float(delay_override) if delay_override is not None else None,
                rng=self._rng,
            )
        if delay_override is not None:
            return min(delay_override, self._config.max_retry_delay_seconds)
        return 0

    async def _nack_or_dlq(
        self,
        message: QueueMessage,
        *,
        error_code: str,
        delay_override: int | float | None = None,
    ) -> None:
        env = message.envelope
        if self._should_dead_letter(message.delivery_attempt):
            await self._consumer.send_to_dlq(message, error_code)
            self._dlq_count += 1
            logger.warning(
                "worker_message_dead_lettered",
                extra={
                    "queue_name": self._config.queue_name,
                    "claim_id": str(env.claim_id),
                    "tenant_id": env.tenant_id,
                    "correlation_id": env.correlation_id,
                    "delivery_attempt": message.delivery_attempt,
                    "error_code": error_code,
                },
            )
            return

        delay = self._compute_retry_delay(message.delivery_attempt, delay_override)
        try:
            await self._consumer.nack(message.receipt_handle, delay_seconds=delay)
            self._nacked_count += 1
        except ReceiptHandleNotFoundError:
            logger.warning(
                "worker_nack_receipt_expired",
                extra={
                    "queue_name": self._config.queue_name,
                    "claim_id": str(env.claim_id),
                    "tenant_id": env.tenant_id,
                    "correlation_id": env.correlation_id,
                    "delivery_attempt": message.delivery_attempt,
                    "error_code": error_code,
                },
            )
            return

        logger.warning(
            "worker_message_nacked",
            extra={
                "queue_name": self._config.queue_name,
                "claim_id": str(env.claim_id),
                "tenant_id": env.tenant_id,
                "correlation_id": env.correlation_id,
                "delivery_attempt": message.delivery_attempt,
                "delay_seconds": delay,
                "error_code": error_code,
            },
        )

    async def _process_message(self, message: QueueMessage) -> None:
        env = message.envelope
        async with self._semaphore:
            try:
                await asyncio.wait_for(
                    self._handler(env),
                    timeout=self._config.job_timeout_seconds,
                )
            except TimeoutError:
                self._timed_out_count += 1
                await self._nack_or_dlq(message, error_code="JOB_TIMEOUT")
                return
            except NonRetryableJobError as exc:
                await self._consumer.send_to_dlq(message, exc.error_code)
                self._dlq_count += 1
                logger.warning(
                    "worker_message_non_retryable_dlq",
                    extra={
                        "queue_name": self._config.queue_name,
                        "claim_id": str(env.claim_id),
                        "tenant_id": env.tenant_id,
                        "correlation_id": env.correlation_id,
                        "delivery_attempt": message.delivery_attempt,
                        "error_code": exc.error_code,
                    },
                )
                return
            except RetryableJobError as exc:
                await self._nack_or_dlq(
                    message,
                    error_code=exc.error_code,
                    delay_override=exc.delay_seconds,
                )
                return
            except Exception:
                # Never log raw exception text that could contain upstream payloads or PHI.
                await self._nack_or_dlq(message, error_code="UNHANDLED_WORKER_ERROR")
                return

            try:
                await self._consumer.ack(message.receipt_handle)
                self._acked_count += 1
            except ReceiptHandleNotFoundError:
                logger.warning(
                    "worker_ack_receipt_expired",
                    extra={
                        "queue_name": self._config.queue_name,
                        "claim_id": str(env.claim_id),
                        "tenant_id": env.tenant_id,
                        "correlation_id": env.correlation_id,
                        "delivery_attempt": message.delivery_attempt,
                    },
                )
                return

            logger.info(
                "worker_message_acked",
                extra={
                    "queue_name": self._config.queue_name,
                    "claim_id": str(env.claim_id),
                    "tenant_id": env.tenant_id,
                    "correlation_id": env.correlation_id,
                    "delivery_attempt": message.delivery_attempt,
                },
            )

    def _spawn_task(self, message: QueueMessage) -> asyncio.Task[None]:
        task = asyncio.create_task(self._process_message(message))
        self._in_flight_tasks.add(task)
        task.add_done_callback(self._in_flight_tasks.discard)
        return task

    async def process_batch(self) -> int:
        """Receive and process a single bounded batch, awaiting completion of all spawned tasks."""
        available_slots = self._config.concurrency - len(self._in_flight_tasks)
        if available_slots <= 0:
            return 0
        batch_size = min(self._config.prefetch_limit, available_slots)
        messages = await self._consumer.receive(
            max_messages=batch_size,
            visibility_timeout_seconds=self._visibility_timeout_arg(),
        )
        if not messages:
            return 0
        tasks = [self._spawn_task(msg) for msg in messages]
        await asyncio.gather(*tasks, return_exceptions=True)
        return len(messages)

    async def run(self) -> None:
        """Continuously poll and process messages until stop() is requested, then drain in-flight jobs."""
        self._stop_event.clear()
        try:
            while not self._stop_event.is_set():
                available_slots = self._config.concurrency - len(self._in_flight_tasks)
                if available_slots <= 0:
                    stop_waiter = asyncio.create_task(self._stop_event.wait())
                    wait_set: set[asyncio.Task[object]] = set(self._in_flight_tasks)
                    wait_set.add(stop_waiter)
                    try:
                        done, _ = await asyncio.wait(
                            wait_set,
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                        for task in done:
                            if task is not stop_waiter:
                                self._in_flight_tasks.discard(task)  # type: ignore[arg-type]
                    finally:
                        stop_waiter.cancel()
                    continue

                batch_size = min(self._config.prefetch_limit, available_slots)
                messages = await self._consumer.receive(
                    max_messages=batch_size,
                    visibility_timeout_seconds=self._visibility_timeout_arg(),
                )
                if not messages:
                    try:
                        await asyncio.wait_for(
                            self._stop_event.wait(),
                            timeout=self._config.poll_interval_seconds,
                        )
                    except TimeoutError:
                        pass
                    continue

                for message in messages:
                    self._spawn_task(message)
        finally:
            await self._drain_in_flight()
