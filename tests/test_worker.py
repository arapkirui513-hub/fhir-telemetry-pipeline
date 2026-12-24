"""Unit tests for QueueConsumer, InMemoryQueueBroker, WorkerConfig, and TelemetryWorkerPool."""

from __future__ import annotations

import asyncio
import hashlib
import logging
from datetime import datetime, timezone
from uuid import uuid4

import pytest
from pydantic import ValidationError

from fhir_telemetry.contracts import ClaimCheckEnvelope, ClaimStatus, build_idempotency_key
from fhir_telemetry.queue import (
    InMemoryQueueBroker,
    QueueConsumer,
    QueueMessage,
    QueuePublisher,
    ReceiptHandleNotFoundError,
)
from fhir_telemetry.worker import (
    NonRetryableJobError,
    RetryableJobError,
    TelemetryWorkerPool,
    WorkerConfig,
)

UTC = timezone.utc


def _make_envelope(resource_id: str = "obs-001") -> ClaimCheckEnvelope:
    now = datetime(2026, 12, 24, 7, 30, 0, tzinfo=UTC)
    idem = build_idempotency_key("hosp-alpha", "Observation", resource_id, "1")
    return ClaimCheckEnvelope(
        claim_id=uuid4(),
        tenant_id="hosp-alpha",
        idempotency_key=idem,
        object_uri=f"s3://clinical-telemetry/tenants/hosp-alpha/raw/2026/12/24/{idem}.json",
        sha256_checksum=hashlib.sha256(idem.encode("utf-8")).hexdigest(),
        resource_type="Observation",
        schema_version="1.0.0",
        correlation_id=str(uuid4()),
        attempt_count=0,
        status=ClaimStatus.PENDING,
        created_at=now,
        updated_at=now,
    )


class _FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class TestWorkerConfig:
    def test_valid_configs_are_frozen_and_forbid_extra_fields(self) -> None:
        cfg = WorkerConfig(
            queue_name="fast_ingest",
            concurrency=8,
            prefetch_limit=4,
            job_timeout_seconds=15.0,
            visibility_timeout_seconds=60.0,
        )
        assert cfg.queue_name == "fast_ingest"
        assert cfg.prefetch_limit == 4

        with pytest.raises(ValidationError):
            cfg.concurrency = 16  # type: ignore[misc]

        with pytest.raises(ValidationError):
            WorkerConfig(
                queue_name="heavy_mapping",
                concurrency=2,
                prefetch_limit=2,
                job_timeout_seconds=20.0,
                visibility_timeout_seconds=60.0,
                unknown_setting=True,  # type: ignore[call-arg]
            )

    @pytest.mark.parametrize("bad_prefetch", [0, -1, 11, 50])
    def test_rejects_out_of_bounds_prefetch_limit(self, bad_prefetch: int) -> None:
        with pytest.raises(ValidationError):
            WorkerConfig(
                queue_name="fast_ingest",
                concurrency=4,
                prefetch_limit=bad_prefetch,
                job_timeout_seconds=10.0,
                visibility_timeout_seconds=30.0,
            )

    @pytest.mark.parametrize("bad_concurrency", [0, -2, 33, 64])
    def test_rejects_out_of_bounds_concurrency(self, bad_concurrency: int) -> None:
        with pytest.raises(ValidationError):
            WorkerConfig(
                queue_name="fast_ingest",
                concurrency=bad_concurrency,
                prefetch_limit=4,
                job_timeout_seconds=10.0,
                visibility_timeout_seconds=30.0,
            )

    @pytest.mark.parametrize(
        ("job_timeout", "visibility_timeout"),
        [(30.0, 30.0), (45.0, 30.0), (60.0, 59.9)],
    )
    def test_rejects_job_timeout_greater_than_or_equal_to_visibility_timeout(
        self,
        job_timeout: float,
        visibility_timeout: float,
    ) -> None:
        with pytest.raises(ValidationError, match="strictly less than"):
            WorkerConfig(
                queue_name="heavy_mapping",
                concurrency=4,
                prefetch_limit=2,
                job_timeout_seconds=job_timeout,
                visibility_timeout_seconds=visibility_timeout,
            )


class TestInMemoryQueueBroker:
    async def test_publish_receive_in_flight_visibility_and_ack_flow(self) -> None:
        clock = _FakeClock()
        broker = InMemoryQueueBroker(clock=clock)
        assert isinstance(broker, QueuePublisher)
        assert isinstance(broker, QueueConsumer)

        # Broker refuses raw JSON/PHI dicts
        with pytest.raises(TypeError):
            await broker.publish({"patient": "Jane Confidential Doe"})  # type: ignore[arg-type]

        env = _make_envelope("obs-vis-1")
        await broker.publish(env)
        assert broker.queued_count == 1
        assert broker.in_flight_count == 0

        # Receive moves message into in-flight with delivery_attempt == 1
        batch1 = await broker.receive(max_messages=5, visibility_timeout_seconds=30)
        assert len(batch1) == 1
        msg = batch1[0]
        assert isinstance(msg, QueueMessage)
        assert msg.envelope == env
        assert msg.delivery_attempt == 1
        assert broker.queued_count == 0
        assert broker.in_flight_count == 1

        # Invisible to other workers while in-flight before visibility timeout
        assert await broker.receive(max_messages=5, visibility_timeout_seconds=30) == []

        # Ack removes message permanently; second ack fails
        await broker.ack(msg.receipt_handle)
        assert broker.in_flight_count == 0
        assert broker.queued_count == 0
        with pytest.raises(ReceiptHandleNotFoundError):
            await broker.ack(msg.receipt_handle)

    async def test_visibility_expiry_and_delayed_nack_increment_delivery_attempt(self) -> None:
        clock = _FakeClock()
        broker = InMemoryQueueBroker(clock=clock)
        env = _make_envelope("obs-nack-1")
        await broker.publish(env)

        # Delivery 1 -> nack with 10s delay
        [msg1] = await broker.receive(max_messages=1, visibility_timeout_seconds=30)
        assert msg1.delivery_attempt == 1
        await broker.nack(msg1.receipt_handle, delay_seconds=10)
        assert broker.in_flight_count == 0
        assert broker.queued_count == 1

        # Not eligible before delay elapses
        clock.advance(9.0)
        assert await broker.receive(max_messages=1, visibility_timeout_seconds=30) == []

        # Eligible after delay elapses -> delivery_attempt == 2
        clock.advance(1.5)
        [msg2] = await broker.receive(max_messages=1, visibility_timeout_seconds=15)
        assert msg2.delivery_attempt == 2
        assert msg2.receipt_handle != msg1.receipt_handle

        # Simulate worker crash without ack/nack -> visibility timeout reclaims message
        clock.advance(16.0)
        [msg3] = await broker.receive(max_messages=1, visibility_timeout_seconds=15)
        assert msg3.delivery_attempt == 3
        await broker.ack(msg3.receipt_handle)

    async def test_send_to_dlq_stores_only_envelope_and_sanitized_error_code(self) -> None:
        broker = InMemoryQueueBroker()
        env = _make_envelope("obs-dlq-1")
        await broker.publish(env)
        [msg] = await broker.receive(max_messages=1, visibility_timeout_seconds=30)

        # Raw FHIR JSON / PHI in error_code must be rejected without echoing PHI
        raw_phi = '{"resourceType":"Observation","patient":"Jane Confidential Doe"}'
        with pytest.raises(ValueError) as exc_info:
            await broker.send_to_dlq(msg, raw_phi)
        assert "Jane Confidential Doe" not in str(exc_info.value)
        assert "resourceType" not in str(exc_info.value)
        assert len(broker.dlq_entries) == 0

        # Valid sanitized error_code succeeds and clears in-flight entry
        await broker.send_to_dlq(msg, "SHA256_INTEGRITY_MISMATCH")
        assert broker.in_flight_count == 0
        assert len(broker.dlq_entries) == 1
        entry = broker.dlq_entries[0]
        assert entry.envelope == env
        assert entry.error_code == "SHA256_INTEGRITY_MISMATCH"
        assert entry.delivery_attempt == 1
        serialized = entry.model_dump_json()
        assert "Jane Confidential Doe" not in serialized


class TestTelemetryWorkerPool:
    async def test_bounded_concurrency_and_acks_successful_jobs(self) -> None:
        broker = InMemoryQueueBroker()
        total_jobs = 6
        for i in range(total_jobs):
            await broker.publish(_make_envelope(f"obs-conc-{i}"))

        active = 0
        max_active = 0
        processed_ids: list[str] = []
        all_done = asyncio.Event()

        async def handler(envelope: ClaimCheckEnvelope) -> None:
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            try:
                await asyncio.sleep(0.03)
                processed_ids.append(envelope.idempotency_key)
                if len(processed_ids) == total_jobs:
                    all_done.set()
            finally:
                active -= 1

        cfg = WorkerConfig(
            queue_name="fast_ingest",
            concurrency=2,
            prefetch_limit=2,
            job_timeout_seconds=2.0,
            visibility_timeout_seconds=10.0,
            poll_interval_seconds=0.01,
        )
        pool = TelemetryWorkerPool(config=cfg, consumer=broker, handler=handler)

        runner = asyncio.create_task(pool.run())
        await asyncio.wait_for(all_done.wait(), timeout=3.0)
        await pool.stop()
        await asyncio.wait_for(runner, timeout=2.0)

        assert max_active == 2
        assert len(processed_ids) == total_jobs
        assert pool.acked_count == total_jobs
        assert pool.nacked_count == 0
        assert broker.queued_count == 0
        assert broker.in_flight_count == 0

    async def test_timeout_nacks_and_retries_then_routes_to_dlq_without_logging_phi(
        self,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        caplog.set_level(logging.INFO, logger="fhir_telemetry.worker")
        broker = InMemoryQueueBroker()
        env = _make_envelope("obs-timeout-1")
        await broker.publish(env)

        async def slow_handler(_envelope: ClaimCheckEnvelope) -> None:
            await asyncio.sleep(1.0)

        cfg = WorkerConfig(
            queue_name="heavy_mapping",
            concurrency=1,
            prefetch_limit=1,
            job_timeout_seconds=0.04,
            visibility_timeout_seconds=5.0,
            max_delivery_attempts=2,
            retry_delay_seconds=0,
            poll_interval_seconds=0.01,
        )
        pool = TelemetryWorkerPool(config=cfg, consumer=broker, handler=slow_handler)

        # Attempt 1 times out -> nacked and re-queued
        assert await pool.process_batch() == 1
        assert pool.timed_out_count == 1
        assert pool.nacked_count == 1
        assert pool.dlq_count == 0
        assert broker.queued_count == 1

        # Attempt 2 hits max_delivery_attempts -> routed to DLQ with JOB_TIMEOUT
        assert await pool.process_batch() == 1
        assert pool.timed_out_count == 2
        assert pool.dlq_count == 1
        assert broker.queued_count == 0
        assert len(broker.dlq_entries) == 1
        assert broker.dlq_entries[0].error_code == "JOB_TIMEOUT"
        assert broker.dlq_entries[0].envelope == env

    async def test_retryable_non_retryable_and_phi_safe_unhandled_exception(
        self,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        caplog.set_level(logging.INFO, logger="fhir_telemetry.worker")
        broker = InMemoryQueueBroker()
        env_retry = _make_envelope("obs-retry-1")
        env_poison = _make_envelope("obs-poison-1")
        env_crash = _make_envelope("obs-crash-1")
        await broker.publish(env_retry)
        await broker.publish(env_poison)
        await broker.publish(env_crash)

        async def handler(envelope: ClaimCheckEnvelope) -> None:
            if "obs-retry-1" in envelope.idempotency_key:
                raise RetryableJobError("TRANSIENT_DB_ERROR")
            if "obs-poison-1" in envelope.idempotency_key:
                raise NonRetryableJobError("MALFORMED_FHIR_PAYLOAD")
            raise RuntimeError("Upstream error leaked PHI: Jane Confidential Doe pat-ssn-999")

        cfg = WorkerConfig(
            queue_name="heavy_mapping",
            concurrency=3,
            prefetch_limit=3,
            job_timeout_seconds=2.0,
            visibility_timeout_seconds=10.0,
            max_delivery_attempts=3,
            retry_delay_seconds=0,
        )
        pool = TelemetryWorkerPool(config=cfg, consumer=broker, handler=handler)

        assert await pool.process_batch() == 3
        assert pool.nacked_count == 2
        assert pool.dlq_count == 1
        assert len(broker.dlq_entries) == 1
        assert broker.dlq_entries[0].error_code == "MALFORMED_FHIR_PAYLOAD"
        assert broker.dlq_entries[0].envelope == env_poison

        # Verify raw exception PHI was NEVER written to worker logs
        log_output = " ".join(record.getMessage() for record in caplog.records)
        assert "Jane Confidential Doe" not in log_output
        assert "pat-ssn-999" not in log_output

    async def test_graceful_shutdown_drains_in_flight_jobs_before_exit(self) -> None:
        broker = InMemoryQueueBroker()
        for i in range(5):
            await broker.publish(_make_envelope(f"obs-shutdown-{i}"))

        started_count = 0
        two_started = asyncio.Event()
        release_jobs = asyncio.Event()
        completed_ids: list[str] = []

        async def gated_handler(envelope: ClaimCheckEnvelope) -> None:
            nonlocal started_count
            started_count += 1
            if started_count >= 2:
                two_started.set()
            await release_jobs.wait()
            completed_ids.append(envelope.idempotency_key)

        cfg = WorkerConfig(
            queue_name="fast_ingest",
            concurrency=2,
            prefetch_limit=2,
            job_timeout_seconds=5.0,
            visibility_timeout_seconds=30.0,
            poll_interval_seconds=0.01,
        )
        pool = TelemetryWorkerPool(config=cfg, consumer=broker, handler=gated_handler)

        runner = asyncio.create_task(pool.run())
        await asyncio.wait_for(two_started.wait(), timeout=2.0)

        # Request graceful shutdown while 2 jobs are actively in-flight
        stop_task = asyncio.create_task(pool.stop())
        await asyncio.sleep(0.02)
        assert not stop_task.done()  # Still draining the 2 in-flight jobs

        # Let the 2 in-flight jobs complete
        release_jobs.set()
        await asyncio.wait_for(stop_task, timeout=2.0)
        await asyncio.wait_for(runner, timeout=2.0)

        # Exactly the 2 in-flight jobs finished and acked; remaining 3 stayed queued cleanly
        assert len(completed_ids) == 2
        assert pool.acked_count == 2
        assert pool.in_flight_count == 0
        assert broker.in_flight_count == 0
        assert broker.queued_count == 3
