"""Retry backoff policies and tenant-isolated DLQ replay tooling.

Strict invariants enforced:
- Exponential backoff with full jitter and clamped Retry-After support.
- Explicit operator-only DLQ replay via ClaimRepository.reopen_for_replay (DLQ_FAILED -> FAILED_RETRYABLE),
  preserving normal terminal CAS guards in ClaimRepository.transition_status.
- Dry-run mode verifies object availability without mutating DB state or publishing messages.
- Zero PHI or raw FHIR JSON in ReplayResult, logs, or exceptions.
"""

from __future__ import annotations

import asyncio
import logging
import math
import random
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime, timezone
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy.ext.asyncio import AsyncSession

from fhir_telemetry.contracts import ClaimCheckEnvelope
from fhir_telemetry.database import DatabaseSessionManager
from fhir_telemetry.models import TelemetryClaim
from fhir_telemetry.queue import QueuePublisher, QueuePublishError
from fhir_telemetry.repositories import (
    ClaimNotFoundError,
    ClaimRepository,
    InvalidStatusTransitionError,
    RepositoryError,
    SQLAlchemyClaimRepository,
)
from fhir_telemetry.storage import ObjectStoreClient, ObjectStoreError

logger = logging.getLogger(__name__)


class RetryPolicy(BaseModel):
    """Immutable exponential backoff + full jitter retry policy."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    max_attempts: int = Field(default=5, ge=1, le=20)
    base_delay_seconds: float = Field(default=1.0, gt=0)
    max_delay_seconds: float = Field(default=16.0, gt=0)
    max_retry_after_seconds: float = Field(default=300.0, gt=0)

    @model_validator(mode="after")
    def _validate_bounds(self) -> RetryPolicy:
        if self.base_delay_seconds > self.max_delay_seconds:
            raise ValueError("'base_delay_seconds' must be <= 'max_delay_seconds'.")
        if self.max_delay_seconds > self.max_retry_after_seconds:
            raise ValueError("'max_delay_seconds' must be <= 'max_retry_after_seconds'.")
        return self

    def should_retry(self, attempt: int) -> bool:
        """Return True if another retry is permitted after the given 1-indexed attempt."""
        if attempt < 1:
            raise ValueError("'attempt' must be >= 1.")
        return attempt < self.max_attempts

    def compute_backoff_delay(
        self,
        attempt: int,
        retry_after_seconds: float | None = None,
        rng: Callable[[float, float], float] = random.uniform,
    ) -> float:
        """Compute retry delay in seconds using full-jitter exponential backoff or clamped Retry-After."""
        if attempt < 1:
            raise ValueError("'attempt' must be >= 1.")

        if retry_after_seconds is not None:
            if not math.isfinite(retry_after_seconds) or retry_after_seconds < 0:
                raise ValueError("'retry_after_seconds' must be a finite non-negative number.")
            return min(float(retry_after_seconds), self.max_retry_after_seconds)

        exponential_cap = min(
            self.max_delay_seconds,
            self.base_delay_seconds * (2 ** (attempt - 1)),
        )
        sampled = float(rng(0.0, exponential_cap))
        return max(0.0, min(exponential_cap, sampled))


class ReplayResult(BaseModel):
    """Immutable, PHI-free summary returned by DlqReplayService.replay_claims."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    tenant_id: str = Field(..., min_length=1, max_length=128)
    dry_run: bool
    inspected: int = Field(..., ge=0)
    replayed: int = Field(..., ge=0)
    skipped: int = Field(..., ge=0)
    errors: int = Field(..., ge=0)
    replayed_claim_ids: tuple[UUID, ...] = ()


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _claim_to_envelope(claim: TelemetryClaim) -> ClaimCheckEnvelope:
    created_utc = _ensure_utc(claim.created_at)
    updated_utc = max(created_utc, _ensure_utc(claim.updated_at))
    return ClaimCheckEnvelope(
        claim_id=claim.claim_id,
        tenant_id=claim.tenant_id,
        idempotency_key=claim.idempotency_key,
        object_uri=claim.object_uri,
        sha256_checksum=claim.sha256_checksum,
        resource_type=claim.resource_type,
        schema_version=claim.schema_version,
        correlation_id=claim.correlation_id,
        attempt_count=claim.attempt_count,
        status=claim.status,
        created_at=created_utc,
        updated_at=updated_utc,
    )


class DlqReplayService:
    """Tenant-isolated, rate-limited DLQ inspection and Claim-Check replay service."""

    def __init__(
        self,
        *,
        session_manager: DatabaseSessionManager,
        queue_publisher: QueuePublisher,
        object_store: ObjectStoreClient,
        claim_repo_factory: Callable[[AsyncSession], ClaimRepository] = SQLAlchemyClaimRepository,
        sleep_fn: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._session_manager = session_manager
        self._queue_publisher = queue_publisher
        self._object_store = object_store
        self._claim_repo_factory = claim_repo_factory
        self._sleep_fn = sleep_fn

    async def replay_claims(
        self,
        tenant_id: str,
        *,
        claim_ids: Sequence[UUID] | None = None,
        error_code: str | None = None,
        max_items: int = 100,
        rate_limit_per_second: float = 10.0,
        dry_run: bool = True,
    ) -> ReplayResult:
        """Inspect or replay tenant-scoped DLQ_FAILED claims with object existence checks and rate limiting."""
        if (
            not tenant_id
            or not tenant_id.strip()
            or tenant_id != tenant_id.strip()
            or ":" in tenant_id
            or any(ch.isspace() or ord(ch) < 32 for ch in tenant_id)
        ):
            raise ValueError("'tenant_id' must be a valid non-empty tenant identifier.")
        if max_items < 1 or max_items > 10_000:
            raise ValueError("'max_items' must be between 1 and 10000.")
        if not math.isfinite(rate_limit_per_second) or rate_limit_per_second <= 0:
            raise ValueError("'rate_limit_per_second' must be a finite positive number.")

        async with self._session_manager.session() as session:
            claim_repo = self._claim_repo_factory(session)
            candidates = await claim_repo.list_dlq_claims(
                tenant_id,
                claim_ids=claim_ids,
                error_code=error_code,
                limit=max_items,
            )

        inspected = 0
        replayed = 0
        skipped = 0
        errors = 0
        replayed_ids: list[UUID] = []
        throttle_interval = 1.0 / rate_limit_per_second

        for claim in candidates:
            inspected += 1
            try:
                object_exists = await self._object_store.exists(claim.object_uri)
            except (ObjectStoreError, Exception):
                errors += 1
                logger.warning(
                    "dlq_replay_object_check_failed",
                    extra={
                        "tenant_id": tenant_id,
                        "claim_id": str(claim.claim_id),
                        "dry_run": dry_run,
                    },
                )
                continue

            if not object_exists:
                skipped += 1
                logger.warning(
                    "dlq_replay_skipped_missing_object",
                    extra={
                        "tenant_id": tenant_id,
                        "claim_id": str(claim.claim_id),
                        "dry_run": dry_run,
                    },
                )
                continue

            if dry_run:
                replayed += 1
                replayed_ids.append(claim.claim_id)
                continue

            if replayed > 0:
                await self._sleep_fn(throttle_interval)

            try:
                async with self._session_manager.transaction() as session:
                    claim_repo = self._claim_repo_factory(session)
                    reopened = await claim_repo.reopen_for_replay(claim.claim_id, tenant_id)
                    envelope = _claim_to_envelope(reopened)
            except (ClaimNotFoundError, InvalidStatusTransitionError):
                skipped += 1
                logger.info(
                    "dlq_replay_skipped_status_changed",
                    extra={
                        "tenant_id": tenant_id,
                        "claim_id": str(claim.claim_id),
                    },
                )
                continue
            except RepositoryError:
                errors += 1
                logger.warning(
                    "dlq_replay_db_reopen_failed",
                    extra={
                        "tenant_id": tenant_id,
                        "claim_id": str(claim.claim_id),
                    },
                )
                continue

            try:
                await self._queue_publisher.publish(envelope)
            except (QueuePublishError, Exception):
                errors += 1
                logger.warning(
                    "dlq_replay_publish_failed",
                    extra={
                        "tenant_id": tenant_id,
                        "claim_id": str(claim.claim_id),
                        "correlation_id": claim.correlation_id,
                    },
                )
                continue

            replayed += 1
            replayed_ids.append(reopened.claim_id)
            logger.info(
                "dlq_replay_enqueued",
                extra={
                    "tenant_id": tenant_id,
                    "claim_id": str(reopened.claim_id),
                    "correlation_id": reopened.correlation_id,
                },
            )

        return ReplayResult(
            tenant_id=tenant_id,
            dry_run=dry_run,
            inspected=inspected,
            replayed=replayed,
            skipped=skipped,
            errors=errors,
            replayed_claim_ids=tuple(replayed_ids),
        )
