"""FastAPI ingest, job status, and health endpoints for the FHIR telemetry pipeline.

Strict Claim-Check & PHI Safety invariants:
- Uploads raw payload bytes to ObjectStoreClient BEFORE inserting into telemetry_claims.
- Publishes only immutable ClaimCheckEnvelope metadata to QueuePublisher.
- All DB reads/writes go strictly through ClaimRepository / ObservationRepository / DlqAuditRepository.
- Validation and runtime error responses never echo raw FHIR JSON or PHI.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timezone
from typing import Any, Literal
from uuid import UUID, uuid4

from fastapi import FastAPI, Header, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from pydantic import BaseModel, ConfigDict, ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from fhir_telemetry.contracts import (
    MAX_TELEMETRY_PAYLOAD_BYTES,
    ClaimCheckEnvelope,
    ClaimStatus,
    TelemetryIngestRequest,
)
from fhir_telemetry.database import DatabaseSessionManager
from fhir_telemetry.demo_ui import render_demo_html
from fhir_telemetry.models import FhirObservation, TelemetryClaim
from fhir_telemetry.queue import QueuePublisher, QueuePublishError
from fhir_telemetry.repositories import (
    ClaimRepository,
    DlqAuditRepository,
    ObservationRepository,
    RepositoryError,
    SQLAlchemyClaimRepository,
    SQLAlchemyDlqAuditRepository,
    SQLAlchemyObservationRepository,
)
from fhir_telemetry.storage import (
    ObjectAlreadyExistsError,
    ObjectStoreClient,
    ObjectStoreError,
    build_object_key,
)


class TelemetryIngestResponse(BaseModel):
    """HTTP 202 response returned after Claim-Check ingestion."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    claim_id: UUID
    correlation_id: str
    status: ClaimStatus
    idempotency_key: str
    status_url: str


class JobStatusResponse(BaseModel):
    """Tenant-scoped claim lifecycle metadata response (never contains raw payload or PHI)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    claim_id: UUID
    status: ClaimStatus
    attempt_count: int
    resource_type: str
    updated_at: datetime
    error_code: str | None = None


class JobObservationsResponse(BaseModel):
    """Tenant-scoped normalized HL7 FHIR R4 Observation resources persisted for a claim."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    claim_id: UUID
    status: ClaimStatus
    observation_count: int
    observations: list[dict[str, Any]]


class LivenessResponse(BaseModel):
    """Response for GET /health/live."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    status: Literal["ok"]


class ReadinessResponse(BaseModel):
    """Response for GET /health/ready."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    status: Literal["ok", "unavailable"]
    queue: Literal["ok", "unavailable"]


def _ensure_utc(dt: datetime) -> datetime:
    """Normalize naive (SQLite) or aware (PostgreSQL) timestamps to timezone-aware UTC."""
    if dt.tzinfo is None or dt.utcoffset() is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _claim_to_envelope(claim: TelemetryClaim) -> ClaimCheckEnvelope:
    """Convert a persisted TelemetryClaim row into an immutable ClaimCheckEnvelope."""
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
        created_at=_ensure_utc(claim.created_at),
        updated_at=_ensure_utc(claim.updated_at),
    )


def _sanitize_validation_errors(
    errors: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Strip 'input' and 'ctx' from Pydantic/FastAPI validation errors so PHI never leaks."""
    sanitized: list[dict[str, Any]] = []
    for err in errors:
        raw_loc = err.get("loc", ())
        loc = [item if isinstance(item, (str, int)) else str(item) for item in raw_loc]
        err_type = str(err.get("type", "validation_error"))
        raw_msg = str(err.get("msg", "Invalid value"))
        # Strip 'Value error, ' prefix while never echoing user input
        clean_msg = raw_msg.removeprefix("Value error, ")
        sanitized.append(
            {
                "loc": loc,
                "type": err_type,
                "msg": clean_msg,
            }
        )
    return sanitized


def _validate_tenant_header(tenant_id: str | None) -> str | None:
    """Validate X-Tenant-ID header without echoing untrusted values."""
    if tenant_id is None:
        return None
    if (
        not tenant_id
        or not tenant_id.strip()
        or tenant_id != tenant_id.strip()
        or len(tenant_id) > 128
        or ":" in tenant_id
        or any(ch.isspace() or ord(ch) < 32 for ch in tenant_id)
    ):
        return None
    return tenant_id


def _safe_correlation_id(header_value: str | None) -> str | None:
    """Accept a valid X-Correlation-ID header or fall back to a generated UUID."""
    if header_value is None:
        return None
    stripped = header_value.strip()
    if (
        not stripped
        or len(stripped) > 128
        or any(ord(ch) < 32 or ch in "{}" for ch in stripped)
    ):
        return None
    return stripped


def create_app(
    *,
    object_store: ObjectStoreClient,
    queue_publisher: QueuePublisher,
    session_manager: DatabaseSessionManager | None = None,
    claim_repository: ClaimRepository | None = None,
    observation_repository: ObservationRepository | None = None,
    dlq_repository: DlqAuditRepository | None = None,
    claim_repo_factory: Callable[[AsyncSession], ClaimRepository] = SQLAlchemyClaimRepository,
    observation_repo_factory: Callable[[AsyncSession], ObservationRepository] = SQLAlchemyObservationRepository,
    dlq_repo_factory: Callable[[AsyncSession], DlqAuditRepository] = SQLAlchemyDlqAuditRepository,
) -> FastAPI:
    """FastAPI application factory with injected storage, repositories, and queue publisher."""
    if session_manager is None and claim_repository is None:
        raise ValueError("Either 'session_manager' or 'claim_repository' must be provided.")

    app = FastAPI(
        title="FHIR Telemetry Ingestion API",
        version="0.1.0",
    )
    app.state.object_store = object_store
    app.state.queue_publisher = queue_publisher
    app.state.session_manager = session_manager
    app.state.observation_repository = observation_repository

    @app.exception_handler(RequestValidationError)
    async def _handle_request_validation_error(
        _request: Request,
        exc: RequestValidationError,
    ) -> JSONResponse:
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            content={
                "error_code": "VALIDATION_ERROR",
                "errors": _sanitize_validation_errors(exc.errors()),
            },
        )

    async def _create_claim_in_tx(envelope: ClaimCheckEnvelope) -> tuple[TelemetryClaim, bool]:
        if session_manager is not None:
            async with session_manager.transaction() as session:
                repo = claim_repo_factory(session)
                return await repo.create_claim(envelope)
        assert claim_repository is not None
        return await claim_repository.create_claim(envelope)

    async def _lookup_claim_by_key(
        tenant_id: str,
        idempotency_key: str,
    ) -> TelemetryClaim | None:
        if session_manager is not None:
            async with session_manager.session() as session:
                repo = claim_repo_factory(session)
                return await repo.get_by_idempotency_key(tenant_id, idempotency_key)
        assert claim_repository is not None
        return await claim_repository.get_by_idempotency_key(tenant_id, idempotency_key)

    async def _lookup_claim_and_error_code(
        claim_id: UUID,
        tenant_id: str,
    ) -> tuple[TelemetryClaim | None, str | None]:
        if session_manager is not None:
            async with session_manager.session() as session:
                c_repo = claim_repo_factory(session)
                claim = await c_repo.get_by_id(claim_id, tenant_id)
                if claim is None:
                    return None, None
                error_code: str | None = None
                if claim.status in {ClaimStatus.FAILED_RETRYABLE, ClaimStatus.DLQ_FAILED}:
                    d_repo = dlq_repo_factory(session)
                    audits = await d_repo.get_by_claim_id(claim.claim_id, tenant_id)
                    if audits:
                        error_code = audits[-1].error_code
                return claim, error_code

        assert claim_repository is not None
        claim = await claim_repository.get_by_id(claim_id, tenant_id)
        if claim is None:
            return None, None
        error_code = None
        if (
            dlq_repository is not None
            and claim.status in {ClaimStatus.FAILED_RETRYABLE, ClaimStatus.DLQ_FAILED}
        ):
            audits = await dlq_repository.get_by_claim_id(claim.claim_id, tenant_id)
            if audits:
                error_code = audits[-1].error_code
        return claim, error_code

    async def _lookup_claim_and_observations(
        claim_id: UUID,
        tenant_id: str,
    ) -> tuple[TelemetryClaim | None, list[FhirObservation]]:
        if session_manager is not None:
            async with session_manager.session() as session:
                c_repo = claim_repo_factory(session)
                claim = await c_repo.get_by_id(claim_id, tenant_id)
                if claim is None:
                    return None, []
                o_repo = observation_repo_factory(session)
                observations = await o_repo.get_by_claim_id(claim.claim_id, tenant_id)
                return claim, observations

        assert claim_repository is not None
        claim = await claim_repository.get_by_id(claim_id, tenant_id)
        if claim is None:
            return None, []
        if observation_repository is None:
            return claim, []
        observations = await observation_repository.get_by_claim_id(claim.claim_id, tenant_id)
        return claim, observations

    @app.post(
        "/v1/telemetry/ingest",
        status_code=status.HTTP_202_ACCEPTED,
        response_model=TelemetryIngestResponse,
    )
    async def ingest_telemetry(request: Request) -> TelemetryIngestResponse | JSONResponse:
        raw_bytes = await request.body()
        if not raw_bytes:
            return JSONResponse(
                status_code=status.HTTP_400_BAD_REQUEST,
                content={
                    "error_code": "EMPTY_PAYLOAD",
                    "detail": "Request body must not be empty.",
                },
            )
        if len(raw_bytes) > MAX_TELEMETRY_PAYLOAD_BYTES:
            return JSONResponse(
                status_code=status.HTTP_400_BAD_REQUEST,
                content={
                    "error_code": "PAYLOAD_TOO_LARGE",
                    "detail": f"Payload exceeds maximum allowed size of {MAX_TELEMETRY_PAYLOAD_BYTES} bytes.",
                },
            )

        try:
            parsed = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return JSONResponse(
                status_code=status.HTTP_400_BAD_REQUEST,
                content={
                    "error_code": "MALFORMED_JSON",
                    "detail": "Request body must be valid UTF-8 JSON.",
                },
            )

        if not isinstance(parsed, dict):
            return JSONResponse(
                status_code=status.HTTP_400_BAD_REQUEST,
                content={
                    "error_code": "MALFORMED_JSON",
                    "detail": "Request body must be a JSON object.",
                },
            )

        try:
            ingest_req = TelemetryIngestRequest.model_validate(parsed)
        except ValidationError as exc:
            sanitized = _sanitize_validation_errors(exc.errors())
            is_size_bound = any("exceeds maximum allowed size" in e["msg"] for e in sanitized)
            if is_size_bound:
                return JSONResponse(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    content={
                        "error_code": "PAYLOAD_TOO_LARGE",
                        "detail": f"Payload exceeds maximum allowed size of {MAX_TELEMETRY_PAYLOAD_BYTES} bytes.",
                    },
                )
            return JSONResponse(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                content={
                    "error_code": "VALIDATION_ERROR",
                    "errors": sanitized,
                },
            )

        idempotency_key = ingest_req.idempotency_key
        correlation_id = (
            ingest_req.correlation_id
            or _safe_correlation_id(request.headers.get("X-Correlation-ID"))
            or str(uuid4())
        )
        object_key = build_object_key(
            ingest_req.tenant_id,
            idempotency_key,
            ingest_req.recorded_at,
        )

        # Claim-Check Rule: Upload raw payload to object storage BEFORE any DB insert.
        claim: TelemetryClaim | None = None
        created = False

        try:
            receipt = await object_store.put_object(
                object_key,
                raw_bytes,
                content_type="application/json",
            )
        except ObjectAlreadyExistsError:
            try:
                claim = await _lookup_claim_by_key(ingest_req.tenant_id, idempotency_key)
            except RepositoryError:
                return JSONResponse(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    content={
                        "error_code": "DATABASE_UNAVAILABLE",
                        "detail": "Unable to verify existing telemetry claim.",
                    },
                )
            if claim is None:
                return JSONResponse(
                    status_code=status.HTTP_409_CONFLICT,
                    content={
                        "error_code": "ORPHANED_OBJECT_CONFLICT",
                        "detail": "Object already exists in storage without a matching claim record.",
                    },
                )
        except ObjectStoreError:
            return JSONResponse(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                content={
                    "error_code": "OBJECT_STORE_UNAVAILABLE",
                    "detail": "Failed to persist raw telemetry payload to object storage.",
                },
            )
        else:
            now = datetime.now(timezone.utc)
            new_envelope = ClaimCheckEnvelope(
                claim_id=uuid4(),
                tenant_id=ingest_req.tenant_id,
                idempotency_key=idempotency_key,
                object_uri=receipt.object_uri,
                sha256_checksum=receipt.sha256_checksum,
                resource_type=ingest_req.resource_type,
                schema_version=ingest_req.schema_version,
                correlation_id=correlation_id,
                attempt_count=0,
                status=ClaimStatus.PENDING,
                created_at=now,
                updated_at=now,
            )
            try:
                claim, created = await _create_claim_in_tx(new_envelope)
            except RepositoryError:
                return JSONResponse(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    content={
                        "error_code": "DATABASE_UNAVAILABLE",
                        "detail": "Failed to persist telemetry claim record.",
                    },
                )

        assert claim is not None
        publish_envelope = _claim_to_envelope(claim)

        if created or claim.status in {ClaimStatus.PENDING, ClaimStatus.FAILED_RETRYABLE}:
            try:
                await queue_publisher.publish(publish_envelope)
            except (QueuePublishError, Exception):
                return JSONResponse(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    content={
                        "error_code": "QUEUE_PUBLISH_FAILED",
                        "detail": "Claim persisted, but enqueueing for asynchronous processing failed.",
                    },
                )

        return TelemetryIngestResponse(
            claim_id=claim.claim_id,
            correlation_id=claim.correlation_id,
            status=claim.status,
            idempotency_key=claim.idempotency_key,
            status_url=f"/v1/telemetry/jobs/{claim.claim_id}",
        )

    @app.get(
        "/v1/telemetry/jobs/{claim_id}",
        response_model=JobStatusResponse,
    )
    async def get_job_status(
        claim_id: UUID,
        x_tenant_id: str | None = Header(default=None, alias="X-Tenant-ID"),
    ) -> JobStatusResponse | JSONResponse:
        tenant_id = _validate_tenant_header(x_tenant_id)
        if tenant_id is None:
            return JSONResponse(
                status_code=status.HTTP_400_BAD_REQUEST,
                content={
                    "error_code": "INVALID_TENANT_HEADER",
                    "detail": "A valid non-empty 'X-Tenant-ID' header is required.",
                },
            )

        try:
            claim, error_code = await _lookup_claim_and_error_code(claim_id, tenant_id)
        except RepositoryError:
            return JSONResponse(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                content={
                    "error_code": "DATABASE_UNAVAILABLE",
                    "detail": "Unable to retrieve telemetry job status.",
                },
            )

        if claim is None:
            return JSONResponse(
                status_code=status.HTTP_404_NOT_FOUND,
                content={
                    "error_code": "CLAIM_NOT_FOUND",
                    "detail": "Telemetry job not found.",
                },
            )

        return JobStatusResponse(
            claim_id=claim.claim_id,
            status=claim.status,
            attempt_count=claim.attempt_count,
            resource_type=claim.resource_type,
            updated_at=_ensure_utc(claim.updated_at),
            error_code=error_code,
        )

    @app.get(
        "/v1/telemetry/jobs/{claim_id}/observations",
        response_model=JobObservationsResponse,
    )
    async def get_job_observations(
        claim_id: UUID,
        x_tenant_id: str | None = Header(default=None, alias="X-Tenant-ID"),
    ) -> JobObservationsResponse | JSONResponse:
        tenant_id = _validate_tenant_header(x_tenant_id)
        if tenant_id is None:
            return JSONResponse(
                status_code=status.HTTP_400_BAD_REQUEST,
                content={
                    "error_code": "INVALID_TENANT_HEADER",
                    "detail": "A valid non-empty 'X-Tenant-ID' header is required.",
                },
            )

        try:
            claim, observations = await _lookup_claim_and_observations(claim_id, tenant_id)
        except RepositoryError:
            return JSONResponse(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                content={
                    "error_code": "DATABASE_UNAVAILABLE",
                    "detail": "Unable to retrieve mapped FHIR observations.",
                },
            )

        if claim is None:
            return JSONResponse(
                status_code=status.HTTP_404_NOT_FOUND,
                content={
                    "error_code": "CLAIM_NOT_FOUND",
                    "detail": "Telemetry job not found.",
                },
            )

        fhir_docs = [obs.fhir_payload for obs in observations]
        return JobObservationsResponse(
            claim_id=claim.claim_id,
            status=claim.status,
            observation_count=len(fhir_docs),
            observations=fhir_docs,
        )

    @app.get("/", include_in_schema=False)
    async def root_redirect() -> RedirectResponse:
        return RedirectResponse(
            url="/demo",
            status_code=status.HTTP_307_TEMPORARY_REDIRECT,
        )

    @app.get("/demo", response_class=HTMLResponse, include_in_schema=False)
    async def interactive_demo() -> HTMLResponse:
        return HTMLResponse(content=render_demo_html())

    @app.get(
        "/health/live",
        response_model=LivenessResponse,
    )
    async def health_live() -> LivenessResponse:
        return LivenessResponse(status="ok")

    @app.get(
        "/health/ready",
        response_model=ReadinessResponse,
    )
    async def health_ready() -> ReadinessResponse | JSONResponse:
        try:
            queue_ok = await queue_publisher.ping()
        except Exception:
            queue_ok = False

        if not queue_ok:
            return JSONResponse(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                content=ReadinessResponse(status="unavailable", queue="unavailable").model_dump(),
            )
        return ReadinessResponse(status="ok", queue="ok")

    return app
