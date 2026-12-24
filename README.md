# fhir-telemetry-pipeline

[![CI](https://github.com/arapkirui513-hub/fhir-telemetry-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/arapkirui513-hub/fhir-telemetry-pipeline/actions/workflows/ci.yml)

Asynchronous clinical telemetry ingestion pipeline that validates, normalizes, and maps raw biomedical device data to **HL7 FHIR R4** `Observation` resources using a **Claim-Check architecture**, **FastAPI**, **PostgreSQL (SQLAlchemy 2.0 + `asyncpg`)**, and **SHA-256 object storage verification**.

## Plain-English Overview (For Non-Technical Readers)

### What problem does this solve?
Hospital bedside monitors and wearable health devices constantly measure vital signs like heart rate and blood oxygen (SpO2). Different medical devices report those readings in different formats, while hospital medical record systems require one universal healthcare standard (**HL7 FHIR R4**). At the same time, patient data is strictly regulated: readings must never be lost, duplicated during network glitches, altered silently, or accidentally exposed in system logs.

### How does it work? (The "Secure Coat-Check" Pattern)
Instead of passing sensitive patient data around through background queues, this system works like a **secure coat-check counter**:

1. **Lock the original reading in a vault:** When a device sends vital signs, the system immediately saves the original data into encrypted, write-once storage and creates a tamper-evident digital fingerprint (a SHA-256 checksum).
2. **Hand out only a numbered ticket:** The system puts a lightweight tracking ticket (a *Claim Check*) into its background work queue—never the patient's health data itself.
3. **Verify before translating:** Background workers pick up the ticket, fetch the locked file, verify that its digital fingerprint still matches (proving zero corruption or tampering), and translate the raw device measurements into standardized clinical vital-sign records.
4. **Recover safely from errors:** If a temporary outage occurs, the system automatically retries with smart delays without creating duplicate patient records. If a file is corrupted or unreadable, it is quarantined for safe review and controlled replay—without ever leaking patient details into error messages or logs.

### Why it matters
- **Patient privacy by design:** Sensitive patient information never appears in message queues, error screens, or operational logs.
- **Data integrity:** Every reading is cryptographically verified before it becomes part of a clinical record.
- **Reliability at scale:** Handles bursts of device readings asynchronously, prevents duplicates on network retries, and supports multi-hospital data isolation.

## Architecture Summary

```text
Device / Gateway
      │  POST /v1/telemetry/ingest (strict Pydantic v2 validation, bounded size)
      ▼
FastAPI Ingest API (api.py)
  1. Upload raw bytes to WORM ObjectStoreClient (KMS + streaming SHA-256)
  2. Insert TelemetryClaim via ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
  3. Publish lightweight ClaimCheckEnvelope ONLY (zero raw FHIR JSON / PHI)
  4. Return HTTP 202 Accepted + /v1/telemetry/jobs/{claim_id}
      │
      ▼
Claim-Check Broker (queue.py) ──► Bounded TelemetryWorkerPool (worker.py)
                                        │  asyncio.Semaphore + job timeout < visibility timeout
                                        ▼
                                 ClaimCheckProcessor (processor.py)
                                   1. Atomic CAS: PENDING|FAILED_RETRYABLE -> PROCESSING
                                   2. Fetch raw bytes & re-verify SHA-256 BEFORE JSON parsing
                                   3. Normalize to HL7 FHIR R4 (LOINC/UCUM) via MapperService
                                   4. Single DB transaction: insert fhir_observations + COMPLETED
                                   5. Permanent failures -> DLQ_FAILED + telemetry_dlq_audit
                                      Transient failures -> FAILED_RETRYABLE + full-jitter backoff
```

### Anti-Hallucination & PHI Safety Contract
- **Fixed relational schema**: strictly 3 PostgreSQL tables — `telemetry_claims` (`UNIQUE(tenant_id, idempotency_key)`), `fhir_observations`, and `telemetry_dlq_audit`.
- **Fixed lifecycle enum**: `ClaimStatus` = `PENDING`, `PROCESSING`, `COMPLETED`, `FAILED_RETRYABLE`, `DLQ_FAILED`. Normal CAS transitions treat `COMPLETED` and `DLQ_FAILED` as terminal; operator replay uses an explicit `reopen_for_replay` (`DLQ_FAILED -> FAILED_RETRYABLE`) path.
- **Deterministic idempotency & storage keys**:
  - Idempotency key: `{tenant_id}:{resource_type}:{resource_id}:{version_id}`
  - WORM object key: `tenants/{tenant_id}/raw/{yyyy}/{mm}/{dd}/{idempotency_key}.json`
- **Zero PHI leakage**: raw FHIR JSON and PHI never appear on message brokers, in logs, in HTTP 400/422 error responses, in `telemetry_dlq_audit`, or in exception strings.
- **Strict persistence ordering**: object-store upload always precedes `telemetry_claims` insert; all database access uses SQLAlchemy 2.0 `AsyncSession` transactions inside repository modules.

## Module Layout

| Module | Responsibility |
| --- | --- |
| `src/fhir_telemetry/contracts.py` | `ClaimStatus`, frozen `ClaimCheckEnvelope`, deterministic idempotency key builder, and bounded inbound `TelemetryIngestRequest` / `TelemetryMeasurement` models |
| `src/fhir_telemetry/models.py` | SQLAlchemy 2.0 ORM definitions for `telemetry_claims`, `fhir_observations`, and `telemetry_dlq_audit` with FKs, unique constraints, and composite indexes |
| `src/fhir_telemetry/storage.py` | Async `ObjectStoreClient` protocol, `ObjectReceipt`, streaming SHA-256 verification, deterministic key builder, WORM `InMemoryObjectStoreClient`, and KMS/WORM `S3ObjectStoreClient` |
| `src/fhir_telemetry/database.py` | Async SQLAlchemy 2.0 engine setup (`asyncpg` / `aiosqlite`) and transactional `DatabaseSessionManager` |
| `src/fhir_telemetry/repositories.py` | Async `ClaimRepository`, `ObservationRepository`, and `DlqAuditRepository` with `ON CONFLICT DO NOTHING`, atomic CAS transitions, tenant isolation, and explicit replay reopen |
| `src/fhir_telemetry/queue.py` | `QueuePublisher`, `QueueConsumer`, `QueueMessage`, `DlqQueueEntry`, `InMemoryQueuePublisher`, and `InMemoryQueueBroker` |
| `src/fhir_telemetry/api.py` | FastAPI `create_app(...)` factory exposing `POST /v1/telemetry/ingest`, `GET /v1/telemetry/jobs/{claim_id}`, `GET /health/live`, and `GET /health/ready` |
| `src/fhir_telemetry/worker.py` | `WorkerConfig` (prefetch 1–10, job timeout < visibility timeout), bounded-concurrency `TelemetryWorkerPool`, and graceful shutdown draining |
| `src/fhir_telemetry/mapper.py` | `FhirMapperService` and `DefaultFhirMapperService` mapping vitals to HL7 FHIR R4 `Observation` records (LOINC `8867-4` Heart Rate `/min`, `59408-5` SpO2 `%`, etc.) |
| `src/fhir_telemetry/processor.py` | `ClaimCheckProcessor` orchestrating atomic claim acquisition, SHA-256 verification, FHIR mapping, single-transaction completion, and error classification |
| `src/fhir_telemetry/resilience.py` | `RetryPolicy` (exponential backoff + full jitter + clamped `Retry-After`), `ReplayResult`, and rate-limited, tenant-isolated `DlqReplayService` |
| `src/fhir_telemetry/adapters.py` | Concrete `RedisQueueBroker` (`redis.asyncio`) and `Boto3AsyncS3Backend` (AWS S3 / MinIO) runtime adapters |
| `alembic/` | Async SQLAlchemy 2.0 Alembic environment and versioned migration (`0001_initial_schema`) for the 3 fixed tables |
| `scripts/demo_ingest.py` | Interactive CLI demo submitting synthetic vitals, verifying idempotency & tenant isolation, and polling job completion |

## Local Stack (`docker-compose`)

Spin up PostgreSQL 16, Redis 7, MinIO (with automatic bucket initialization), Alembic migrations (`alembic upgrade head`), FastAPI (`api`), and the async background worker (`worker`) locally:

```bash
# 1. Copy local-only placeholder environment variables (never commit real secrets)
cp .env.example .env

# 2. Build and start the full stack (runs Alembic migrations automatically)
docker compose up --build -d

# 3. Verify API health probes
curl -fsS http://localhost:8000/health/live
curl -fsS http://localhost:8000/health/ready

# 4. Run the interactive end-to-end demo (ingest -> MinIO -> Redis -> worker -> PostgreSQL)
.venv/bin/python scripts/demo_ingest.py --base-url http://localhost:8000

# 5. Tear down containers (add -v to remove named volumes)
docker compose down
```

- FastAPI OpenAPI docs: `http://localhost:8000/docs`
- MinIO Console: `http://localhost:9001`

### Database Migrations (Alembic)

```bash
# Apply migrations to target DATABASE_URL
DATABASE_URL=postgresql+asyncpg://... .venv/bin/alembic upgrade head

# Preview generated PostgreSQL DDL offline without connecting to a DB
.venv/bin/alembic upgrade head --sql
```

## Running Tests

```bash
# Create virtual environment and install package with dev dependencies
uv venv
uv pip install -e ".[dev]"

# Run the full test suite
.venv/bin/pytest -v
```
