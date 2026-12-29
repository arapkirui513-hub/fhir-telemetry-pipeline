"""Interactive Claim-Check telemetry ingestion demo script for local stack showcases.

Demonstrates:
1. Liveness & readiness probes (/health/live, /health/ready)
2. Synthetic clinical vitals ingest (Heart Rate + SpO2) -> HTTP 202 Accepted
3. Deterministic idempotency on duplicate submission (identical claim_id)
4. Multi-tenant isolation (HTTP 404 on /jobs and /observations for another tenant)
5. Async job polling (/v1/telemetry/jobs/{claim_id}) until worker completion
6. Normalized HL7 FHIR R4 Observation retrieval (/v1/telemetry/jobs/{claim_id}/observations)
7. Zero-PHI HTTP 422 validation redaction check (no raw input or canary echoed)

Usage:
    python scripts/demo_ingest.py --base-url http://localhost:8000 --tenant hosp-demo
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

import httpx

TERMINAL_STATUSES = frozenset({"COMPLETED", "DLQ_FAILED"})


@dataclass(frozen=True)
class DemoSummary:
    """PHI-free summary of one interactive demo run."""

    claim_id: str
    idempotency_key: str
    duplicate_matched: bool
    cross_tenant_blocked: bool
    final_status: str
    attempt_count: int
    observation_count: int = 0
    phi_redaction_verified: bool = False


def build_sample_telemetry(
    *,
    tenant_id: str = "hosp-demo",
    resource_id: str | None = None,
) -> dict[str, Any]:
    """Create a synthetic biomedical vitals payload (zero real PHI)."""
    now_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    rid = resource_id or f"demo-reading-{uuid4().hex[:8]}"
    return {
        "tenant_id": tenant_id,
        "device_id": "demo-bedside-monitor-01",
        "patient_id": "synthetic-patient-demo-001",
        "resource_type": "Observation",
        "resource_id": rid,
        "version_id": "1",
        "schema_version": "1.0.0",
        "recorded_at": now_iso,
        "correlation_id": f"demo-corr-{uuid4().hex[:8]}",
        "measurements": [
            {
                "code": "HR",
                "code_system": "http://loinc.org",
                "display": "Heart rate",
                "value": 74.0,
                "unit": "bpm",
                "effective_at": now_iso,
                "status": "final",
            },
            {
                "code": "SPO2",
                "code_system": "http://loinc.org",
                "display": "Oxygen saturation",
                "value": 98.0,
                "unit": "%",
                "effective_at": now_iso,
                "status": "final",
            },
        ],
    }


async def run_demo(
    *,
    base_url: str = "http://localhost:8000",
    tenant_id: str = "hosp-demo",
    poll_timeout_seconds: float = 10.0,
    poll_interval_seconds: float = 0.25,
    client: httpx.AsyncClient | None = None,
    resource_id: str | None = None,
    quiet: bool = False,
) -> DemoSummary:
    """Execute the end-to-end ingestion, idempotency, tenant-isolation, FHIR, and zero-PHI demo."""

    def log(msg: str) -> None:
        if not quiet:
            print(msg)

    owns_client = client is None
    http_client = client or httpx.AsyncClient(base_url=base_url, timeout=10.0)

    try:
        log(f"[1/7] Checking health probes at {base_url} ...")
        live = await http_client.get("/health/live")
        live.raise_for_status()
        ready = await http_client.get("/health/ready")
        ready.raise_for_status()
        log(f"      live={live.json()['status']} ready={ready.json()['status']}")

        payload = build_sample_telemetry(tenant_id=tenant_id, resource_id=resource_id)
        log("[2/7] Submitting synthetic Heart Rate (74 bpm) + SpO2 (98%) telemetry ...")
        ingest1 = await http_client.post("/v1/telemetry/ingest", json=payload)
        ingest1.raise_for_status()
        body1 = ingest1.json()
        claim_id: str = body1["claim_id"]
        idempotency_key: str = body1["idempotency_key"]
        status_url: str = body1["status_url"]
        obs_url = f"{status_url}/observations"
        log(f"      HTTP {ingest1.status_code} | claim_id={claim_id} | status={body1['status']}")

        log("[3/7] Verifying idempotency by re-submitting identical reading ...")
        ingest2 = await http_client.post("/v1/telemetry/ingest", json=payload)
        ingest2.raise_for_status()
        body2 = ingest2.json()
        duplicate_matched = body2["claim_id"] == claim_id
        log(
            f"      HTTP {ingest2.status_code} | duplicate_matched={duplicate_matched} "
            f"(claim_id={body2['claim_id']})"
        )

        log("[4/7] Verifying strict tenant isolation with unauthorized tenant header ...")
        other_tenant = f"{tenant_id}-other"
        unauth_job = await http_client.get(status_url, headers={"X-Tenant-ID": other_tenant})
        unauth_obs = await http_client.get(obs_url, headers={"X-Tenant-ID": other_tenant})
        cross_tenant_blocked = unauth_job.status_code == 404 and unauth_obs.status_code == 404
        log(
            f"      jobs={unauth_job.status_code} observations={unauth_obs.status_code} | "
            f"cross_tenant_blocked={cross_tenant_blocked}"
        )

        log(f"[5/7] Polling {status_url} as tenant '{tenant_id}' ...")
        deadline = time.monotonic() + poll_timeout_seconds
        final_status = str(body1["status"])
        attempt_count = 0

        while True:
            job_resp = await http_client.get(status_url, headers={"X-Tenant-ID": tenant_id})
            job_resp.raise_for_status()
            job = job_resp.json()
            final_status = str(job["status"])
            attempt_count = int(job["attempt_count"])
            log(f"      status={final_status} | attempt_count={attempt_count}")
            if final_status in TERMINAL_STATUSES or time.monotonic() >= deadline:
                break
            await asyncio.sleep(poll_interval_seconds)

        log(f"[6/7] Fetching normalized HL7 FHIR R4 Observations from {obs_url} ...")
        obs_resp = await http_client.get(obs_url, headers={"X-Tenant-ID": tenant_id})
        obs_resp.raise_for_status()
        obs_body = obs_resp.json()
        observation_count = int(obs_body["observation_count"])
        codes = [
            o["code"]["coding"][0]["code"]
            for o in obs_body["observations"]
            if o.get("code", {}).get("coding")
        ]
        log(f"      observation_count={observation_count} | loinc_codes={codes}")

        log("[7/7] Verifying zero-PHI HTTP 422 validation redaction ...")
        canary_patient = "SYNTHETIC-PHI-CANARY-999"
        bad_payload = build_sample_telemetry(tenant_id=tenant_id)
        bad_payload["device_id"] = ""
        bad_payload["patient_id"] = canary_patient
        bad_payload["untrusted_phi"] = "Jane Synthetic Canary"
        bad_resp = await http_client.post("/v1/telemetry/ingest", json=bad_payload)
        phi_redaction_verified = (
            bad_resp.status_code == 422
            and bad_resp.json().get("error_code") == "VALIDATION_ERROR"
            and canary_patient not in bad_resp.text
            and "Jane Synthetic Canary" not in bad_resp.text
            and '"input"' not in bad_resp.text
        )
        log(f"      HTTP {bad_resp.status_code} | phi_redaction_verified={phi_redaction_verified}")

        return DemoSummary(
            claim_id=claim_id,
            idempotency_key=idempotency_key,
            duplicate_matched=duplicate_matched,
            cross_tenant_blocked=cross_tenant_blocked,
            final_status=final_status,
            attempt_count=attempt_count,
            observation_count=observation_count,
            phi_redaction_verified=phi_redaction_verified,
        )
    finally:
        if owns_client:
            await http_client.aclose()


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run an interactive Claim-Check FHIR telemetry ingestion demo."
    )
    parser.add_argument(
        "--base-url",
        default="http://localhost:8000",
        help="Base URL of the running FastAPI ingest service (default: http://localhost:8000).",
    )
    parser.add_argument(
        "--tenant",
        default="hosp-demo",
        help="Tenant identifier to use for the synthetic telemetry reading (default: hosp-demo).",
    )
    parser.add_argument(
        "--poll-timeout",
        type=float,
        default=10.0,
        help="Seconds to wait for async worker completion before exiting (default: 10.0).",
    )
    parser.add_argument(
        "--assert-success",
        action="store_true",
        help="Exit non-zero if any demo verification invariant fails (useful for CI smoke tests).",
    )
    return parser.parse_args()


def main() -> None:
    args = _parse_args()
    summary = asyncio.run(
        run_demo(
            base_url=args.base_url,
            tenant_id=args.tenant,
            poll_timeout_seconds=args.poll_timeout,
        )
    )
    print(
        f"\nDemo complete: claim_id={summary.claim_id} status={summary.final_status} "
        f"attempts={summary.attempt_count} observations={summary.observation_count} "
        f"idempotent={summary.duplicate_matched} tenant_isolated={summary.cross_tenant_blocked} "
        f"phi_422_redacted={summary.phi_redaction_verified}"
    )
    if args.assert_success:
        ok = (
            summary.final_status == "COMPLETED"
            and summary.duplicate_matched
            and summary.cross_tenant_blocked
            and summary.observation_count == 2
            and summary.phi_redaction_verified
        )
        if not ok:
            sys.exit(1)


if __name__ == "__main__":
    main()
