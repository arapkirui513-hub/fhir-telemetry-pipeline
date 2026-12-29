"""Self-contained interactive synthetic Claim-Check sandbox UI served at GET /demo.

Zero external CDN dependencies so the demo works offline, in Docker Compose, and in
single-process DEMO_MODE without any frontend build step.
"""

from __future__ import annotations

_DEMO_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>FHIR Telemetry Pipeline — Synthetic Claim-Check Demo</title>
  <link rel="icon" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'%3E%3Crect width='32' height='32' rx='6' fill='%230f766e'/%3E%3Cpath d='M5 17h5l3-7 5 14 3-7h6' fill='none' stroke='%23ffffff' stroke-width='2.6' stroke-linecap='round' stroke-linejoin='round'/%3E%3C/svg%3E" />
  <style>
    :root {
      --bg: #f8fafc;
      --surface: #ffffff;
      --surface-muted: #f1f5f9;
      --border: #cbd5e1;
      --text: #0f172a;
      --text-muted: #475569;
      --accent: #0f766e;
      --accent-hover: #115e59;
      --accent-soft: #ccfbf1;
      --ok-bg: #dcfce7;
      --ok-text: #166534;
      --warn-bg: #fef3c7;
      --warn-text: #92400e;
      --err-bg: #fee2e2;
      --err-text: #991b1b;
      --code-bg: #0f172a;
      --code-text: #e2e8f0;
      --radius: 10px;
      --font-sans: ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      --font-mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: var(--font-sans);
      background: var(--bg);
      color: var(--text);
      line-height: 1.5;
      overflow-x: clip;
    }
    a { color: var(--accent); text-decoration: none; font-weight: 600; }
    a:hover { text-decoration: underline; }
    .container { max-width: 1120px; margin: 0 auto; padding: 1.25rem 1rem 3rem; }
    .notice-bar {
      background: var(--warn-bg);
      color: var(--warn-text);
      border-bottom: 1px solid #fcd34d;
      padding: 0.6rem 1rem;
      font-size: 0.875rem;
      font-weight: 600;
      text-align: center;
    }
    header {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: flex-start;
      gap: 1rem;
      margin-bottom: 1.25rem;
      padding-bottom: 1rem;
      border-bottom: 1px solid var(--border);
    }
    header h1 {
      margin: 0 0 0.25rem;
      font-size: 1.55rem;
      letter-spacing: -0.02em;
    }
    header p {
      margin: 0;
      color: var(--text-muted);
      max-width: 68ch;
      font-size: 0.95rem;
    }
    .status-row {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 0.5rem;
    }
    .pill {
      display: inline-flex;
      align-items: center;
      gap: 0.4rem;
      padding: 0.3rem 0.65rem;
      border-radius: 999px;
      font-size: 0.8rem;
      font-weight: 600;
      border: 1px solid var(--border);
      background: var(--surface);
      color: var(--text-muted);
    }
    .pill.ok { background: var(--ok-bg); color: var(--ok-text); border-color: #86efac; }
    .pill.err { background: var(--err-bg); color: var(--err-text); border-color: #fca5a5; }
    .pill.accent { background: var(--accent-soft); color: var(--accent-hover); border-color: #99f6e4; }
    .pipeline {
      display: grid;
      grid-template-columns: repeat(5, minmax(0, 1fr));
      gap: 0.65rem;
      margin-bottom: 1.25rem;
    }
    @media (max-width: 860px) {
      .pipeline { grid-template-columns: 1fr; }
    }
    .step-card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 0.75rem;
      transition: border-color 0.2s, background-color 0.2s;
    }
    .step-card[data-state="active"] { border-color: var(--accent); background: #f0fdfa; }
    .step-card[data-state="done"] { border-color: #22c55e; background: #f0fdf4; }
    .step-card[data-state="error"] { border-color: #ef4444; background: #fef2f2; }
    .step-num {
      font-size: 0.72rem;
      font-weight: 700;
      text-transform: uppercase;
      letter-spacing: 0.04em;
      color: var(--text-muted);
    }
    .step-title { font-size: 0.9rem; font-weight: 700; margin: 0.15rem 0; }
    .step-note { font-size: 0.78rem; color: var(--text-muted); margin: 0; }
    .grid {
      display: grid;
      grid-template-columns: minmax(0, 1.05fr) minmax(0, 1fr);
      gap: 1.25rem;
      align-items: start;
    }
    .grid > div { min-width: 0; }
    @media (max-width: 900px) {
      .grid { grid-template-columns: minmax(0, 1fr); }
    }
    .card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 1.1rem 1.2rem;
      margin-bottom: 1rem;
      min-width: 0;
      max-width: 100%;
    }
    .card h2 {
      margin: 0 0 0.75rem;
      font-size: 1.05rem;
      letter-spacing: -0.01em;
    }
    .card h3 {
      margin: 1rem 0 0.5rem;
      font-size: 0.9rem;
      color: var(--text-muted);
      text-transform: uppercase;
      letter-spacing: 0.04em;
    }
    .preset-row {
      display: flex;
      flex-wrap: wrap;
      gap: 0.5rem;
      margin-bottom: 0.9rem;
    }
    button {
      font-family: inherit;
      font-size: 0.86rem;
      font-weight: 600;
      border-radius: 8px;
      padding: 0.5rem 0.85rem;
      cursor: pointer;
      border: 1px solid var(--border);
      background: var(--surface);
      color: var(--text);
      transition: background-color 0.15s, border-color 0.15s;
    }
    button:hover:not(:disabled) { background: var(--surface-muted); border-color: #94a3b8; }
    button:focus-visible, input:focus-visible {
      outline: 2px solid var(--accent);
      outline-offset: 2px;
    }
    button:disabled { opacity: 0.55; cursor: not-allowed; }
    .btn-primary {
      background: var(--accent);
      color: #ffffff;
      border-color: var(--accent);
    }
    .btn-primary:hover:not(:disabled) { background: var(--accent-hover); border-color: var(--accent-hover); }
    .btn-secondary {
      background: var(--surface-muted);
      border-color: var(--border);
    }
    .form-grid {
      display: grid;
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: 0.75rem;
    }
    @media (max-width: 540px) {
      .form-grid { grid-template-columns: 1fr; }
    }
    .field { display: flex; flex-direction: column; gap: 0.25rem; }
    .field label { font-size: 0.8rem; font-weight: 600; color: var(--text-muted); }
    .field input {
      width: 100%;
      padding: 0.45rem 0.6rem;
      border: 1px solid var(--border);
      border-radius: 7px;
      font-size: 0.9rem;
      font-family: var(--font-mono);
      color: var(--text);
      background: var(--surface);
    }
    .inline-input { display: flex; gap: 0.4rem; }
    .inline-input input { flex: 1; min-width: 0; }
    .actions {
      display: flex;
      flex-wrap: wrap;
      gap: 0.55rem;
      margin-top: 1rem;
    }
    .proof-grid {
      display: grid;
      grid-template-columns: repeat(3, minmax(0, 1fr));
      gap: 0.55rem;
      margin-top: 0.65rem;
    }
    @media (max-width: 600px) {
      .proof-grid { grid-template-columns: 1fr; }
    }
    .proof-box {
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 0.65rem 0.75rem;
      background: var(--surface-muted);
      font-size: 0.82rem;
    }
    .proof-box[data-pass="true"] { background: var(--ok-bg); border-color: #86efac; color: var(--ok-text); }
    .proof-box[data-pass="false"] { background: var(--err-bg); border-color: #fca5a5; color: var(--err-text); }
    .proof-box strong { display: block; font-size: 0.8rem; margin-bottom: 0.2rem; }
    .kv-list {
      display: grid;
      grid-template-columns: auto 1fr;
      gap: 0.35rem 0.8rem;
      font-size: 0.84rem;
      margin: 0;
    }
    .kv-list dt { font-weight: 600; color: var(--text-muted); }
    .kv-list dd { margin: 0; font-family: var(--font-mono); word-break: break-all; }
    .obs-cards {
      display: grid;
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: 0.6rem;
      margin-bottom: 0.85rem;
    }
    @media (max-width: 540px) {
      .obs-cards { grid-template-columns: 1fr; }
    }
    .obs-card {
      border: 1px solid var(--border);
      border-left: 4px solid var(--accent);
      border-radius: 8px;
      padding: 0.65rem 0.75rem;
      background: #ffffff;
    }
    .obs-label { font-size: 0.78rem; color: var(--text-muted); font-weight: 600; }
    .obs-val { font-size: 1.25rem; font-weight: 700; margin: 0.1rem 0; font-family: var(--font-mono); }
    .obs-meta { font-size: 0.74rem; color: var(--text-muted); font-family: var(--font-mono); }
    pre {
      margin: 0;
      padding: 0.85rem;
      border-radius: 8px;
      background: var(--code-bg);
      color: var(--code-text);
      font-family: var(--font-mono);
      font-size: 0.77rem;
      max-width: 100%;
      overflow-x: auto;
      max-height: 360px;
      line-height: 1.45;
    }
    .banner {
      padding: 0.65rem 0.85rem;
      border-radius: 8px;
      font-size: 0.86rem;
      font-weight: 600;
      margin-bottom: 0.85rem;
      border: 1px solid var(--border);
      background: var(--surface-muted);
    }
    .banner.ok { background: var(--ok-bg); color: var(--ok-text); border-color: #86efac; }
    .banner.err { background: var(--err-bg); color: var(--err-text); border-color: #fca5a5; }
    .small-muted { font-size: 0.8rem; color: var(--text-muted); }
  </style>
</head>
<body>
  <div class="notice-bar">
    Synthetic Data Only &middot; Interactive Claim-Check Sandbox &middot; Never submit real patient data (PHI)
  </div>
  <div class="container">
    <header>
      <div>
        <h1>FHIR Clinical Telemetry Pipeline</h1>
        <p>
          Live interactive sandbox backed by the real FastAPI ingestion API, WORM SHA-256 Claim-Check storage,
          asynchronous worker pool, and HL7 FHIR R4 LOINC/UCUM mapper.
        </p>
      </div>
      <div class="status-row">
        <span id="live-pill" class="pill">Live: checking...</span>
        <span id="ready-pill" class="pill">Ready: checking...</span>
        <a class="pill accent" href="/docs" target="_blank" rel="noopener">OpenAPI /docs &rarr;</a>
      </div>
    </header>

    <section aria-label="Claim-Check pipeline stages" class="pipeline">
      <div class="step-card" id="stage-1" data-state="idle">
        <div class="step-num">Step 1</div>
        <div class="step-title">Validate &amp; WORM Lock</div>
        <p class="step-note">64 KiB cap, Pydantic v2, streaming SHA-256 upload</p>
      </div>
      <div class="step-card" id="stage-2" data-state="idle">
        <div class="step-num">Step 2</div>
        <div class="step-title">Record Claim</div>
        <p class="step-note">ON CONFLICT DO NOTHING in telemetry_claims</p>
      </div>
      <div class="step-card" id="stage-3" data-state="idle">
        <div class="step-num">Step 3</div>
        <div class="step-title">PHI-Free Ticket</div>
        <p class="step-note">ClaimCheckEnvelope only &rarr; HTTP 202</p>
      </div>
      <div class="step-card" id="stage-4" data-state="idle">
        <div class="step-num">Step 4</div>
        <div class="step-title">Verify &amp; Map FHIR</div>
        <p class="step-note">Re-verify SHA-256 before parse, LOINC/UCUM</p>
      </div>
      <div class="step-card" id="stage-5" data-state="idle">
        <div class="step-num">Step 5</div>
        <div class="step-title">Atomic Commit</div>
        <p class="step-note">fhir_observations + COMPLETED in 1 tx</p>
      </div>
    </section>

    <main class="grid">
      <div>
        <section class="card" aria-labelledby="composer-heading">
          <h2 id="composer-heading">1. Synthetic Bedside Monitor Reading</h2>
          <div class="preset-row" role="group" aria-label="Clinical presets">
            <button type="button" class="btn-secondary" data-preset="normal">Normal Adult Vitals</button>
            <button type="button" class="btn-secondary" data-preset="icu">ICU Tachycardia + Hypoxemia</button>
            <button type="button" class="btn-secondary" data-preset="febrile">Febrile Ward Monitor</button>
          </div>

          <div class="form-grid">
            <div class="field">
              <label for="tenant-id">Tenant ID (X-Tenant-ID)</label>
              <input id="tenant-id" type="text" value="hosp-demo" />
            </div>
            <div class="field">
              <label for="device-id">Device ID</label>
              <input id="device-id" type="text" value="demo-bedside-monitor-01" />
            </div>
            <div class="field">
              <label for="patient-id">Synthetic Patient ID</label>
              <input id="patient-id" type="text" value="synthetic-patient-001" />
            </div>
            <div class="field">
              <label for="resource-id">Resource ID (idempotency key)</label>
              <div class="inline-input">
                <input id="resource-id" type="text" value="" />
                <button type="button" id="new-id-btn" title="Generate a fresh synthetic reading ID">New ID</button>
              </div>
            </div>
          </div>

          <h3>Vital Measurements (Raw Device Aliases &rarr; LOINC / UCUM)</h3>
          <div class="form-grid">
            <div class="field">
              <label for="val-hr">Heart Rate (code: HR, unit: bpm &rarr; /min)</label>
              <input id="val-hr" type="number" step="0.1" value="74" />
            </div>
            <div class="field">
              <label for="val-spo2">SpO2 (code: SPO2, unit: %)</label>
              <input id="val-spo2" type="number" step="0.1" value="98" />
            </div>
            <div class="field">
              <label for="val-rr">Respiratory Rate (code: resp_rate, breaths/min &rarr; /min)</label>
              <input id="val-rr" type="number" step="0.1" value="16" />
            </div>
            <div class="field">
              <label for="val-temp">Body Temp (code: body_temp, unit: Cel)</label>
              <input id="val-temp" type="number" step="0.1" value="36.8" />
            </div>
          </div>

          <div class="actions">
            <button type="button" id="ingest-btn" class="btn-primary">Ingest Synthetic Telemetry</button>
            <button type="button" id="idempotency-btn" disabled>Test Idempotency</button>
            <button type="button" id="tenant-btn" disabled>Test Tenant Isolation (404)</button>
            <button type="button" id="phi-btn">Test Zero-PHI 422 Redaction</button>
          </div>
        </section>

        <section class="card" aria-labelledby="proofs-heading">
          <h2 id="proofs-heading">2. Live Security &amp; Reliability Proofs</h2>
          <p class="small-muted" style="margin-top:0;">
            Each button sends a real HTTP request to this server and verifies the response contract.
          </p>
          <div class="proof-grid">
            <div class="proof-box" id="proof-idempotency">
              <strong>Idempotent Retry</strong>
              <span id="proof-idempotency-text">Ingest a reading first, then click Test Idempotency.</span>
            </div>
            <div class="proof-box" id="proof-tenant">
              <strong>Tenant Isolation</strong>
              <span id="proof-tenant-text">Ingest a reading first, then query as hosp-unauthorized.</span>
            </div>
            <div class="proof-box" id="proof-phi">
              <strong>Zero-PHI 422 Redaction</strong>
              <span id="proof-phi-text">Click Test Zero-PHI 422 to send a synthetic canary payload.</span>
            </div>
          </div>
        </section>
      </div>

      <div>
        <section class="card" aria-labelledby="result-heading">
          <h2 id="result-heading">3. Claim Receipt &amp; Normalized HL7 FHIR R4</h2>
          <div id="status-banner" class="banner" role="status" aria-live="polite">
            Ready. Click "Ingest Synthetic Telemetry" to run the full Claim-Check pipeline.
          </div>

          <dl class="kv-list" id="receipt-kv">
            <dt>Claim ID</dt><dd id="out-claim-id">—</dd>
            <dt>Lifecycle Status</dt><dd id="out-status">—</dd>
            <dt>Idempotency Key</dt><dd id="out-idem">—</dd>
            <dt>Worker Attempts</dt><dd id="out-attempts">—</dd>
            <dt>Mapped FHIR Obs.</dt><dd id="out-obs-count">—</dd>
          </dl>

          <h3>Normalized FHIR R4 Observations</h3>
          <div id="obs-cards" class="obs-cards">
            <div class="small-muted">No completed observations yet.</div>
          </div>

          <h3>Raw API / HL7 FHIR R4 JSON Output</h3>
          <pre id="json-output">{
  "hint": "Run any action on the left to inspect live HTTP responses and normalized HL7 FHIR R4 Observation resources."
}</pre>
        </section>
      </div>
    </main>
  </div>

  <script>
    (function () {
      const PRESETS = {
        normal:  { device: "demo-bedside-monitor-01", patient: "synthetic-patient-001", hr: 74,  spo2: 98, rr: 16, temp: 36.8 },
        icu:     { device: "demo-icu-monitor-04",     patient: "synthetic-patient-icu", hr: 128, spo2: 88, rr: 26, temp: 37.4 },
        febrile: { device: "demo-ward-monitor-07",    patient: "synthetic-patient-w07", hr: 106, spo2: 95, rr: 22, temp: 39.1 }
      };

      let lastPayload = null;
      let lastClaimId = null;
      let lastTenantId = null;
      let lastObsCount = 0;

      const $ = (id) => document.getElementById(id);

      function randomId(prefix) {
        const rand = Math.random().toString(16).slice(2, 10);
        return `${prefix}-${rand}`;
      }

      function setStages(states) {
        for (let i = 1; i <= 5; i++) {
          const el = $(`stage-${i}`);
          el.dataset.state = states[i - 1] || "idle";
        }
      }

      function setBanner(text, kind) {
        const el = $("status-banner");
        el.textContent = text;
        el.className = "banner" + (kind ? ` ${kind}` : "");
      }

      function renderJson(obj) {
        $("json-output").textContent = JSON.stringify(obj, null, 2);
      }

      function setProof(boxId, textId, passed, text) {
        $(boxId).dataset.pass = passed ? "true" : "false";
        $(textId).textContent = text;
      }

      function renderObservations(observations) {
        const container = $("obs-cards");
        container.innerHTML = "";
        if (!observations || observations.length === 0) {
          const empty = document.createElement("div");
          empty.className = "small-muted";
          empty.textContent = "No normalized observations returned yet.";
          container.appendChild(empty);
          return;
        }
        for (const obs of observations) {
          const coding = (obs.code && obs.code.coding && obs.code.coding[0]) || {};
          const qty = obs.valueQuantity || {};
          const card = document.createElement("div");
          card.className = "obs-card";

          const lbl = document.createElement("div");
          lbl.className = "obs-label";
          lbl.textContent = coding.display || obs.code?.text || "Observation";

          const val = document.createElement("div");
          val.className = "obs-val";
          val.textContent = `${qty.value} ${qty.unit || ""}`;

          const meta = document.createElement("div");
          meta.className = "obs-meta";
          meta.textContent = `LOINC ${coding.code || "?"} · UCUM ${qty.code || "?"} · ${obs.status || "final"}`;

          card.append(lbl, val, meta);
          container.appendChild(card);
        }
      }

      function buildPayload() {
        const nowIso = new Date().toISOString();
        const tenantId = $("tenant-id").value.trim() || "hosp-demo";
        const deviceId = $("device-id").value.trim() || "demo-bedside-monitor-01";
        const patientId = $("patient-id").value.trim() || "synthetic-patient-001";
        const resourceId = $("resource-id").value.trim() || randomId("demo-reading");
        $("resource-id").value = resourceId;

        return {
          tenant_id: tenantId,
          device_id: deviceId,
          patient_id: patientId,
          resource_type: "Observation",
          resource_id: resourceId,
          version_id: "1",
          schema_version: "1.0.0",
          recorded_at: nowIso,
          correlation_id: randomId("demo-corr"),
          measurements: [
            { code: "HR",        code_system: "http://loinc.org", display: "Heart rate",        value: Number($("val-hr").value),   unit: "bpm",         effective_at: nowIso, status: "final" },
            { code: "SPO2",      code_system: "http://loinc.org", display: "Oxygen saturation", value: Number($("val-spo2").value), unit: "%",           effective_at: nowIso, status: "final" },
            { code: "resp_rate", code_system: "http://loinc.org", display: "Respiratory rate",  value: Number($("val-rr").value),   unit: "breaths/min", effective_at: nowIso, status: "final" },
            { code: "body_temp", code_system: "http://loinc.org", display: "Body temperature",  value: Number($("val-temp").value), unit: "Cel",         effective_at: nowIso, status: "final" }
          ]
        };
      }

      async function checkHealth() {
        try {
          const [liveRes, readyRes] = await Promise.all([
            fetch("/health/live"),
            fetch("/health/ready")
          ]);
          const live = await liveRes.json();
          const ready = await readyRes.json();
          const lp = $("live-pill");
          const rp = $("ready-pill");
          lp.textContent = `Live: ${live.status}`;
          lp.className = "pill " + (liveRes.ok ? "ok" : "err");
          rp.textContent = `Ready: ${ready.status} (queue: ${ready.queue})`;
          rp.className = "pill " + (readyRes.ok ? "ok" : "err");
        } catch (_err) {
          $("live-pill").textContent = "Live: unreachable";
          $("live-pill").className = "pill err";
          $("ready-pill").textContent = "Ready: unreachable";
          $("ready-pill").className = "pill err";
        }
      }

      async function pollUntilTerminal(claimId, tenantId) {
        const deadline = Date.now() + 10000;
        let lastJob = null;
        while (Date.now() < deadline) {
          const resp = await fetch(`/v1/telemetry/jobs/${claimId}`, {
            headers: { "X-Tenant-ID": tenantId }
          });
          lastJob = await resp.json();
          $("out-status").textContent = lastJob.status || "UNKNOWN";
          $("out-attempts").textContent = String(lastJob.attempt_count ?? 0);
          if (lastJob.status === "COMPLETED" || lastJob.status === "DLQ_FAILED") {
            return lastJob;
          }
          await new Promise((r) => setTimeout(r, 150));
        }
        return lastJob;
      }

      async function handleIngest() {
        $("ingest-btn").disabled = true;
        setStages(["active", "idle", "idle", "idle", "idle"]);
        setBanner("Uploading synthetic payload to WORM storage and creating claim...", "");

        const payload = buildPayload();
        try {
          const ingestResp = await fetch("/v1/telemetry/ingest", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(payload)
          });
          const ingestBody = await ingestResp.json();
          if (!ingestResp.ok) {
            setStages(["error", "idle", "idle", "idle", "idle"]);
            setBanner(`Ingest rejected (HTTP ${ingestResp.status}: ${ingestBody.error_code || "ERROR"})`, "err");
            renderJson(ingestBody);
            return;
          }

          lastPayload = payload;
          lastClaimId = ingestBody.claim_id;
          lastTenantId = payload.tenant_id;

          $("out-claim-id").textContent = ingestBody.claim_id;
          $("out-idem").textContent = ingestBody.idempotency_key;
          $("out-status").textContent = ingestBody.status;
          $("out-attempts").textContent = "0";
          setStages(["done", "done", "done", "active", "idle"]);
          setBanner("HTTP 202 Accepted. Waiting for async worker to verify SHA-256 and map HL7 FHIR R4...", "");

          const job = await pollUntilTerminal(lastClaimId, lastTenantId);
          if (job && job.status === "COMPLETED") {
            const obsResp = await fetch(`/v1/telemetry/jobs/${lastClaimId}/observations`, {
              headers: { "X-Tenant-ID": lastTenantId }
            });
            const obsBody = await obsResp.json();
            lastObsCount = obsBody.observation_count || 0;
            $("out-obs-count").textContent = String(lastObsCount);
            renderObservations(obsBody.observations || []);
            renderJson({ ingest_response: ingestBody, job_status: job, fhir_observations: obsBody });
            setStages(["done", "done", "done", "done", "done"]);
            setBanner(
              `COMPLETED in ${job.attempt_count} attempt(s): ${lastObsCount} HL7 FHIR R4 Observation resources persisted.`,
              "ok"
            );
            $("idempotency-btn").disabled = false;
            $("tenant-btn").disabled = false;
          } else {
            setStages(["done", "done", "done", "error", "error"]);
            setBanner(`Job ended in status ${job ? job.status : "TIMEOUT"} (${job?.error_code || "check worker"}).`, "err");
            renderJson({ ingest_response: ingestBody, job_status: job });
          }
        } catch (err) {
          setStages(["error", "idle", "idle", "idle", "idle"]);
          setBanner(`Request failed: ${err.message}`, "err");
        } finally {
          $("ingest-btn").disabled = false;
        }
      }

      async function handleIdempotency() {
        if (!lastPayload || !lastClaimId) return;
        $("idempotency-btn").disabled = true;
        try {
          const retryResp = await fetch("/v1/telemetry/ingest", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(lastPayload)
          });
          const retryBody = await retryResp.json();
          const obsResp = await fetch(`/v1/telemetry/jobs/${lastClaimId}/observations`, {
            headers: { "X-Tenant-ID": lastTenantId }
          });
          const obsBody = await obsResp.json();
          const matched = retryResp.status === 202 && retryBody.claim_id === lastClaimId && obsBody.observation_count === lastObsCount;
          setProof(
            "proof-idempotency",
            "proof-idempotency-text",
            matched,
            matched
              ? `PASS: Duplicate returned HTTP 202 with identical claim_id and ${obsBody.observation_count} observations (0 duplicates).`
              : `FAIL: Unexpected response (HTTP ${retryResp.status}).`
          );
          setBanner(matched ? "Idempotency verified: duplicate submission returned existing claim without duplicating observations." : "Idempotency check failed.", matched ? "ok" : "err");
          renderJson({ duplicate_ingest_response: retryBody, verified_observation_count: obsBody.observation_count });
        } finally {
          $("idempotency-btn").disabled = false;
        }
      }

      async function handleTenantIsolation() {
        if (!lastClaimId) return;
        $("tenant-btn").disabled = true;
        const unauthorizedTenant = `${lastTenantId}-unauthorized`;
        try {
          const [statusResp, obsResp] = await Promise.all([
            fetch(`/v1/telemetry/jobs/${lastClaimId}`, { headers: { "X-Tenant-ID": unauthorizedTenant } }),
            fetch(`/v1/telemetry/jobs/${lastClaimId}/observations`, { headers: { "X-Tenant-ID": unauthorizedTenant } })
          ]);
          const statusBody = await statusResp.json();
          const obsBody = await obsResp.json();
          const blocked = statusResp.status === 404 && obsResp.status === 404;
          setProof(
            "proof-tenant",
            "proof-tenant-text",
            blocked,
            blocked
              ? `PASS: '${unauthorizedTenant}' received HTTP 404 on both /jobs and /observations.`
              : `FAIL: Expected 404, got ${statusResp.status} / ${obsResp.status}.`
          );
          setBanner(blocked ? "Tenant isolation verified: unauthorized tenant blocked with HTTP 404." : "Tenant isolation check failed.", blocked ? "ok" : "err");
          renderJson({
            tested_header: { "X-Tenant-ID": unauthorizedTenant },
            job_status_probe: { http_status: statusResp.status, body: statusBody },
            observations_probe: { http_status: obsResp.status, body: obsBody }
          });
        } finally {
          $("tenant-btn").disabled = false;
        }
      }

      async function handleZeroPhi422() {
        $("phi-btn").disabled = true;
        const canaryPatient = "SYNTHETIC-PHI-CANARY-999";
        const canaryName = "Jane Synthetic Canary";
        const badPayload = {
          tenant_id: $("tenant-id").value.trim() || "hosp-demo",
          device_id: "",
          patient_id: canaryPatient,
          resource_type: "Observation",
          resource_id: randomId("bad-req"),
          version_id: "1",
          schema_version: "1.0.0",
          recorded_at: new Date().toISOString(),
          untrusted_phi: canaryName,
          measurements: []
        };
        try {
          const resp = await fetch("/v1/telemetry/ingest", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(badPayload)
          });
          const rawText = await resp.text();
          const body = JSON.parse(rawText);
          const leakedCanary = rawText.includes(canaryPatient) || rawText.includes(canaryName);
          const leakedInput = rawText.includes('"input"');
          const passed = resp.status === 422 && body.error_code === "VALIDATION_ERROR" && !leakedCanary && !leakedInput;
          setProof(
            "proof-phi",
            "proof-phi-text",
            passed,
            passed
              ? "PASS: HTTP 422 stripped 'input'/'ctx'; 0 bytes of synthetic PHI canary echoed."
              : "FAIL: Validation response did not meet zero-PHI redaction contract."
          );
          setBanner(passed ? "Zero-PHI 422 verified: synthetic canary strings stripped from error response." : "Zero-PHI 422 check failed.", passed ? "ok" : "err");
          renderJson({
            http_status: resp.status,
            canary_leaked: leakedCanary,
            input_field_present: leakedInput,
            sanitized_422_response: body
          });
        } finally {
          $("phi-btn").disabled = false;
        }
      }

      document.querySelectorAll("[data-preset]").forEach((btn) => {
        btn.addEventListener("click", () => {
          const p = PRESETS[btn.dataset.preset];
          if (!p) return;
          $("device-id").value = p.device;
          $("patient-id").value = p.patient;
          $("val-hr").value = String(p.hr);
          $("val-spo2").value = String(p.spo2);
          $("val-rr").value = String(p.rr);
          $("val-temp").value = String(p.temp);
          $("resource-id").value = randomId(`demo-${btn.dataset.preset}`);
        });
      });

      $("new-id-btn").addEventListener("click", () => {
        $("resource-id").value = randomId("demo-reading");
      });
      $("ingest-btn").addEventListener("click", handleIngest);
      $("idempotency-btn").addEventListener("click", handleIdempotency);
      $("tenant-btn").addEventListener("click", handleTenantIsolation);
      $("phi-btn").addEventListener("click", handleZeroPhi422);

      $("resource-id").value = randomId("demo-reading");
      checkHealth();
    })();
  </script>
</body>
</html>
"""


def render_demo_html() -> str:
    """Return the self-contained HTML for the synthetic Claim-Check demo UI."""
    return _DEMO_HTML
