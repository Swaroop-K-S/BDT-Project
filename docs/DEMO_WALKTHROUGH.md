# 3-Minute Live Evaluation Walkthrough — Grid Risk Engine (MongoDB)

Present the **Large-Scale Energy and Power Grid Data Processing and Risk Assessment using MongoDB** ADMS / SCADA Control Room live in **3 minutes**: walking from a quiet ISA-101 baseline grid through real-time fault injection, native mobile push alerting (`ntfy` + optional SMTP Email / Telegram), **failed-fix Tier-2 escalation** (`VERIFYING -> ESCALATED [T2]`), real mitigation with **auto-verified recovery** (`RESOLVED [AUTO]`), and live MongoDB `collStats` + 500k-record `COLLSCAN -> IXSCAN` benchmark proof.

---

## Pre-Flight Setup (2 Minutes Before Evaluation)

### Option A: One-Click Windows Launcher (Recommended)
Run from the repository root in PowerShell:

```powershell
.\scripts\start_demo.ps1
```

This script automatically:
1. Starts Docker MongoDB replica set (`docker compose up -d`) and verifies `python -m src.db.connection --ping`.
2. Seeds 57 Bengaluru grid assets and Tier-1/Tier-2 `oncall_contacts` via `scripts/seed_topology.py` if collections are empty.
3. Opens 4 clearly titled PowerShell windows:
   - **`[1/4] Grid Risk - Action API (:8000)`** — `uvicorn src.alerts.action_api:app --host 0.0.0.0 --port 8000`
   - **`[2/4] Grid Risk - Change Stream Watcher`** — `python -m src.alerts.watcher --collection grid_incidents --poll-fallback`
   - **`[3/4] Grid Risk - Real-Time Streamer & Verifier`** — `python -m scripts.run_realtime --interval-seconds 5 --window-minutes 1`
   - **`[4/4] Grid Risk - SCADA Control Room (:8501)`** — `streamlit run src/ui/dashboard.py --server.port 8501`

*(Pass `-DryRun` for zero-network Console alerting, or `-SkipDocker` when using local standalone MongoDB / Atlas.)*

### Optional: Mobile Push Setup (`ntfy` — 30 Seconds)
1. Install **ntfy** on iOS/Android and subscribe to `NTFY_TIER1_TOPIC` (Field Engineer) and `NTFY_TIER2_TOPIC` (Control Room Manager) from `.env`.
2. Set `NTFY_ENABLED=true` in `.env` (and optionally configure `SMTP_HOST`/`SMTP_USER`/`SMTP_PASSWORD` for Tier-2 email escalations, or `TELEGRAM_BOT_TOKEN` for Telegram inline actions).
3. To allow phone taps (`Acknowledge`, `Mark Fix Applied`) over Wi-Fi/cellular, expose port `8000` via a tunnel (e.g., `cloudflared tunnel --url http://localhost:8000`) and set `ACTION_API_BASE_URL` in `.env`.

### Clean Baseline Reset Before Starting
Open **http://localhost:8501**, expand **Reset Demo Baseline** in the sidebar, check **Confirm baseline reset**, and click **Reset Demo Baseline**. Toggle **Live Auto-Refresh** (`5s`) in the sidebar so telemetry updates flow live during the presentation.

---

## Minute 0:00 - 0:45 | Baseline Bengaluru Grid & Push Verification

**Goal:** Show the ISA-101 quiet-normal control room design, Bengaluru spatial topology, and live MongoDB Time Series ingestion.

1. **Top ADMS Header & `L1 // SYSTEM OVERVIEW`**:
   - Point out the top bar showing `SYSTEM NORMAL`, active Operator ID, and Last MongoDB Sync UTC timestamp.
   - Walk through the 6 bordered KPI cards with explicit operating thresholds (`Monitored Grid Assets`, `Assets in P1/P2 Risk`, `Open Alarm Queue`, `Peak Feeder Util %` vs. `85.0%` warning reference, `Max Oil Temp` vs. `85.0 C` limit, `Fleet Risk Index`).
   - Hover over assets on the **Geospatial Substation & Feeder Risk Map (Bengaluru)** (`carto-darkmatter`) showing quiet slate markers distributed across Peenya Industrial, CBD-Koramangala Commercial, and Jayanagar Residential zones.
2. **`L3 // ALARM LEDGER & VERIFICATION` (Optional 10-Second Push Test)**:
   - Click **Send Test Phone Alert (ntfy)** in the Mobile Push Verification panel to confirm live phone delivery before injecting a fault.

---

## Minute 0:45 - 1:30 | Overload Fault Injection & Multi-Channel Alert

**Goal:** Trigger a cascading feeder overload and inspect explainable root-cause diagnostics + real-time phone push alerting.

1. **`L1 // SYSTEM OVERVIEW` -> Fault & Mitigation Dispatch**:
   - Select a feeder (e.g., `FDR11-IND-01-01-01`) and click **Inject Fault**.
   - Observe immediate ISA-101 visual transition:
     - Top status pill switches to **`CRITICAL ALERT - N ASSETS`** (`#DC2626`).
     - Affected Bengaluru markers turn `[P1] CRITICAL` (`#DC2626`) / `[P2] HIGH` (`#EA580C`) while healthy assets remain visually quiet (`#64748B`).
     - **Watcher Window (`[2/4]`) & Phone**: MongoDB Change Streams capture the `OPEN` alarm on `grid_incidents` and dispatch an urgent Tier-1 `ntfy` push notification with `Acknowledge` and `Mark Fix Applied` HTTP POST action buttons.
2. **`L2 // FEEDER & ASSET DIAGNOSTICS`**:
   - Select the top `[P1] CRITICAL` transformer.
   - Highlight the **Equipment Faceplate**, the **Explainable Risk Sub-Score Breakdown** (`Load Utilization`, `Thermal Stress`, `Power Quality / Faults`), the **Operator Action Directive**, and the 3 gap-free synchronized time-series charts (`Active Load (kW)`, `Oil & Ambient Temperature (C)`, and `Voltage (p.u.) & Power Factor` against dashed limit bands).

---

## Minute 1:30 - 2:15 | Failed-Fix Escalation (`VERIFYING -> ESCALATED [T2]`)

**Goal:** Demonstrate closed-loop telemetry verification catching a premature repair claim.

1. **Mark Fix Applied Without Mitigating the Fault**:
   - Tap **Acknowledge** and **Mark Fix Applied** on the `ntfy` phone notification (invoking `POST /incidents/{id}/ack` and `POST /incidents/{id}/mark-fixed` on FastAPI `:8000` with `X-Grid-Token`), **or** use the **Operator Response Panel** in **`L3 // ALARM LEDGER & VERIFICATION`**.
   - The alarm transitions to **`VERIFYING`** rather than blindly closing as resolved.
2. **Automatic Tier-2 Escalation**:
   - Because the feeder remains in `overload_fault`, `src/alerts/verifier.py` sees risk stay `HIGH`/`CRITICAL` past `VERIFY_TIMEOUT_SECONDS` (`45s`).
   - The alarm automatically escalates to **`ESCALATED [T2]`**, routing an urgent alert to the Tier-2 Control Room Manager (`ntfy` Tier-2 topic + optional SMTP Email audit log).

---

## Minute 2:15 - 3:00 | Mitigation, Auto-Verified Recovery & Big Data Proof

**Goal:** Prove telemetry-verified closure and finish with live MongoDB Big Data performance evidence.

1. **`L1 // SYSTEM OVERVIEW`**:
   - Click **Apply Mitigation** (or **Restore Baseline**) on the Fault & Mitigation Dispatch bar.
2. **`L3 // ALARM LEDGER & VERIFICATION`**:
   - Watch Verification progress advance **`0/2 windows -> 1/2 windows -> 2/2 windows`** as risk drops below `45.0` across 2 consecutive windows (`VERIFY_CONSECUTIVE_WINDOWS=2`).
   - The incident automatically transitions to **`RESOLVED [AUTO]`** (`auto_verified = True`), persists `verification_readings`, and dispatches a resolution confirmation push.
3. **`L4 // MONGODB DATA ENGINE & BENCHMARKS`**:
   - Show live MongoDB **`collStats` / `dbStats`** metrics (`Telemetry Docs`, `Raw Logical Size`, `Compressed Storage`, `Compression Ratio`, `Active Indexes`, and `Change Stream` mode).
   - Walk through the interactive **`COLLSCAN` vs. `IXSCAN`** chart and rendered [reports/benchmark_report.md](../reports/benchmark_report.md):
     - **500,000 telemetry documents** ingested in **21.25 s** (`23,535 docs/s` end-to-end, `41,416 docs/s` write-only).
     - **Per-asset index (`idx_telemetry_asset_ts`)**: **93.2% fewer buckets examined** (`974 -> 66`).
     - **Top-10 leaderboard (`idx_risk_window_score`)**: **97.1% fewer docs examined** (`342 -> 10`, eliminating `COLLSCAN` + `SORT`).

---

## Offline / No-Docker Fallback

If running without Docker or network access:
- Launch `streamlit run src/ui/dashboard.py` and select **In-Memory Demo** in the sidebar (or set `$env:GRID_UI_DEMO_ONLY = "1"`). All four ISA-101 levels (`L1`-`L4`), Bengaluru map, dispatch controls, `ntfy` dry-run verification, and benchmark visualizations run locally.
- Run `pytest -v -W error::DeprecationWarning` to verify all automated unit and integration tests.
