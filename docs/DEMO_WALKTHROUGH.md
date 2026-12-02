# 5-Minute Live Demo Walkthrough — Grid Risk Engine (MongoDB)

Use this runbook to present the **Grid Risk Engine** live in **5 minutes**: starting from a healthy baseline grid, injecting a cascading heatwave/overload event, computing idempotent MongoDB risk snapshots, triggering real-time Change Stream alerts & operator incident acknowledgement, and closing with control-room visualizations and 500k-record Big Data benchmark proof.

---

## Pre-Flight Setup (Do 2 Minutes Before Presenting)

Open **three PowerShell terminals** in the project root with the virtual environment activated (`.venv\Scripts\Activate.ps1`):

```powershell
# 1. Start MongoDB 7.0 replica set (rs0) and verify connectivity
docker compose up -d
python -m src.db.connection --ping

# 2. Initialize Time Series + standard collections and secondary/compound indexes
python -m src.db.collections --init --list-indexes
```

- **Terminal 1 (Live Alert Watcher)** — start before Minute 1:
  ```powershell
  python -m src.alerts.watcher --collection risk_snapshots --checkpoint-path .data/change_stream_token.json --reset-token
  ```
  > **Standalone `mongod` fallback** (if Docker replica set is unavailable): add `--poll-fallback` to the command above.
- **Terminal 2 (Streamlit Control Room)** — start and keep open in a browser tab:
  ```powershell
  streamlit run src/ui/dashboard.py
  ```
- **Terminal 3 (Driver Terminal)** — run all demo commands below here.

---

## Minute 0:00 – 1:00 | Normal Baseline Grid

**Goal:** Show hierarchical topology seeding, Time Series ingestion under normal load, and a clean green fleet.

```powershell
# Seed 57 hierarchical grid assets across industrial, commercial & residential zones (idempotent)
python -m scripts.seed_topology --init-collections --verify-idempotency

# Run an end-to-end normal baseline window (init -> seed -> normal telemetry -> $merge risk agg -> incidents)
python -m scripts.run_pipeline --duration-minutes 30 --interval-seconds 60 --fault-profile normal --verify-idempotency
```

**What to point out:**
1. `seed_topology` creates **3 substations, 18 feeders (33kV/11kV), and 36 transformers** (`57` assets total) and confirms zero duplicates on re-run (`--verify-idempotency`).
2. `grid_telemetry` is a native MongoDB **Time Series** collection (`timeField="timestamp"`, `metaField="metadata"`, `granularity="minutes"`).
3. Switch briefly to **Terminal 2 (Streamlit Dashboard)**: KPI cards show `0` active `CRITICAL`/`HIGH` alerts and low fleet risk. (If you opened the dashboard before seeding, point out the clean cold-start setup banner.)

---

## Minute 1:00 – 2:15 | Inject Cascading Overload & Heatwave Scenario

**Goal:** Inject realistic evening peak + heatwave stress across feeders and transformers at high throughput.

```powershell
# High-volume evening peak heatwave simulation (unordered bulk_write with retries + cascading feeder stress)
python -m src.ingest.simulator --records 25000 --days 2 --interval-sec 60 --batch-size 5000 --scenario evening_peak_heatwave --stress-feeders 2
```

*(Alternative 5-second burst if you want immediate extreme storm breaker trips in the last 30 minutes:)*
```powershell
python -m scripts.run_pipeline --mode end-to-end --duration-minutes 30 --interval-seconds 60 --fault-profile extreme_storm
```

**What to point out:**
1. Highlight the structured JSON output: **25,000 telemetry readings** ingested via unordered `bulk_write` at tens of thousands of `docs/sec`, with `event_counts` showing injected `OVERLOAD`, `THERMAL_WARNING`, `VOLTAGE_SAG`, and `BREAKER_TRIP` events on the stressed 11kV feeders.
2. Mention resilience built into `BulkTelemetryLoader`: transient errors retry with exponential backoff + jitter, while non-retryable documents route to a JSONL dead-letter queue (`--dead-letter-path`).

---

## Minute 2:15 – 3:15 | Risk Scoring & Idempotent MongoDB Aggregation

**Goal:** Prove that heavy analytics execute inside MongoDB using native aggregation pipelines (`$setWindowFields`, `$lookup`, `$merge`) without corrupting state on re-runs.

```powershell
# Execute $setWindowFields rolling-average/slope + $lookup + $merge risk assessment and verify idempotency
python -m scripts.run_pipeline --mode assess-only --window-minutes 90 --rolling-minutes 15 --as-of latest --top 8 --verify-idempotency
```

*(Optional 10-second deep dive into the 5-factor formula in `src/risk/scoring.py`:)*
```powershell
python -m src.risk.scoring --avg-util 88 --max-util 108 --voltage-dev 0.07 --freq-dev 0.14 --max-temp 99 --thermal-limit 95 --trips 1 --criticality 1.3
```

**What to point out:**
1. Look at the console leaderboard: stressed transformers/feeders jump to `HIGH` and `CRITICAL` (`risk_score` up to `100.0`) with explicit `load_utilization_ratio`, `thermal_stress_index`, `power_quality_penalty`, human-readable `triggered_reasons`, and concrete `recommended_action` (e.g., load transfer / cooling inspection).
2. Point out the **Idempotency check**: `passed=True` — re-running on the same `window_end` replaces snapshots via `$merge` on `{asset_id, window_end}` with **zero duplicate snapshots or incidents**.

---

## Minute 3:15 – 4:00 | Real-Time Change Stream Alert & Incident Lifecycle

**Goal:** Show operators receiving real-time alerts and acknowledging incidents without alert storms.

1. **Switch to Terminal 1 (Watcher):**
   - Point out the structured `HIGH` / `CRITICAL` alert records captured live from `risk_snapshots` via MongoDB Change Streams.
   - Note that the watcher atomically saves its resume token to `.data/change_stream_token.json` and appends alerts to `reports/alerts_stream.jsonl`. Restarting the watcher resumes right where it left off (or resets cleanly with `--reset-token`).
2. **Acknowledge an active incident in Terminal 3:**
   Copy one `incident_id` printed by Terminal 1 (or the sample incident output from `scripts.run_pipeline --mode assess-only`):
   ```powershell
   # Acknowledge an OPEN incident as a control-room operator
   python -m src.alerts.incident_manager --acknowledge <INCIDENT_ID> --operator lead-dispatch

   # Re-run incident evaluation to prove ACKNOWLEDGED state is preserved (no duplicate OPEN alert)
   python -m src.alerts.incident_manager
   ```

**What to point out:**
- Deterministic incident IDs (`INC-<ASSET>-<DRIVER>-<YYYYMMDD>`) + `ReplaceOne(..., upsert=True)` keep `ACKNOWLEDGED` incidents acknowledged across pipeline re-runs and automatically transition them to `RESOLVED` once risk normalizes.

---

## Minute 4:00 – 5:00 | Control-Room Dashboard & Big Data Benchmark Proof

**Goal:** Tie operational visibility together with quantitative MongoDB Big Data performance evidence.

1. **Switch to Terminal 2 (Streamlit Control Room — `src/ui/dashboard.py`):**
   - Walk through the **KPI Strip** (`Monitored Assets`, `Active CRITICAL / HIGH`, `Peak Feeder Load %`, `Average Oil Temp`, `Fleet Mean Risk`).
   - Use the **Cascading Sidebar Filters**: narrow by `zone_type` -> `substation_id` -> `feeder_id` -> `risk_level = CRITICAL, HIGH`.
   - Select the top stressed transformer to inspect its **`triggered_reasons`**, **`recommended_action`**, **Active Power Load (`kW`) vs. 85%/100% Rated Capacity** chart (with `BREAKER_TRIP` markers), and **Oil Temp (`°C`) vs. `max_oil_temp_c`** chart.
   - Show the sidebar **Run Risk Pipeline** button (safely gated on `MONGODB_URI` configuration) and operator incident acknowledgement controls.
2. **Close with Big Data Benchmark Proof (`reports/benchmark_report.md`):**
   Open [reports/benchmark_report.md](../reports/benchmark_report.md) (or run a fast live tier with `--record-counts 10000` if time permits):
   ```powershell
   # Quick live reproducibility check (~3 seconds)
   python -m scripts.benchmarks.benchmark_ingest_agg --record-counts 10000 --batch-sizes 1000,5000 --explain-iterations 3 --output-md reports/benchmark_demo.md
   ```
   **Closing numbers from the full 500k run ([reports/benchmark_report.md](../reports/benchmark_report.md)):**
   - **500,000 telemetry documents** ingested in **21.25 s** (`23,535 docs/s` end-to-end, `41,416 docs/s` write-only).
   - **Time Series compression**: `9.3 MiB` logical -> **`6.3 MiB` compressed** across **`974` buckets** (`13.16 B/doc`).
   - **Secondary/compound indexing (`explain("executionStats")`)**:
     - Per-asset range lookup (`idx_telemetry_asset_ts`): **93.2% fewer buckets examined** (`974 -> 66`).
     - Top-10 risk leaderboard (`idx_risk_window_score`): **97.1% fewer docs examined** (`342 -> 10`, eliminating `COLLSCAN` + in-memory `SORT`).

---

## Emergency Fallback (No Docker / Offline Machine)

If MongoDB is unavailable during the presentation, every core capability can still be demonstrated cleanly:
- **Dashboard Demo Mode**: Open `streamlit run src/ui/dashboard.py` and switch the sidebar Data Source to **In-Memory Demo (Offline)** (or set `$env:GRID_UI_DEMO_ONLY = "1"`).
- **Offline Pipeline & Benchmarks**: Append `--in-memory` to `scripts.run_pipeline` or `scripts.benchmarks.benchmark_ingest_agg`.
- **Full Automated Verification**: Run `pytest -v -W error::DeprecationWarning` (all passing tests covering schema, simulation, modular risk engine, cascading risk, Change Stream resume tokens, benchmarks, sharding, and UI).
