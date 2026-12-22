# Grid Risk Engine (MongoDB)

[![Live Demo](https://img.shields.io/badge/Live%20ADMS%20Control%20Room-grid--risk--engine.streamlit.app-10B981?style=for-the-badge&logo=streamlit&logoColor=white)](https://grid-risk-engine.streamlit.app/)

**Large-Scale Energy & Power Grid Data Processing, Real-Time Closed-Loop Risk Assessment, and Multi-Channel Alerting using MongoDB**

A modular power grid telemetry ingestion, MongoDB Time Series analytics (`$setWindowFields`, `$graphLookup`, idempotent `$merge`), live Karnataka KPTCL SLDC + Open-Meteo Bengaluru weather + OpenStreetMap substation digital twin, closed-loop incident auto-verification, multi-channel alerting (`ntfy` phone push + optional Email SMTP + optional Telegram), token-authenticated FastAPI action callbacks, query-index benchmarking, and an ISA-101 / ISA-18.2 4-level ADMS Control Room (`src/ui/dashboard.py`) built with Python 3.11+, Pydantic, and PyMongo.

> **Live Cloud Control Room:** Open [grid-risk-engine.streamlit.app](https://grid-risk-engine.streamlit.app/) to explore live KPTCL SLDC Karnataka grid loads, Bengaluru Open-Meteo weather, OSM substation topology links, and interactive fault/mitigation dispatch in your browser.
>
> Ready for a local live presentation? Follow the 3-minute closed-loop script in [docs/DEMO_WALKTHROUGH.md](docs/DEMO_WALKTHROUGH.md) or launch all services in one command with `.\scripts\start_demo.ps1`.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Ingest["1. Topology, Batch & Real-Time Ingestion"]
        SEED["scripts/seed_topology.py\n(57 Bengaluru assets +\nTier 1/2 oncall_contacts)"]
        SIM["src/ingest/simulator.py\n(baseline / heatwave / storm,\nmetaField-batched bulk_write + DLQ)"]
        RT["scripts/run_realtime.py\n(live ticker reading grid_control_state\n+ risk cycle + auto-verifier)"]
    end

    subgraph Mongo["2. MongoDB Storage Layer (rs0 / Atlas)"]
        TOPO[("grid_topology\n(Standard + 2dsphere)")]
        TS[("grid_telemetry\n(Time Series:\ntimeField=timestamp,\nmetaField=metadata)")]
        RISK[("risk_snapshots\n(Standard + unique\nasset_id + window_end)")]
        INC[("grid_incidents\n(OPEN -> ACK -> VERIFYING\n-> RESOLVED / ESCALATED)")]
        ONCALL[("oncall_contacts &\ngrid_control_state")]
    end

    subgraph RiskEngine["3. Modular Risk Engine (src/risk/)"]
        BUILDER["pipeline_builder.py + scoring.py\n($setWindowFields / $group / $lookup)"]
        RUNNER["risk_runner.py + aggregator.py\n(idempotent $merge + incident sync)"]
        CASC["cascading_risk.py\n($graphLookup upstream propagation)"]
    end

    subgraph ClosedLoop["4. Multi-Channel Alerting, Callbacks & SCADA UI"]
        VER["src/alerts/verifier.py\n(N=2 hysteresis auto-verify\n+ SLA/fix-timeout escalation)"]
        WATCH["src/alerts/watcher.py\n(Change Stream + resume token\n+ poll fallback)"]
        NOTIFY["src/alerts/notifiers.py & telegram_bot.py\n(ntfy Push + SMTP Email +\nTelegram + Console dry-run)"]
        API["src/alerts/action_api.py\n(FastAPI POST /ack, /mark-fixed,\n/escalate via X-Grid-Token)"]
        UI["src/ui/dashboard.py\n(ISA-101 L1-L4 ADMS Control Room)"]
        BENCH["scripts/benchmarks/\nbenchmark_ingest_agg.py\n(500k scale + explain before/after)"]
    end

    SEED -->|ReplaceOne upsert| TOPO
    SEED -->|ReplaceOne upsert| ONCALL
    SIM -->|metaField-grouped bulk_write| TS
    RT -->|live ticks| TS
    ONCALL --> RT

    TOPO --> BUILDER
    TS --> BUILDER
    BUILDER --> RUNNER
    RUNNER -->|$merge idempotent| RISK
    RUNNER -->|HIGH/CRITICAL upsert| INC
    RISK --> CASC
    CASC -->|upstream scores| RISK

    RISK --> VER
    VER -->|RESOLVED / ESCALATED| INC
    INC -.->|Change Stream| WATCH
    WATCH --> NOTIFY
    ONCALL --> NOTIFY
    NOTIFY -->|ntfy Action Buttons| API
    API -->|state update| INC

    TOPO --> UI
    TS --> UI
    RISK --> UI
    INC --> UI
    ONCALL --> UI
    UI -->|Crisis Deck| ONCALL

    TS --> BENCH
    RISK --> BENCH
```

---

## MongoDB Data Model & Risk Engine

### Managed Collections (`src/db/collections.py` & `src/db/indexes.py`)

| Collection | Type | Key Schema & Purpose | Primary / Compound Indexes |
| --- | --- | --- | --- |
| `grid_topology` | Standard | Bengaluru metro substations, 33kV/11kV feeders, and distribution transformers (`asset_id`, `feeder_id`, `substation_id`, `zone_type`, `rated_kva`, `max_current_a`, `max_oil_temp_c`, `criticality_weight`, GeoJSON `location`). | `uq_topology_asset_id` (unique), `idx_topology_substation_feeder`, `idx_topology_zone_type`, `idx_topology_upstream_feeder`, `idx_topology_location_2dsphere` |
| `grid_telemetry` | **Time Series** | `timeField="timestamp"`, `metaField="metadata"` (`{asset_id, feeder_id, substation_id, zone_type}`), `granularity="minutes"`. Stores electrical load (`active_power_kw`, `current_a`, `utilization_pct`), voltage/PF/frequency (`voltage_pu`, `power_factor`, `frequency_hz`), thermal (`oil_temp_c`, `ambient_temp_c`), breaker state, and event flags. | `idx_telemetry_asset_ts`, `idx_telemetry_feeder_ts`, `idx_telemetry_substation_ts`, `idx_telemetry_zone_ts` |
| `risk_snapshots` | Standard | Idempotent per-asset windowed risk assessments written via `$merge` (`whenMatched: "replace"`, `whenNotMatched: "insert"`). | `uq_risk_asset_window_end` (unique), `uq_risk_asset_window` (unique), `idx_risk_level_window_score`, `idx_risk_window_score`, `idx_risk_feeder_window`, `idx_risk_substation_window`, `idx_risk_zone_tier_window` |
| `grid_incidents` | Standard | Closed-loop incident state machine (`OPEN → ACKNOWLEDGED → VERIFYING → RESOLVED / ESCALATED`) with deterministic IDs (`INC-<ASSET>-<DRIVER>-<YYYYMMDD>`), 10-char `short_id`, hysteresis `consecutive_normal_windows`, `auto_verified`, and `verification_readings`. | `uq_incidents_incident_id` (unique), `idx_incidents_level_window_score`, `idx_incidents_status_severity`, `idx_incidents_asset_status`, `idx_incidents_feeder_status`, `idx_incidents_short_id` |
| `oncall_contacts` | Standard | Tier-1 (Field Engineer) and Tier-2 (Control Room Manager) routing mapped by `substation_id` / `zone_type` to `ntfy_topic`, `email`, `telegram_chat_id`, and `authorized_user_ids`. | `uq_oncall_contact_id` (unique), `idx_oncall_substation_tier`, `idx_oncall_zone_tier` |
| `grid_control_state` | Standard | Live operator control document (`state_id="live_sim"`) switching `scripts/run_realtime.py` between `normal`, `overload_fault`, and `crew_repair` on a target feeder. | `uq_control_state_id` (unique) |

### Risk Scoring & Auto-Verification (`src/risk/` & `src/alerts/`)
- **Multi-Factor & `$setWindowFields` Risk Scoring (`src/risk/scoring.py`, `pipeline_builder.py`, `risk_runner.py`)**: Evaluates thermal utilization, voltage deviation (`1.00 p.u.`), oil temperature, frequency excursion, and breaker trips alongside rolling trends (`$avg`, `$derivative`, `$shift`) and `$lookup` ratings, writing idempotent `0–100` snapshots (`NORMAL`, `WATCH`, `HIGH`, `CRITICAL`) with `triggered_reasons` and `recommended_action`.
- **Cascading Risk Propagation (`src/risk/cascading_risk.py`)**: Propagates downstream transformer and 11kV feeder stress upward to parent 33kV feeders and substations with `$graphLookup` topology awareness.
- **Closed-Loop Auto-Verification (`src/alerts/verifier.py`)**:
  - **Auto-Verify Recovery**: When an active incident's asset drops below `VERIFY_NORMAL_RISK_THRESHOLD` (`45.0`) for `VERIFY_CONSECUTIVE_WINDOWS` (`2`) consecutive windows, automatically transitions it to `RESOLVED` with `auto_verified=True` and recovery telemetry proof.
  - **SLA & Failed-Fix Escalation**: Automatically escalates unacknowledged `OPEN` incidents past `SLA_ACK_SECONDS` (`60s`), or `VERIFYING` incidents (operator marked fix applied) whose telemetry stays `HIGH`/`CRITICAL` past `VERIFY_TIMEOUT_SECONDS` (`45s`), bumping `escalation_level` to `2` (Control Room Manager).
- **Multi-Channel Alerting & FastAPI Action Callbacks (`src/alerts/notifiers.py`, `action_api.py`, `telegram_bot.py`)**:
  - **`NtfyNotifier`**: Native phone push alerts via `NTFY_BASE_URL` with severity-mapped `Priority` (`high` / `urgent` / `default`), emoji `Tags`, and interactive HTTP POST `Actions` buttons (`Acknowledge`, `Mark Fix Applied`) authenticated with `X-Grid-Token`.
  - **`EmailNotifier`**: Optional SMTP STARTTLS alerts for Tier-2 escalations and audit trails (skips cleanly when `SMTP_HOST`/`SMTP_USER` are blank).
  - **`TelegramAlertDispatcher`**: Optional interactive Telegram bot with `<64`-byte inline callback buttons (`ack:<short_id>`, `fix:<short_id>`, `esc:<short_id>`) and sender authorization.
  - **`ConsoleNotifier` / `--dry-run`**: Zero-network structured logging fallback for local testing and CI.

---

## Repository Structure

```text
├── .github/workflows/ci.yml         # GitHub Actions CI (pytest on Python 3.11 & 3.12)
├── .streamlit/config.toml           # ISA-101 matte charcoal theme (#0D1117 / #151B23) & viewer toolbarMode
├── docker-compose.yml               # Local MongoDB 7.0 single-node replica set (rs0)
├── .env.example                     # Configuration template (no hardcoded credentials)
├── docs/
│   ├── DEMO_WALKTHROUGH.md          # 3-minute live closed-loop crisis walkthrough
│   └── SHARDING_DESIGN.md           # MongoDB 8.0+ metaField sharding architecture
├── reports/
│   ├── benchmark_report.md          # Canonical scale-tier (10k/100k/500k) & before/after index report
│   └── benchmark_report.json        # Machine-readable benchmark evidence
├── scripts/
│   ├── start_demo.ps1               # One-click Windows launcher (MongoDB + 4 labeled service windows)
│   ├── seed_topology.py             # Deterministic Bengaluru topology & Tier 1/2 on-call seeder
│   ├── setup_sharding.py            # MongoDB 8.0+ metaField sharding planner & setup CLI
│   ├── run_pipeline.py              # Unified batch pipeline & $setWindowFields risk assessment CLI
│   ├── run_realtime.py              # Continuous closed-loop telemetry streamer + verifier runner
│   └── benchmarks/
│       └── benchmark_ingest_agg.py  # Unified 10k/100k/500k + dbStats/collStats + explain suite
├── src/
│   ├── config.py                    # Pydantic BaseSettings (.env resolved from repo root)
│   ├── models.py                    # Pydantic v2 domain schemas
│   ├── logging_utils.py             # Structured JSON/text logging
│   ├── db/                          # connection.py, collections.py, indexes.py
│   ├── ingest/                      # simulator.py (canonical metaField-grouped simulator & bulk loader)
│   ├── risk/                        # scoring.py, pipeline_builder.py, risk_runner.py, cascading_risk.py, aggregator.py
│   ├── alerts/                      # incident_manager.py, verifier.py, watcher.py, notifiers.py, action_api.py, telegram_bot.py
│   └── ui/                          # dashboard.py (ISA-101 / ISA-18.2 L1-L4 ADMS Control Room)
└── tests/                           # Automated unit & integration tests (pytest)
```

---

## Setup & Prerequisites

### 1. Python Virtual Environment & Dependencies
```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy .env.example .env
```

Edit `.env` to configure:
- **MongoDB**: Leave defaults for local `rs0` (`localhost:27017`) or set `MONGODB_URI` for MongoDB Atlas.
- **Phone Push (`ntfy`)**: Set `NTFY_ENABLED=true`, customize unique `NTFY_TIER1_TOPIC` / `NTFY_TIER2_TOPIC`, and subscribe to those topics in the `ntfy` mobile app.
- **Action Callback API**: Set `ACTION_API_TOKEN` (shared secret for `X-Grid-Token`) and `ACTION_API_BASE_URL` (e.g., `http://localhost:8000` locally or a tunnel URL for remote phone taps).
- **Optional Email SMTP / Telegram**: Populate `SMTP_HOST`/`SMTP_USER`/`SMTP_PASSWORD` or `TELEGRAM_BOT_TOKEN` (leaving them empty skips cleanly without errors).

### 2. One-Click Windows Demo Launch (`scripts/start_demo.ps1`)
Start MongoDB (`docker compose up -d`), seed Bengaluru topology + on-call contacts if needed, and open all 4 services in separate labeled PowerShell windows:

```powershell
# Full live stack (Action API :8000, Change Stream Watcher, Real-Time Runner, SCADA Dashboard :8501)
.\scripts\start_demo.ps1

# Safe zero-network dry-run mode (Console alerts only)
.\scripts\start_demo.ps1 -DryRun -ResetToken
```

*(If running a local standalone `mongod` without Docker, pass `-SkipDocker`; `start_demo.ps1` automatically enables `--poll-fallback` on the watcher.)*

### 3. Free Cloud Deployment (Streamlit Community Cloud + Live Data)
The live deployment at [grid-risk-engine.streamlit.app](https://grid-risk-engine.streamlit.app/) runs directly from `src/ui/dashboard.py` on **Streamlit Community Cloud** with **real Bengaluru OSM KPTCL/BESCOM substations**, **live KPTCL SLDC Karnataka grid telemetry**, and **live Open-Meteo substation micro-weather** enabled out of the box.

To add **24/7 persistent MongoDB Time Series storage** for free:
1. Create a free **MongoDB Atlas M0** sandbox cluster and allow network access (`0.0.0.0/0`).
2. In Streamlit Community Cloud (**App Settings → Secrets**), set:
   ```toml
   MONGODB_URI = "mongodb+srv://<username>:<password>@<cluster-host>/grid_risk_engine?retryWrites=true&w=majority"
   MONGODB_DB = "grid_risk_engine"
   ```
3. Reboot the app and switch **Data Source** to **Live MongoDB** in the sidebar.

---

## Step-by-Step CLI Workflows

All Python modules support `--help` and structured logging (`--log-format json|text`).

### 1. Initialize Collections, Indexes & Seed Bengaluru Topology + On-Call Routing
```powershell
docker compose up -d
python -m src.db.connection --ping
python -m src.db.collections --init --list-indexes
python -m scripts.seed_topology --init-collections --verify-idempotency
```

### 2. Run the 4 Live Closed-Loop Services Manually
```powershell
# Window 1: FastAPI Action Callback API (ntfy button callbacks via X-Grid-Token)
uvicorn src.alerts.action_api:app --host 0.0.0.0 --port 8000

# Window 2: MongoDB Change Stream Alert Watcher (ntfy + SMTP + optional Telegram)
python -m src.alerts.watcher --collection grid_incidents --poll-fallback

# Window 3: Continuous Real-Time Telemetry Streamer, Risk Scorer & Auto-Verifier
python -m scripts.run_realtime --interval-seconds 5 --window-minutes 1

# Window 4: ISA-101 / ISA-18.2 ADMS Control Room Dashboard (L1-L4)
streamlit run src/ui/dashboard.py
```

### 3. Batch Simulation, Modular Risk Pipeline & Sharding
```powershell
# High-volume metaField-grouped telemetry simulation (baseline or evening peak heatwave)
python -m src.ingest.simulator --records 50000 --days 7 --interval-sec 60 --batch-size 5000 --scenario evening_peak_heatwave --stress-feeders 2 --dead-letter-path reports/dlq.jsonl

# Unified $setWindowFields risk assessment or one-shot end-to-end run
python -m scripts.run_pipeline --mode assess-only --window-minutes 90 --rolling-minutes 15 --as-of latest --top 10 --verify-idempotency
python -m scripts.run_pipeline --mode end-to-end --duration-minutes 30 --interval-seconds 60 --fault-profile mixed_stress --verify-idempotency

# Native $group + $lookup + $merge aggregator with cascading upstream propagation
python -m src.risk.aggregator --window-minutes 30 --mode auto --include-cascading

# Inspect MongoDB 8.0+ metaField sharding design (docs/SHARDING_DESIGN.md)
python -m scripts.setup_sharding --strategy compound_meta --dry-run
```

### 4. Multi-Channel Notifiers, Verifier & Dashboard Self-Check
```powershell
# Verify ntfy / SMTP / Console notifier formatting in dry-run mode
python -m src.alerts.notifiers --dry-run

# Run auto-verification & SLA check once from CLI
python -m src.alerts.verifier

# Headless verification of the 4-tab SCADA dashboard helpers
python -m src.ui.dashboard --check
```

### 5. Reproducible Big Data & Index Benchmarks
```powershell
# Unified scale-tier ingestion (10k / 100k / 500k), dbStats/collStats, and before/after explain() suite
python -m scripts.benchmarks.benchmark_ingest_agg --record-counts 10000,100000,500000 --batch-sizes 250,1000,5000 --explain-iterations 3 --output-md reports/benchmark_report.md --output-json reports/benchmark_report.json
```

*(Append `--in-memory` to `src.db.collections`, `src.db.indexes`, `scripts.seed_topology`, `src.ingest.simulator`, `scripts.run_pipeline`, `scripts.run_realtime`, or `scripts.benchmarks.benchmark_ingest_agg` to run offline against `mongomock`.)*

---

## Verified Benchmark Highlights

Measured on live MongoDB (`reports/benchmark_report.md` — 57 assets, `grid_telemetry` Time Series collection, `batch_size=5,000`):

| Scale Tier | Total Time | End-to-End Throughput | Write-Only Throughput | Compressed Storage (`collStats`) | Time Series Buckets |
| ---: | ---: | ---: | ---: | ---: | ---: |
| **10,000 docs** | `0.393 s` | **25,458 docs/s** | `42,987 docs/s` | `4.0 KiB` | `57` |
| **100,000 docs** | `4.425 s` | **22,597 docs/s** | `39,524 docs/s` | `4.0 KiB` | `182` |
| **500,000 docs** | `21.245 s` | **23,535 docs/s** | `41,416 docs/s` | `6.3 MiB` (`13.16 B/doc`) | `974` |

Before-vs-after secondary/compound indexing (`explain("executionStats")` at 500k docs):
- **Per-asset range lookup (`idx_telemetry_asset_ts`)**: `974 -> 66` buckets examined (**93.2% reduction**), `CLUSTERED_SCAN -> IXSCAN`, `1.31x` wall speedup.
- **Top-10 risk leaderboard (`idx_risk_window_score`)**: `342 -> 10` docs examined (**97.1% reduction**), `SORT -> COLLSCAN` eliminated to `LIMIT -> FETCH -> IXSCAN`.
- **Zone-filtered risk aggregation (`idx_telemetry_zone_ts`)**: `974 -> 632` buckets examined (**35.1% reduction**); idempotent `$merge` re-run verified exact snapshot count parity (`57 == 57`).

---

## Testing & Verification

```powershell
# Run the full unit and integration test suite (strict deprecation checks, zero external network calls)
pytest -v -W error::DeprecationWarning
```
