# Grid Risk Engine (MongoDB)

**Large-Scale Energy and Power Grid Data Processing and Risk Assessment using MongoDB**

A modular power grid telemetry ingestion, MongoDB Time Series aggregation, multi-factor & `$setWindowFields` risk assessment, real-time Change Stream alerting, query-index benchmarking, and Streamlit control-room platform built with Python 3.11+, Pydantic, and PyMongo.

> Ready for a live presentation? See the 5-minute step-by-step script in [docs/DEMO_WALKTHROUGH.md](docs/DEMO_WALKTHROUGH.md).

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Ingest["1. Grid Topology & Telemetry Ingestion"]
        SEED["scripts/seed_topology.py\n(57 assets: 3 zones, 33kV/11kV)"]
        SIM_FAST["src/ingest/telemetry_simulator.py\n(normal / mixed_stress / extreme_storm)"]
        SIM_SCALE["src/ingest/simulator.py\n(baseline / evening_peak_heatwave,\nunordered bulk_write + retries + DLQ)"]
    end

    subgraph Mongo["2. MongoDB Storage Layer (rs0 / Atlas)"]
        TOPO[("grid_topology\n(Standard + 2dsphere)")]
        TS[("grid_telemetry\n(Time Series:\ntimeField=timestamp,\nmetaField=metadata)")]
        RISK[("risk_snapshots\n(Standard + unique\nasset_id + window_end)")]
        INC[("grid_incidents\n(Standard + unique\nincident_id)")]
    end

    subgraph RiskEngine["3. Risk Scoring & Aggregation"]
        AGG["src/risk/aggregator.py\n+ src/risk/scoring.py\n($group + $lookup + $merge)"]
        PIPE["src/risk/pipeline.py\n+ scripts/run_risk_assessment.py\n($setWindowFields + $lookup + $merge)"]
    end

    subgraph AlertsUI["4. Real-Time Alerting, Control Room & Benchmarks"]
        MGR["src/alerts/incident_manager.py\n(OPEN -> ACKNOWLEDGED -> RESOLVED)"]
        WATCH["src/alerts/watcher.py\n(Change Stream +\n.data/change_stream_token.json)"]
        UI["src/ui/dashboard.py\n(Streamlit Control Room)"]
        BENCH["scripts/benchmarks/\nbenchmark_ingest_agg.py\n(500k scale + explain before/after)"]
    end

    SEED -->|ReplaceOne upsert| TOPO
    SIM_FAST -->|batch insert_many| TS
    SIM_SCALE -->|unordered bulk_write| TS

    TOPO --> AGG
    TS --> AGG
    TOPO --> PIPE
    TS --> PIPE

    AGG -->|$merge idempotent| RISK
    PIPE -->|$merge idempotent| RISK
    PIPE -->|HIGH/CRITICAL upsert| INC

    RISK --> MGR
    MGR -->|ReplaceOne upsert| INC
    RISK -.->|Change Stream| WATCH
    INC -.->|Change Stream| WATCH
    WATCH -->|route snapshot alerts| MGR

    TOPO --> UI
    TS --> UI
    RISK --> UI
    INC --> UI

    TS --> BENCH
    RISK --> BENCH
```

---

## MongoDB Data Model & Risk Engine

### Managed Collections (`src/db/collections.py` & `src/db/indexes.py`)

| Collection | Type | Key Schema & Purpose | Primary / Compound Indexes |
| --- | --- | --- | --- |
| `grid_topology` | Standard | Substations, 33kV/11kV feeders, and distribution transformers (`asset_id`, `feeder_id`, `substation_id`, `zone_type`, `rated_kva`, `max_current_a`, `max_oil_temp_c`, `criticality_weight`, GeoJSON `location`). | `uq_topology_asset_id` (unique), `idx_topology_substation_feeder`, `idx_topology_zone_type`, `idx_topology_upstream_feeder`, `idx_topology_location_2dsphere` |
| `grid_telemetry` | **Time Series** | `timeField="timestamp"`, `metaField="metadata"` (`{asset_id, feeder_id, substation_id, zone_type}`), `granularity="minutes"`. Stores electrical load (`active_power_kw`, `current_a`, `utilization_pct`), voltage/frequency (`voltage_pu`, `frequency_hz`), thermal (`oil_temp_c`, `ambient_temp_c`), breaker state, and event flags. | `idx_telemetry_asset_ts`, `idx_telemetry_feeder_ts`, `idx_telemetry_substation_ts`, `idx_telemetry_zone_ts` |
| `risk_snapshots` | Standard | Idempotent per-asset windowed risk assessments written via `$merge` (`whenMatched: "replace"`, `whenNotMatched: "insert"`). | `uq_risk_asset_window_end` (unique), `uq_risk_asset_window` (unique), `idx_risk_level_window_score`, `idx_risk_window_score`, `idx_risk_feeder_window`, `idx_risk_substation_window`, `idx_risk_zone_tier_window` |
| `grid_incidents` | Standard | Deterministic incident queue (`INC-<ASSET>-<DRIVER>-<YYYYMMDD>`) preserving `ACKNOWLEDGED` state across re-runs and auto-resolving when risk normalizes. | `uq_incidents_incident_id` (unique), `idx_incidents_level_window_score`, `idx_incidents_status_severity`, `idx_incidents_asset_status`, `idx_incidents_feeder_status` |

### Risk Scoring Models
- **Multi-Factor Scoring (`src/risk/scoring.py` & `src/risk/aggregator.py`)**: Evaluates 5 weighted operational factors — thermal utilization (`0.30`), voltage deviation from `1.00 p.u.` (`0.22`), oil/conductor temperature (`0.17`), frequency excursion (`0.16`), and breaker trips (`0.15`) — blended with a `0.82 * peak_factor` floor (so severe single-point faults are never masked) and an N-1 topological criticality multiplier, mapping to `LOW`, `MODERATE`, `HIGH`, and `CRITICAL`.
- **Windowed Trend Pipeline (`src/risk/pipeline.py` & `scripts/run_risk_assessment.py`)**: Uses MongoDB `$setWindowFields` (`$avg`, `$derivative`, `$shift`) over recent rolling intervals plus `$lookup` into `grid_topology` to compute `load_utilization_ratio`, `thermal_stress_index`, and `power_quality_penalty`, producing composite `0–100` `risk_score`, `risk_level` (`NORMAL`, `WATCH`, `HIGH`, `CRITICAL`), human-readable `triggered_reasons`, and operator `recommended_action`.

---

## Repository Structure

```text
├── .github/workflows/ci.yml         # GitHub Actions CI (pytest on Python 3.11 & 3.12)
├── docker-compose.yml               # Local MongoDB 7.0 single-node replica set (rs0)
├── .env.example                     # Configuration template (no hardcoded credentials)
├── docs/
│   ├── DEMO_WALKTHROUGH.md          # 5-minute live presentation script
│   └── SHARDING_DESIGN.md           # MongoDB 8.0+ metaField sharding architecture
├── reports/
│   ├── benchmark_report.md          # Scale-tier (10k/100k/500k) & before/after index report
│   └── benchmark_results.md         # 6-workload query/aggregation explain() comparison
├── scripts/
│   ├── seed_topology.py             # Deterministic multi-zone topology seeder
│   ├── setup_sharding.py            # MongoDB 8.0+ metaField sharding planner & setup CLI
│   ├── run_pipeline.py              # End-to-end orchestrator (init -> seed -> ingest -> agg -> incidents)
│   ├── run_risk_assessment.py       # $setWindowFields + $lookup + $merge CLI runner
│   ├── benchmark_ingest.py          # High-volume ingest + collStats benchmark
│   ├── benchmark_queries.py         # 6-workload before/after explain("executionStats") harness
│   └── benchmarks/
│       └── benchmark_ingest_agg.py  # Reproducible 10k/100k/500k + dbStats/collStats + explain suite
├── src/
│   ├── config.py                    # Pydantic BaseSettings (.env driven)
│   ├── models.py                    # Pydantic v2 domain schemas
│   ├── logging_utils.py             # Structured JSON/text logging
│   ├── db/                          # connection.py, collections.py, indexes.py
│   ├── ingest/                      # telemetry_simulator.py, simulator.py (metaField-grouped batches)
│   ├── risk/                        # scoring.py, pipeline_builder.py, risk_runner.py, cascading_risk.py, aggregator.py, pipeline.py
│   ├── alerts/                      # incident_manager.py, watcher.py (Change Streams)
│   └── ui/                          # dashboard.py (primary Control Room), app.py (alternate view)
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

Edit `.env` if you want to point `MONGODB_URI` to MongoDB Atlas or a custom host (default points to local `rs0` on port `27017`—never commit secrets to source control).

### 2. Start Local MongoDB Replica Set (`rs0`)
MongoDB Change Streams require a replica set. `docker-compose.yml` starts MongoDB 7.0 with `--replSet rs0` and automatically initiates `rs0`:

```powershell
docker compose up -d
python -m src.db.connection --ping
```

*(If running a local standalone `mongod` without Docker, all ingestion, aggregation, dashboard, and benchmark commands work directly; pass `--poll-fallback` when running `src.alerts.watcher`.)*

---

## Step-by-Step CLI Workflows

All modules support `--help` and structured logging (`--log-format json|text`).

### 1. Initialize Collections, Indexes & Seed Topology
```powershell
# Create Time Series + standard collections and secondary/compound indexes
python -m src.db.collections --init --list-indexes

# Seed 57 hierarchical assets (3 substations, 18 feeders, 36 transformers) idempotently
python -m scripts.seed_topology --init-collections --verify-idempotency
```

### 2. Generate Telemetry (Normal Baseline or Stress Scenarios)
```powershell
# Quick 30-minute baseline or fault-injected SCADA telemetry
python -m src.ingest.telemetry_simulator --duration-minutes 30 --interval-seconds 60 --fault-profile normal
python -m src.ingest.telemetry_simulator --duration-minutes 30 --interval-seconds 60 --fault-profile extreme_storm

# High-volume heatwave stress simulation with unordered bulk_write, retries & optional dead-letter log
python -m src.ingest.simulator --records 50000 --days 7 --interval-sec 60 --batch-size 5000 --scenario evening_peak_heatwave --stress-feeders 2 --dead-letter-path reports/dlq.jsonl
```

### 3. Run Risk Scoring, Aggregation & End-to-End Pipeline
```powershell
# Ad-hoc multi-factor risk evaluation from CLI metrics
python -m src.risk.scoring --avg-util 82 --max-util 104 --voltage-dev 0.065 --freq-dev 0.12 --max-temp 98 --thermal-limit 95 --trips 1 --criticality 1.3

# Run native MongoDB $group + $lookup + $merge risk aggregation (plus optional upstream cascading propagation)
python -m src.risk.aggregator --window-minutes 30 --mode auto --include-cascading

# Propagate downstream transformer/feeder stress to parent feeders & substations directly
python -m src.risk.cascading_risk --dry-run

# Inspect MongoDB 8.0+ metaField sharding plan (see docs/SHARDING_DESIGN.md)
python -m scripts.setup_sharding --strategy compound_meta --dry-run

# Run $setWindowFields rolling-trend risk assessment + idempotency verification
python -m scripts.run_risk_assessment --window-minutes 90 --rolling-minutes 15 --as-of latest --top 10 --verify-idempotency

# One-shot end-to-end pipeline (init -> seed -> ingest -> risk agg -> incident evaluation)
python -m scripts.run_pipeline --duration-minutes 30 --interval-seconds 60 --fault-profile mixed_stress --verify-idempotency
```

### 4. Incident Lifecycle & Real-Time Change Stream Alert Watcher
```powershell
# Terminal 1: Start Change Stream watcher with atomic resume-token checkpointing
python -m src.alerts.watcher --collection risk_snapshots --checkpoint-path .data/change_stream_token.json --alert-log-path reports/alerts_stream.jsonl

# Watch both risk_snapshots and grid_incidents, or clear a saved token before restarting
python -m src.alerts.watcher --collection both --reset-token

# Standalone MongoDB fallback (no replica set required)
python -m src.alerts.watcher --collection risk_snapshots --poll-fallback

# Evaluate incidents directly or acknowledge an active incident as an operator
python -m src.alerts.incident_manager --include-moderate
python -m src.alerts.incident_manager --acknowledge <INCIDENT_ID> --operator lead-dispatch
```

### 5. Launch the Control-Room Dashboard (Streamlit)
```powershell
# Primary polished live-demo control-room dashboard (cold-start safe, cascading filters, threshold charts, safe pipeline trigger)
streamlit run src/ui/dashboard.py

# Alternate dashboard view
streamlit run src/ui/app.py

# Offline headless verification of dashboard data & pipeline helpers
python -m src.ui.dashboard --check
```

### 6. Reproducible Big Data & Index Benchmarks
```powershell
# Full scale-tier ingestion (10k / 100k / 500k), dbStats/collStats, and before/after explain() suite
python -m scripts.benchmarks.benchmark_ingest_agg --record-counts 10000,100000,500000 --batch-sizes 250,1000,5000 --explain-iterations 3 --output-md reports/benchmark_report.md --output-json reports/benchmark_report.json

# 6-workload query/aggregation explain("executionStats") before vs. after index creation
python -m scripts.benchmark_queries --iterations 5

# Inspect or toggle managed indexes directly
python -m src.db.indexes --list
```

*(Append `--in-memory` to `src.db.collections`, `src.db.indexes`, `scripts.seed_topology`, `src.ingest.simulator`, `scripts.run_pipeline`, `scripts.run_risk_assessment`, or `scripts.benchmarks.benchmark_ingest_agg` to run offline against `mongomock` without a live MongoDB server.)*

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
# Run the full unit and integration test suite (70 tests, strict deprecation checks)
pytest -v -W error::DeprecationWarning
```
