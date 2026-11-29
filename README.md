# Large-Scale Energy and Power Grid Data Processing and Risk Assessment using MongoDB

A modular power grid telemetry ingestion, Time Series aggregation, multi-factor risk scoring, incident alerting, and control-room monitoring platform backed by MongoDB.

## Repository Structure

- **`docker-compose.yml` & `.env.example`**: Local MongoDB 7.0 single-node replica set (`rs0`) for Change Streams, transactions, and `$merge` pipelines, plus optional MongoDB Atlas URI support via `MONGODB_URI`.
- **`src/config.py`**: Pydantic `BaseSettings` reading `MONGODB_URI`, `MONGODB_DB`, collection names, and risk thresholds from `.env` (zero hardcoded credentials or connection strings).
- **`src/db/connection.py`**: Thread-safe singleton/cached `MongoClient`, connection & replica set health check (`--ping`), and collection getters (`get_topology_collection`, `get_telemetry_collection`, `get_risk_snapshots_collection`, `get_incidents_collection`).
- **`src/db/collections.py`**: Idempotent initialization and inspection of:
  - `grid_topology` (standard): substations, 33kV/11kV feeders, and distribution transformers (`asset_id`, `feeder_id`, `substation_id`, `zone_type`, `rated_kva`, `max_current_a`, `max_oil_temp_c`, `upstream_feeder_id`).
  - `grid_telemetry` (MongoDB **Time Series**): `timeField="timestamp"`, `metaField="metadata"` (`{asset_id, feeder_id, substation_id, zone_type}`), `granularity="minutes"`.
  - `risk_snapshots` (standard): unique compound index `(asset_id, window_start, window_end)` supporting idempotent `$merge` / `ReplaceOne` upserts.
  - `grid_incidents` (standard): unique `incident_id` and operational status/severity/feeder indexes.
- **`scripts/seed_topology.py`**: Deterministic seeder creating realistic substations, 33kV primary feeders, 11kV distribution feeders, and distribution transformers across `industrial`, `commercial`, and `residential` zones via idempotent `ReplaceOne(..., upsert=True)`.
- **`src/ingest/telemetry_simulator.py`**, **`src/risk/scoring.py`**, **`src/risk/aggregator.py`**, **`src/alerts/incident_manager.py`**, **`src/ui/dashboard.py`**, **`scripts/run_pipeline.py`**, **`scripts/benchmarks/benchmark_ingest_agg.py`**.

## Quick Start

### 1. Environment & Local MongoDB Replica Set
```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy .env.example .env
docker compose up -d
```

### 2. Verify Connection, Initialize Collections & List Indexes
```powershell
python -m src.db.connection --ping
python -m src.db.collections --init --list-indexes
```

### 3. Seed Multi-Zone Power Grid Topology
```powershell
python -m scripts.seed_topology --init-collections --verify-idempotency
```

### 4. Run End-to-End Pipeline & Control Room UI
```powershell
python -m scripts.run_pipeline --verify-idempotency
streamlit run src/ui/dashboard.py
```

*(Append `--in-memory` to `src.db.collections`, `scripts.seed_topology`, `scripts.run_pipeline`, or `scripts.benchmarks.benchmark_ingest_agg` to run offline without a live MongoDB server.)*

### 5. Run Test Suite
```powershell
pytest
```
