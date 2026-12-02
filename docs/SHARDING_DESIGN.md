# MongoDB 8.0+ Sharding Design — Grid Risk Engine

This document outlines the horizontal scaling and sharding strategy for **Grid Risk Engine** when scaling from hundreds of thousands of telemetry readings (single-node benchmark) to tens of millions of readings per day across regional power utilities.

---

## 1. Why Shard `grid_telemetry` on `metaField` (Not `timeField`)

Starting in **MongoDB 8.0**, using `timeField` (`timestamp`) alone or as a shard key prefix for Time Series collections is **deprecated**.

| Criterion | Sharding on `timeField` (`{timestamp: 1}`) — Avoid | Sharding on `metaField` (`{"metadata.substation_id": 1, "metadata.asset_id": 1}`) — Recommended |
| --- | --- | --- |
| **MongoDB 8.0+ Support** | Deprecated | Recommended best practice |
| **Write Distribution** | **Hot shard bottleneck**: all real-time SCADA/PMU telemetry arrives with monotonically increasing `timestamp`, hitting a single chunk/shard at a time. | **Balanced parallel writes**: telemetry from different substations and assets hashes/distributes concurrently across all shards. |
| **Bucket Compression** | Splits measurements for the same asset across shards over time. | Keeps an asset's Time Series buckets co-located on one shard, maximizing columnar compression. |
| **Targeted Queries** | Feeder/asset drilldowns scatter-gather across every shard. | Queries filtering by `metadata.substation_id` + `metadata.asset_id` route directly to a **single shard** (targeted query). |

---

## 2. Recommended Shard Keys

```mermaid
flowchart LR
    MONGOS["mongos Router"]
    S1[("Shard 1\n(Industrial / Sub-IND)")]
    S2[("Shard 2\n(Commercial / Sub-COM)")]
    S3[("Shard 3\n(Residential / Sub-RES)")]

    MONGOS -->|"metadata.substation_id = SUB-IND-*"| S1
    MONGOS -->|"metadata.substation_id = SUB-COM-*"| S2
    MONGOS -->|"metadata.substation_id = SUB-RES-*"| S3
```

### A. `grid_telemetry` (Time Series Collection)
- **Primary Ranged MetaField Strategy (Default — `compound_meta`)**:
  ```javascript
  { "metadata.substation_id": 1, "metadata.asset_id": 1 }
  ```
  - **Cardinality**: High (`substation_id` × `asset_id` grows linearly with utility size — thousands to millions of transformers/feeders).
  - **Query Isolation**: Control-room substation rollups (`metadata.substation_id`) and per-asset time-series charts (`metadata.substation_id` + `metadata.asset_id`) are **targeted** to one shard instead of broadcast scatter-gather.
  - **Zone Sharding Ready**: Enables MongoDB Shard Zone tagging by `metadata.substation_id` (e.g., pinning regional substations to local data centers).
- **Alternative Hashed MetaField Strategy (`hashed_asset`)**:
  ```javascript
  { "metadata.asset_id": "hashed" }
  ```
  - Ideal when individual substations have highly skewed asset counts and uniform write distribution across shards matters more than single-substation locality.

### B. `risk_snapshots` (Standard Collection)
- **Shard Key**:
  ```javascript
  { "asset_id": "hashed" }
  ```
  - Aligns with the unique `$merge` key `{asset_id, window_end}` while evenly distributing snapshot writes across shards.
  - Note: For sharded `$merge`, MongoDB requires a unique index matching the `on` fields prefixed by the shard key (or using `{asset_id: 1, window_end: 1}` ranged shard key so `uq_risk_asset_window_end` directly satisfies sharded `$merge` uniqueness constraints!). For strict sharded `$merge` compatibility, use:
    ```javascript
    { "asset_id": 1, "window_end": 1 }
    ```

### C. `grid_topology` & `grid_incidents`
- Keep **unsharded** (small metadata and active-incident collections — typically < 100k docs) so `$lookup` joins from `grid_telemetry` into `grid_topology` remain fast and avoid cross-shard join overhead.

---

## 3. Complementary Time-Series Ingestion & Query Guardrails

1. **Batch by `metaField` with Canonical Field Order**: [src/ingest/simulator.py](../src/ingest/simulator.py) (`canonicalize_telemetry_doc`, `group_batch_by_metafield`, and `BulkTelemetryLoader(group_by_meta=True)`) enforces identical `metaField` key ordering and sorts each `insert_many` / `bulk_write(..., ordered=False)` batch by `(metadata.substation_id, metadata.feeder_id, metadata.asset_id, timestamp)` so consecutive writes append into the same open Time Series bucket.
2. **Avoid `distinct()` on Time Series**: Dropdown/facet queries use `$group` over indexed `metaField` keys (`build_distinct_metadata_pipeline` / `fetch_distinct_metadata_values`) rather than `.distinct()`, which cannot leverage covered index plans on Time Series buckets.

---

## 4. Generating & Applying the Sharding Plan

Use [scripts/setup_sharding.py](../scripts/setup_sharding.py) to preview (`--dry-run`) or apply the sharding commands against a `mongos` router:

```powershell
# Inspect the MongoDB 8.0+ metaField sharding plan safely without a sharded cluster
python -m scripts.setup_sharding --dry-run

# Inspect the hashed asset_id alternative
python -m scripts.setup_sharding --strategy hashed_asset --dry-run

# Apply against a live mongos cluster (requires MONGODB_URI pointing to mongos)
python -m scripts.setup_sharding --strategy compound_meta
```
