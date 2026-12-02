# Grid Risk Engine — Big Data Performance Benchmark Report

- **Generated (UTC)**: `2026-11-30T10:10:26.643029+00:00`
- **Backend / Database**: `mongodb` / `grid_risk_engine_bench`
- **Topology Assets**: **57**
- **Final Telemetry Volume**: **500,000** documents
- **Window (UTC)**: `2026-11-24T07:57:00+00:00` → `2026-11-30T10:09:00+00:00`

## 1. Ingestion Throughput & Storage Footprint Across Record Scales

| Target Records | Inserted | Total Time (s) | End-to-End (docs/s) | Write-Only (docs/s) | Logical Size | Compressed Storage | Compression Ratio | Bytes / Record | TS Buckets |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **10,000** | 10,000 | 0.393 | **25,458.0** | 42,987.3 | 252.7 KiB | 4.0 KiB | 63.17× | 0.41 B | 57 |
| **100,000** | 100,000 | 4.425 | **22,596.6** | 39,523.8 | 1.9 MiB | 4.0 KiB | 474.78× | 0.04 B | 182 |
| **500,000** | 500,000 | 21.245 | **23,534.8** | 41,416.1 | 9.3 MiB | 6.3 MiB | 1.49× | 13.16 B | 974 |

## 2. Batch-Size Ingestion Throughput Sweep

| Batch Size | Inserted Docs | Elapsed (s) | Throughput (docs/s) |
| ---: | ---: | ---: | ---: |
| `250` | 3,420 | 0.2975 | **11,494.1** |
| `1,000` | 3,420 | 0.1914 | **17,870.7** |
| `5,000` *(best)* | 3,420 | 0.0891 | **38,398.8** |

## 3. Query & Aggregation Benchmarks: Before vs. After Secondary/Compound Indexes

Captured via MongoDB `explain('executionStats')` across `3` iterations (median latency).

| Workload | Collection | Before Scan | After Scan | Index Used | Exec ms (B → A) | Wall ms (B → A) | Docs/Buckets Examined (B → A) | nReturned | Docs Examined Reduction |
| --- | --- | --- | --- | --- | --- | --- | --- | ---: | ---: |
| **Telemetry range lookup by asset_id + timestamp** (`Q1_telemetry_asset_range`) | `grid_telemetry` | `CLUSTERED_SCAN` | `IXSCAN` | `idx_telemetry_asset_ts` | 33.00 → 25.00 | 35.42 → 26.99 | 974 → 66 | 8,772 | **93.2%** |
| **Telemetry range lookup by feeder_id + timestamp** (`Q2_telemetry_feeder_range`) | `grid_telemetry` | `CLUSTERED_SCAN` | `IXSCAN` | `idx_telemetry_feeder_ts` | 133.00 → 186.00 | 135.19 → 188.28 | 974 → 191 | 35,088 | **80.4%** |
| **Risk aggregation pipeline on grid_telemetry (zone filter)** (`A1_risk_aggregator_zone`) | `grid_telemetry` | `CLUSTERED_SCAN` | `IXSCAN` | `idx_telemetry_zone_ts` | 768.00 → 738.00 | 771.73 → 740.77 | 974 → 632 | 19 | **35.1%** |
| **Top-10 risk_snapshots leaderboard sorted by risk_score** (`Q3_risk_leaderboard_top10`) | `risk_snapshots` | `COLLSCAN` | `IXSCAN` | `idx_risk_window_score` | 0.00 → 0.00 | 1.42 → 0.98 | 342 → 10 | 10 | **97.1%** |
| **HIGH/CRITICAL risk_snapshots filtered by zone_type & window** (`Q4_risk_zone_tier_filter`) | `risk_snapshots` | `COLLSCAN` | `IXSCAN` | `idx_risk_zone_tier_window` | 0.00 → 1.00 | 1.22 → 2.27 | 342 → 70 | 70 | **79.5%** |

### Winning Plan Stages Comparison

| Workload | Before Stages | After Stages | Wall Speedup |
| --- | --- | --- | ---: |
| `Q1_telemetry_asset_range` | `CLUSTERED_IXSCAN → $match → $_internalUnpackBucket → $_internalBoundedSort` | `FETCH → IXSCAN → $_internalUnpackBucket → $_internalBoundedSort` | **1.31×** |
| `Q2_telemetry_feeder_range` | `CLUSTERED_IXSCAN → $match → $_internalUnpackBucket → $_internalBoundedSort` | `FETCH → IXSCAN → $_internalUnpackBucket → $_internalBoundedSort` | **0.72×** |
| `A1_risk_aggregator_zone` | `project → block_to_row → filter → ts_bucket_to_cellblock → scan → UNPACK_TS_BUCKET → CLUSTERED_IXSCAN → $group → $lookup → $addFields → $project` | `project → block_to_row → filter → ts_bucket_to_cellblock → nlj → ixscan_generic → limit → seek → UNPACK_TS_BUCKET → FETCH → IXSCAN → $group → $lookup → $addFields → $project` | **1.04×** |
| `Q3_risk_leaderboard_top10` | `SORT → COLLSCAN` | `LIMIT → FETCH → IXSCAN` | **1.45×** |
| `Q4_risk_zone_tier_filter` | `SORT → COLLSCAN` | `FETCH → SORT_MERGE → IXSCAN` | **0.54×** |

## 4. Risk Aggregation & Idempotent `$merge` Performance

| Metric | Value |
| --- | --- |
| Execution Mode | `merge` |
| Snapshots Written | **57** |
| First Run Latency | **2285.89 ms** |
| Idempotent Re-Run Latency | **2131.13 ms** |
| Idempotent Count Match | `True` |

## 5. Final Storage Footprint (`dbStats` & `collStats`)

| Scope | Documents / Objects | Logical Data Size | Compressed Storage Size | Index Size | Total Size |
| --- | ---: | ---: | ---: | ---: | ---: |
| Database (`grid_risk_engine_bench`) | 1,374 | 9.6 MiB | 6.4 MiB | 524.0 KiB | 6.9 MiB |
| `grid_telemetry` (Time Series) | 500,000 | 9.3 MiB | 6.3 MiB | 164.0 KiB | 6.4 MiB |
| `risk_snapshots` | 342 | 265.9 KiB | 72.0 KiB | 180.0 KiB | 252.0 KiB |

