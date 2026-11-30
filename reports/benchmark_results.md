# MongoDB Query & Aggregation Benchmark Report

- **Generated (UTC)**: `2026-11-29T11:11:48.885684+00:00`
- **Database**: `grid_risk_engine`
- **Anchor Timestamp (UTC)**: `2026-11-28T16:00:00+00:00`
- **Benchmark Filters**: `feeder_id=FDR11-RES-01-01-01`, `substation_id=SUB-RES-01`
- **Iterations per Phase**: `5` (median latency reported)
- **Collection Sizes**: `grid_telemetry` = **93,790** docs, `risk_snapshots` = **741** docs, `grid_incidents` = **19** docs

## Before vs. After Index Creation (`explain('executionStats')`)

| Workload | Collection | Before Scan | After Scan | Index Used | Exec ms (B -> A) | Wall ms (B -> A) | Docs Examined (B -> A) | Keys Examined (After) | nReturned | Docs Examined Reduction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | ---: | ---: |
| **Feeder 24h time-series range lookup** (`W1_feeder_24h_lookup`) | `grid_telemetry` | `CLUSTERED_SCAN` | `IXSCAN` | `idx_telemetry_feeder_ts` | 25.00 → 23.00 | 26.80 → 24.80 | 272 → 51 | 53 | 6,458 | **81.2%** |
| **Substation 24h time-series range lookup** (`W2_substation_24h_lookup`) | `grid_telemetry` | `CLUSTERED_SCAN` | `IXSCAN` | `idx_telemetry_substation_ts` | 146.00 → 142.00 | 148.14 → 143.87 | 272 → 158 | 159 | 30,680 | **41.9%** |
| **Aggregation: peak load & events per feeder (24h)** (`W3_feeder_peak_load_agg`) | `grid_telemetry` | `CLUSTERED_SCAN` | `IXSCAN` | `idx_telemetry_substation_ts` | 39.00 → 42.00 | 41.53 → 44.11 | 272 → 158 | 159 | 7 | **41.9%** |
| **Aggregation: risk distribution across feeders (24h)** (`W4_feeder_risk_dist_agg`) | `risk_snapshots` | `COLLSCAN` | `IXSCAN` | `idx_risk_feeder_window` | 3.00 → 3.00 | 4.35 → 4.37 | 741 → 48 | 48 | 4 | **93.5%** |
| **CRITICAL risk_snapshots in last 2h sorted by risk_score** (`W5_critical_snapshots_2h`) | `risk_snapshots` | `COLLSCAN` | `IXSCAN` | `idx_risk_level_window_score` | 1.00 → 1.00 | 1.93 → 1.69 | 741 → 24 | 24 | 24 | **96.8%** |
| **CRITICAL grid_incidents in last 2h sorted by risk_score** (`W6_critical_incidents_2h`) | `grid_incidents` | `COLLSCAN` | `IXSCAN` | `idx_incidents_level_window_score` | 0.00 → 0.00 | 0.84 → 1.09 | 19 → 14 | 14 | 14 | **26.3%** |

## Detailed Execution Plan Stages

| Workload | Before Stages | After Stages | Wall Speedup |
| --- | --- | --- | ---: |
| `W1_feeder_24h_lookup` | `CLUSTERED_IXSCAN → $match → $_internalUnpackBucket → $_internalBoundedSort` | `FETCH → IXSCAN → $_internalUnpackBucket → $_internalBoundedSort` | **1.08×** |
| `W2_substation_24h_lookup` | `CLUSTERED_IXSCAN → $match → $_internalUnpackBucket → $_internalBoundedSort` | `FETCH → IXSCAN → $_internalUnpackBucket → $_internalBoundedSort` | **1.03×** |
| `W3_feeder_peak_load_agg` | `project → group → block_to_row → filter → ts_bucket_to_cellblock → scan → GROUP → UNPACK_TS_BUCKET → CLUSTERED_IXSCAN → $sort` | `project → group → block_to_row → filter → ts_bucket_to_cellblock → nlj → ixscan_generic → limit → seek → GROUP → UNPACK_TS_BUCKET → FETCH → IXSCAN → $sort` | **0.94×** |
| `W4_feeder_risk_dist_agg` | `project → group → filter → scan → GROUP → COLLSCAN → $sort` | `project → group → nlj → ixseek → limit → seek → GROUP → FETCH → IXSCAN → $sort` | **1.00×** |
| `W5_critical_snapshots_2h` | `SORT → COLLSCAN` | `FETCH → SORT → IXSCAN` | **1.14×** |
| `W6_critical_incidents_2h` | `SORT → COLLSCAN` | `FETCH → SORT → IXSCAN` | **0.77×** |

## Compound Index Definitions Applied

### `grid_telemetry`

| Index Name | Keys | Unique | Purpose |
| --- | --- | --- | --- |
| `idx_telemetry_asset_ts` | `metadata.asset_id: 1`, `timestamp: -1` | `False` | Per-asset time-series range lookups & drilldowns |
| `idx_telemetry_feeder_ts` | `metadata.feeder_id: 1`, `timestamp: -1` | `False` | 24h feeder telemetry range lookups & feeder aggregations |
| `idx_telemetry_substation_ts` | `metadata.substation_id: 1`, `timestamp: -1` | `False` | 24h substation telemetry range lookups |
| `idx_telemetry_zone_ts` | `metadata.zone_type: 1`, `timestamp: -1` | `False` | Zone-wide telemetry rollups |

### `risk_snapshots`

| Index Name | Keys | Unique | Purpose |
| --- | --- | --- | --- |
| `uq_risk_asset_window_end` | `asset_id: 1`, `window_end: 1` | `True` | Idempotent $merge join key on {asset_id, window_end} |
| `uq_risk_asset_window` | `asset_id: 1`, `window_start: 1`, `window_end: 1` | `True` | Unique window key for legacy aggregator compatibility |
| `idx_risk_level_window_score` | `risk_level: 1`, `window_end: -1`, `risk_score: -1` | `False` | CRITICAL/HIGH snapshot queries over recent windows sorted by risk_score |
| `idx_risk_window_score` | `window_end: -1`, `risk_score: -1` | `False` | Control-room risk leaderboard sorted by risk_score |
| `idx_risk_feeder_window` | `feeder_id: 1`, `window_end: -1` | `False` | Feeder-level risk distribution & trend aggregations |
| `idx_risk_substation_window` | `substation_id: 1`, `window_end: -1` | `False` | Substation-level risk rollups |
| `idx_risk_zone_tier_window` | `zone_type: 1`, `risk_tier: 1`, `window_end: -1` | `False` | Zone and risk-tier filtering |

### `grid_incidents`

| Index Name | Keys | Unique | Purpose |
| --- | --- | --- | --- |
| `uq_incidents_incident_id` | `incident_id: 1` | `True` | Idempotent incident upserts |
| `idx_incidents_level_window_score` | `risk_level: 1`, `window_end: -1`, `risk_score: -1` | `False` | Recent CRITICAL/HIGH incidents sorted by risk_score |
| `idx_incidents_status_severity` | `status: 1`, `severity: 1`, `updated_at: -1` | `False` | Active incident queue ordering |
| `idx_incidents_asset_status` | `asset_id: 1`, `status: 1` | `False` | Per-asset active incident lookups |
| `idx_incidents_feeder_status` | `feeder_id: 1`, `status: 1` | `False` | Feeder-level incident correlation |

