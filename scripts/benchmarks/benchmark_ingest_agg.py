"""Reproducible Big Data ingestion, storage, and before/after index benchmark suite.

Measures:
1. Ingestion throughput (docs/sec) across batch sizes and configurable record counts
   (e.g., 10k, 100k, 500k+) using unordered bulk writes into ``grid_telemetry``.
2. Storage footprint via ``collStats`` (``grid_telemetry`` Time Series buckets +
   ``risk_snapshots``) and ``dbStats``.
3. Representative query & aggregation benchmarks *before* and *after* secondary/compound
   index creation on ``grid_telemetry`` and ``risk_snapshots``, capturing MongoDB
   ``explain("executionStats")`` (``executionTimeMillis``, ``totalDocsExamined``,
   ``totalKeysExamined``, ``nReturned``, winning plan stages, and index names).
4. Structured Markdown (``reports/benchmark_report.md``) and optional JSON output.
"""

from __future__ import annotations

import argparse
import json
import statistics
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from scripts.seed_topology import generate_hierarchical_topology, seed_topology
from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.connection import (
    close_mongo_client,
    get_mongo_client,
    get_risk_snapshots_collection,
    get_telemetry_collection,
)
from src.db.indexes import create_indexes, drop_custom_indexes
from src.ingest.simulator import (
    BulkTelemetryLoader,
    GridTelemetrySimulator,
    generate_telemetry_readings,
    ingest_telemetry_batches,
    resolve_simulation_window,
)
from src.logging_utils import configure_logging, get_logger
from src.risk.pipeline_builder import build_risk_aggregation_pipeline
from src.risk.risk_runner import run_risk_aggregation

logger = get_logger(__name__)

_COLLSTATS_KEYS: tuple[str, ...] = (
    "ns",
    "count",
    "size",
    "avgObjSize",
    "storageSize",
    "freeStorageSize",
    "totalIndexSize",
    "totalSize",
    "nindexes",
    "indexSizes",
)


def _is_mongomock(db: Any) -> bool:
    return type(db).__module__.startswith("mongomock")


def _plain_num(value: Any) -> Any:
    if isinstance(value, (int, float, str, bool)) or value is None:
        return value
    if isinstance(value, dict):
        return {k: _plain_num(v) for k, v in value.items()}
    try:
        return int(value)
    except (TypeError, ValueError):
        return str(value)


def _human_bytes(value: Any) -> str:
    if not isinstance(value, (int, float)):
        return "n/a"
    size = float(value)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(size) < 1024.0 or unit == "TiB":
            return f"{size:,.1f} {unit}" if unit != "B" else f"{int(size):,} B"
        size /= 1024.0
    return f"{size:,.1f} TiB"


def collect_storage_metrics(
    db: Any,
    collection_name: str,
    document_count: int,
) -> dict[str, Any]:
    """Run ``collStats`` and extract storage + Time Series bucket metrics."""
    try:
        raw = db.command("collStats", collection_name)
    except Exception as exc:
        logger.warning("collStats unavailable", extra={"collection": collection_name, "reason": str(exc)})
        return {"available": False, "reason": f"{type(exc).__name__}: {exc}"}

    metrics: dict[str, Any] = {"available": True}
    for key in _COLLSTATS_KEYS:
        if key in raw:
            metrics[key] = _plain_num(raw[key])
    timeseries = raw.get("timeseries")
    if isinstance(timeseries, dict):
        metrics["timeseries"] = {
            k: _plain_num(v)
            for k, v in timeseries.items()
            if isinstance(_plain_num(v), (int, float, str, bool))
        }

    size = metrics.get("size")
    storage = metrics.get("storageSize")
    total = metrics.get("totalSize")
    metrics["document_count"] = document_count
    if isinstance(size, (int, float)) and isinstance(storage, (int, float)) and storage > 0:
        metrics["compression_ratio"] = round(size / storage, 2)
    if isinstance(storage, (int, float)) and document_count > 0:
        metrics["storage_bytes_per_record"] = round(storage / document_count, 2)
    if isinstance(total, (int, float)) and document_count > 0:
        metrics["total_bytes_per_record"] = round(total / document_count, 2)
    return metrics


def _collect_plan_nodes(node: Any, stages: list[str], index_names: list[str]) -> None:
    if isinstance(node, dict):
        stage = node.get("stage")
        if isinstance(stage, str) and stage not in stages:
            stages.append(stage)
        idx_name = node.get("indexName")
        if isinstance(idx_name, str) and idx_name not in index_names:
            index_names.append(idx_name)
        for key in ("inputStage", "queryPlan", "winningPlan", "executionStages", "outerStage", "innerStage"):
            if key in node:
                _collect_plan_nodes(node[key], stages, index_names)
        for key in ("inputStages", "shards"):
            val = node.get(key)
            if isinstance(val, list):
                for child in val:
                    _collect_plan_nodes(child, stages, index_names)
            elif isinstance(val, dict):
                for child in val.values():
                    _collect_plan_nodes(child, stages, index_names)
    elif isinstance(node, list):
        for item in node:
            _collect_plan_nodes(item, stages, index_names)


def extract_explain_stats(explain_doc: dict[str, Any], wall_ms: float = 0.0) -> dict[str, Any]:
    """Extract normalized executionStats from a MongoDB find or aggregate explain document."""
    stages: list[str] = []
    index_names: list[str] = []
    exec_stats: dict[str, Any] = {}
    final_n_returned: int | None = None
    total_exec_ms: float | None = None

    if "executionStats" in explain_doc and isinstance(explain_doc["executionStats"], dict):
        exec_stats = explain_doc["executionStats"]
        _collect_plan_nodes(exec_stats.get("executionStages"), stages, index_names)
        if not stages:
            _collect_plan_nodes(explain_doc.get("queryPlanner"), stages, index_names)
        final_n_returned = int(exec_stats.get("nReturned", 0))
        total_exec_ms = float(exec_stats.get("executionTimeMillis", 0))
    elif "stages" in explain_doc and isinstance(explain_doc["stages"], list):
        sum_stage_ms = 0.0
        for st in explain_doc["stages"]:
            if not isinstance(st, dict):
                continue
            if "$cursor" in st and isinstance(st["$cursor"], dict):
                cursor_doc = st["$cursor"]
                c_stats = cursor_doc.get("executionStats", {})
                if isinstance(c_stats, dict):
                    exec_stats = c_stats
                    _collect_plan_nodes(c_stats.get("executionStages"), stages, index_names)
                _collect_plan_nodes(cursor_doc.get("queryPlanner"), stages, index_names)
            else:
                for k in st.keys():
                    if k.startswith("$") and k not in stages:
                        stages.append(k)
            if "executionTimeMillisEstimate" in st:
                sum_stage_ms = max(sum_stage_ms, float(st["executionTimeMillisEstimate"]))
            if "nReturned" in st:
                final_n_returned = int(st["nReturned"])
        total_exec_ms = (
            max(float(exec_stats.get("executionTimeMillis", 0)), sum_stage_ms)
            if exec_stats
            else sum_stage_ms
        )

    if any(s in {"IXSCAN", "COUNT_SCAN", "EXPRESS_IXSCAN"} for s in stages):
        scan_type = "IXSCAN"
    elif "CLUSTERED_IXSCAN" in stages:
        scan_type = "CLUSTERED_SCAN"
    elif "COLLSCAN" in stages:
        scan_type = "COLLSCAN"
    else:
        scan_type = stages[0] if stages else "UNKNOWN"

    return {
        "executionTimeMillis": round(total_exec_ms if total_exec_ms is not None else wall_ms, 2),
        "wallTimeMillis": round(wall_ms, 2),
        "totalDocsExamined": int(exec_stats.get("totalDocsExamined", 0)),
        "totalKeysExamined": int(exec_stats.get("totalKeysExamined", 0)),
        "nReturned": int(
            final_n_returned if final_n_returned is not None else exec_stats.get("nReturned", 0)
        ),
        "scanType": scan_type,
        "stages": stages,
        "indexNames": index_names,
    }


def build_query_workloads(
    settings: GridSettings,
    *,
    anchor_time: datetime,
    feeder_id: str,
    substation_id: str,
) -> list[dict[str, Any]]:
    """Build representative 24h/2h query & aggregation workloads across grid collections."""
    t_24h = anchor_time - timedelta(hours=24)
    t_2h = anchor_time - timedelta(hours=2)
    return [
        {
            "id": "W1_feeder_24h_lookup",
            "title": "Feeder 24h time-series range lookup",
            "collection": settings.telemetry_collection,
            "kind": "find",
            "filter": {"metadata.feeder_id": feeder_id, "timestamp": {"$gte": t_24h, "$lte": anchor_time}},
            "sort": {"timestamp": -1},
        },
        {
            "id": "W2_substation_24h_lookup",
            "title": "Substation 24h time-series range lookup",
            "collection": settings.telemetry_collection,
            "kind": "find",
            "filter": {"metadata.substation_id": substation_id, "timestamp": {"$gte": t_24h, "$lte": anchor_time}},
            "sort": {"timestamp": -1},
        },
        {
            "id": "W3_feeder_peak_load_agg",
            "title": "Aggregation: peak load & events per feeder (24h)",
            "collection": settings.telemetry_collection,
            "kind": "aggregate",
            "pipeline": [
                {"$match": {"metadata.substation_id": substation_id, "timestamp": {"$gte": t_24h, "$lte": anchor_time}}},
                {
                    "$group": {
                        "_id": "$metadata.feeder_id",
                        "zone_type": {"$first": "$metadata.zone_type"},
                        "samples": {"$sum": 1},
                        "peak_power_kw": {"$max": "$active_power_kw"},
                        "avg_power_kw": {"$avg": "$active_power_kw"},
                        "peak_current_a": {"$max": "$current_a"},
                        "trip_events": {"$sum": {"$cond": [{"$eq": ["$event_flag", "BREAKER_TRIP"]}, 1, 0]}},
                    }
                },
                {"$sort": {"peak_power_kw": -1}},
            ],
        },
        {
            "id": "W4_feeder_risk_dist_agg",
            "title": "Aggregation: risk distribution across feeders (24h)",
            "collection": settings.risk_collection,
            "kind": "aggregate",
            "pipeline": [
                {"$match": {"feeder_id": feeder_id, "window_end": {"$gte": t_24h, "$lte": anchor_time}}},
                {
                    "$group": {
                        "_id": {"feeder_id": "$feeder_id", "risk_level": "$risk_level"},
                        "snapshot_count": {"$sum": 1},
                        "max_risk_score": {"$max": "$risk_score"},
                        "avg_risk_score": {"$avg": "$risk_score"},
                    }
                },
                {"$sort": {"max_risk_score": -1}},
            ],
        },
        {
            "id": "W5_critical_snapshots_2h",
            "title": "CRITICAL risk_snapshots in last 2h sorted by risk_score",
            "collection": settings.risk_collection,
            "kind": "find",
            "filter": {"risk_level": "CRITICAL", "window_end": {"$gte": t_2h, "$lte": anchor_time}},
            "sort": {"risk_score": -1},
        },
        {
            "id": "W6_critical_incidents_2h",
            "title": "CRITICAL grid_incidents in last 2h sorted by risk_score",
            "collection": settings.incidents_collection,
            "kind": "find",
            "filter": {"risk_level": "CRITICAL", "window_end": {"$gte": t_2h, "$lte": anchor_time}},
            "sort": {"risk_score": -1},
        },
    ]


def render_console_comparison_table(comparisons: list[dict[str, Any]]) -> str:
    """Format a compact console before-vs-after explain('executionStats') table."""
    lines = [
        "=" * 106,
        f" {'WORKLOAD':<28} {'BEFORE':<14} {'AFTER':<8} {'EXEC ms (B->A)':>16} {'DOCS (B->A)':>16} {'REDUCTION':>10}",
        "-" * 106,
    ]
    for c in comparisons:
        b, a = c["before"], c["after"]
        lines.append(
            f" {c['id']:<28} {b['scanType']:<14} {a['scanType']:<8} "
            f"{b['executionTimeMillis']:6.1f} -> {a['executionTimeMillis']:<6.1f} "
            f"{b['totalDocsExamined']:7,d} -> {a['totalDocsExamined']:<7,d} "
            f"{c['docs_examined_reduction_pct']:8.1f}%"
        )
    lines.append("=" * 106)
    return "\n".join(lines)


def collect_db_and_collection_stats(
    db: Any,
    settings: GridSettings,
) -> dict[str, Any]:
    """Collect dbStats and collStats for grid_telemetry and risk_snapshots."""
    telem_count = get_telemetry_collection(db, settings).count_documents({})
    risk_count = get_risk_snapshots_collection(db, settings).count_documents({})

    telem_stats = collect_storage_metrics(db, settings.telemetry_collection, telem_count)
    risk_stats = collect_storage_metrics(db, settings.risk_collection, risk_count)

    db_stats: dict[str, Any]
    try:
        raw_db = db.command("dbStats")
        db_stats = {
            "available": True,
            "db": raw_db.get("db", settings.mongodb_db),
            "collections": _plain_num(raw_db.get("collections", 0)),
            "objects": _plain_num(raw_db.get("objects", 0)),
            "dataSize": _plain_num(raw_db.get("dataSize", 0)),
            "storageSize": _plain_num(raw_db.get("storageSize", 0)),
            "indexSize": _plain_num(raw_db.get("indexSize", 0)),
            "totalSize": _plain_num(raw_db.get("totalSize", 0)),
        }
    except Exception as exc:
        logger.debug("dbStats unavailable on backend", extra={"reason": str(exc)})
        db_stats = {"available": False, "reason": f"{type(exc).__name__}: {exc}"}

    return {
        "db_stats": db_stats,
        "grid_telemetry": telem_stats,
        "risk_snapshots": risk_stats,
    }


def _explain_workload(
    db: Any,
    workload: dict[str, Any],
    iterations: int = 3,
) -> dict[str, Any]:
    """Run explain('executionStats') over N iterations and return median latency + plan stats."""
    runs: list[dict[str, Any]] = []
    for _ in range(max(1, iterations)):
        t0 = time.perf_counter()
        if workload["kind"] == "find":
            cmd: dict[str, Any] = {
                "find": workload["collection"],
                "filter": workload["filter"],
            }
            if workload.get("sort"):
                cmd["sort"] = workload["sort"]
            if workload.get("limit"):
                cmd["limit"] = workload["limit"]
        else:
            cmd = {
                "aggregate": workload["collection"],
                "pipeline": workload["pipeline"],
                "cursor": {},
            }
        explain_doc = db.command({"explain": cmd, "verbosity": "executionStats"})
        wall_ms = (time.perf_counter() - t0) * 1000.0
        runs.append(extract_explain_stats(explain_doc, wall_ms=wall_ms))

    rep = runs[-1]
    return {
        "executionTimeMillis": round(statistics.median(r["executionTimeMillis"] for r in runs), 2),
        "wallTimeMillis": round(statistics.median(r["wallTimeMillis"] for r in runs), 2),
        "totalDocsExamined": rep["totalDocsExamined"],
        "totalKeysExamined": rep["totalKeysExamined"],
        "nReturned": rep["nReturned"],
        "scanType": rep["scanType"],
        "stages": rep["stages"],
        "indexNames": rep["indexNames"],
        "iterations": len(runs),
    }


def _build_index_workloads(
    settings: GridSettings,
    *,
    window_start: datetime,
    window_end: datetime,
    sample_asset_id: str,
    sample_feeder_id: str,
    sample_zone: str = "residential",
) -> list[dict[str, Any]]:
    return [
        {
            "id": "Q1_telemetry_asset_range",
            "title": "Telemetry range lookup by asset_id + timestamp",
            "collection": settings.telemetry_collection,
            "kind": "find",
            "filter": {
                "metadata.asset_id": sample_asset_id,
                "timestamp": {"$gte": window_start, "$lte": window_end},
            },
            "sort": {"timestamp": -1},
        },
        {
            "id": "Q2_telemetry_feeder_range",
            "title": "Telemetry range lookup by feeder_id + timestamp",
            "collection": settings.telemetry_collection,
            "kind": "find",
            "filter": {
                "metadata.feeder_id": sample_feeder_id,
                "timestamp": {"$gte": window_start, "$lte": window_end},
            },
            "sort": {"timestamp": -1},
        },
        {
            "id": "A1_risk_aggregator_zone",
            "title": "Risk aggregation pipeline on grid_telemetry (zone filter)",
            "collection": settings.telemetry_collection,
            "kind": "aggregate",
            "pipeline": build_risk_aggregation_pipeline(
                window_start=window_start,
                window_end=window_end,
                settings=settings,
                zone_type=sample_zone,
                include_merge=False,
            ),
        },
        {
            "id": "Q3_risk_leaderboard_top10",
            "title": "Top-10 risk_snapshots leaderboard sorted by risk_score",
            "collection": settings.risk_collection,
            "kind": "find",
            "filter": {"window_end": window_end},
            "sort": {"risk_score": -1},
            "limit": 10,
        },
        {
            "id": "Q4_risk_zone_tier_filter",
            "title": "HIGH/CRITICAL risk_snapshots filtered by zone_type & window",
            "collection": settings.risk_collection,
            "kind": "find",
            "filter": {
                "zone_type": sample_zone,
                "risk_tier": {"$in": ["HIGH", "CRITICAL"]},
                "window_end": {"$gte": window_start, "$lte": window_end},
            },
            "sort": {"window_end": -1},
        },
    ]


def benchmark_before_after_indexes(
    db: Any,
    settings: GridSettings,
    *,
    window_start: datetime,
    window_end: datetime,
    sample_asset_id: str,
    sample_feeder_id: str,
    iterations: int = 3,
) -> dict[str, Any]:
    """Run query & aggregation explain('executionStats') before and after index creation."""
    if _is_mongomock(db):
        return {
            "available": False,
            "reason": "mongomock does not support db.command('explain')",
            "comparisons": [],
        }

    workloads = _build_index_workloads(
        settings,
        window_start=window_start,
        window_end=window_end,
        sample_asset_id=sample_asset_id,
        sample_feeder_id=sample_feeder_id,
    )
    target_colls = [settings.telemetry_collection, settings.risk_collection]
    before_map: dict[str, dict[str, Any]] = {}
    after_map: dict[str, dict[str, Any]] = {}

    try:
        dropped = drop_custom_indexes(db, settings, collections=target_colls, include_unique=True)
        for wl in workloads:
            before_map[wl["id"]] = _explain_workload(db, wl, iterations=iterations)

        created = create_indexes(db, settings, collections=target_colls)
        for wl in workloads:
            after_map[wl["id"]] = _explain_workload(db, wl, iterations=iterations)
    finally:
        create_indexes(db, settings)

    comparisons: list[dict[str, Any]] = []
    for wl in workloads:
        wid = wl["id"]
        b, a = before_map[wid], after_map[wid]
        reduction_pct = (
            round((1.0 - (a["totalDocsExamined"] / b["totalDocsExamined"])) * 100.0, 1)
            if b["totalDocsExamined"] > 0
            else 0.0
        )
        speedup_x = (
            round(b["wallTimeMillis"] / a["wallTimeMillis"], 2)
            if a["wallTimeMillis"] > 0
            else 1.0
        )
        comparisons.append(
            {
                "id": wid,
                "title": wl["title"],
                "collection": wl["collection"],
                "kind": wl["kind"],
                "before": b,
                "after": a,
                "docs_examined_reduction_pct": reduction_pct,
                "wall_speedup_x": speedup_x,
            }
        )

    return {
        "available": True,
        "dropped_indexes": dropped,
        "created_indexes": created,
        "iterations": iterations,
        "comparisons": comparisons,
    }


def benchmark_scale_tiers(
    db: Any,
    settings: GridSettings,
    assets: list[Any],
    *,
    record_counts: list[int],
    batch_size: int = 5000,
    interval_seconds: int = 60,
    scenario: str = "evening_peak_heatwave",
    end_time: datetime | None = None,
    seed: int = 42,
) -> list[dict[str, Any]]:
    """Benchmark ingestion throughput & collStats/dbStats across multiple record count scales."""
    tiers: list[dict[str, Any]] = []
    anchor_end = (end_time or datetime(2026, 11, 28, 16, 0, tzinfo=timezone.utc)).astimezone(timezone.utc)

    for target_records in record_counts:
        # Cleanly recreate grid_telemetry before each scale tier for accurate storage measurement
        try:
            db.drop_collection(settings.telemetry_collection)
        except Exception:
            get_telemetry_collection(db, settings).delete_many({})
        initialize_collections(db, settings)

        simulator = GridTelemetrySimulator(
            assets,
            scenario=scenario,
            interval_sec=interval_seconds,
            nominal_frequency_hz=settings.nominal_frequency_hz,
            seed=seed,
        )
        window = resolve_simulation_window(
            n_assets=simulator.asset_count,
            records=target_records,
            days=max(1.0, (target_records / max(1, simulator.asset_count)) * interval_seconds / 86_400.0),
            interval_sec=interval_seconds,
            end_time=anchor_end,
        )
        loader = BulkTelemetryLoader(
            get_telemetry_collection(db, settings),
            batch_size=batch_size,
            progress_every_batches=50,
        )
        stats = loader.ingest(simulator.iter_records(window.start, window.steps, max_records=window.records))
        stats_dict = stats.as_dict()
        storage = collect_db_and_collection_stats(db, settings)

        tiers.append(
            {
                "target_records": target_records,
                "inserted_docs": stats.inserted,
                "failed_docs": stats.failed,
                "batch_size": batch_size,
                "window_start": window.start.isoformat(),
                "window_end": window.end.isoformat(),
                "generation_seconds": stats_dict["generation_seconds"],
                "write_seconds": stats_dict["write_seconds"],
                "elapsed_seconds": stats_dict["elapsed_seconds"],
                "docs_per_second": stats_dict["records_per_second"],
                "write_docs_per_second": stats_dict["write_records_per_second"],
                "storage": storage,
            }
        )
        logger.info(
            "Scale tier benchmark finished",
            extra={
                "target_records": target_records,
                "docs_per_second": stats_dict["records_per_second"],
                "elapsed_seconds": stats_dict["elapsed_seconds"],
            },
        )
    return tiers


def run_benchmark(
    db: Any,
    settings: GridSettings,
    *,
    substations_per_zone: int = 1,
    duration_minutes: int = 30,
    interval_seconds: int = 30,
    batch_sizes: list[int] | None = None,
    record_counts: list[int] | None = None,
    include_before_after_indexes: bool = True,
    explain_iterations: int = 3,
    seed: int = 42,
) -> dict[str, Any]:
    """Benchmark ingestion throughput, storage footprint, risk aggregation, and before/after indexes."""
    sizes = batch_sizes or [250, 1000, 5000]
    end_time = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    start_time = end_time - timedelta(minutes=duration_minutes)

    initialize_collections(db, settings)
    assets = generate_hierarchical_topology(
        substations_per_zone=substations_per_zone,
        seed=seed,
        as_of=end_time,
    )
    seed_topology(db, assets, settings)

    t_gen0 = time.perf_counter()
    materialized = list(
        generate_telemetry_readings(
            assets=assets,
            duration_minutes=duration_minutes,
            interval_seconds=interval_seconds,
            end_time=end_time,
            fault_profile="mixed_stress",
            nominal_frequency_hz=settings.nominal_frequency_hz,
            seed=seed,
        )
    )
    gen_elapsed = max(time.perf_counter() - t_gen0, 1e-6)

    telem_coll = get_telemetry_collection(db, settings)
    batch_results: list[dict[str, Any]] = []
    for batch_size in sizes:
        telem_coll.delete_many({})
        stats = ingest_telemetry_batches(
            db=db,
            readings=iter(materialized),
            batch_size=batch_size,
            settings=settings,
        )
        batch_results.append(
            {
                "batch_size": batch_size,
                "inserted_docs": stats["inserted_docs"],
                "elapsed_seconds": stats["elapsed_seconds"],
                "docs_per_second": stats["docs_per_second"],
            }
        )

    # Optional multi-scale ingestion + storage sweep (e.g. 10k, 100k, 500k)
    scale_tiers: list[dict[str, Any]] = []
    if record_counts:
        scale_tiers = benchmark_scale_tiers(
            db=db,
            settings=settings,
            assets=assets,
            record_counts=record_counts,
            batch_size=max(sizes),
            interval_seconds=60,
            end_time=end_time,
            seed=seed,
        )
        # Align aggregation window to the final scale tier's time span
        last_tier = scale_tiers[-1]
        start_time = datetime.fromisoformat(last_tier["window_start"])
        end_time = datetime.fromisoformat(last_tier["window_end"])

    # Populate multiple snapshot windows so risk_snapshots index selectivity is measurable
    risk_coll = get_risk_snapshots_collection(db, settings)
    risk_coll.delete_many({})
    span_minutes = max(1, int((end_time - start_time).total_seconds() // 60))
    sub_windows = 6 if span_minutes >= 60 else 1
    if sub_windows > 1:
        step_min = max(1, span_minutes // sub_windows)
        for idx in range(sub_windows - 1):
            w_s = start_time + timedelta(minutes=idx * step_min)
            w_e = min(end_time, w_s + timedelta(minutes=step_min))
            if w_s < w_e:
                run_risk_aggregation(db=db, window_start=w_s, window_end=w_e, settings=settings, mode="auto")

    t_agg1 = time.perf_counter()
    agg_first = run_risk_aggregation(
        db=db,
        window_start=start_time,
        window_end=end_time,
        settings=settings,
        mode="auto",
    )
    agg_first_ms = round((time.perf_counter() - t_agg1) * 1000.0, 2)

    t_agg2 = time.perf_counter()
    agg_second = run_risk_aggregation(
        db=db,
        window_start=start_time,
        window_end=end_time,
        settings=settings,
        mode="auto",
    )
    agg_second_ms = round((time.perf_counter() - t_agg2) * 1000.0, 2)

    # Pick deterministic residential transformer/feeder for before/after index benchmark
    sample_tx = next(
        (a for a in assets if a.zone_type.value == "residential" and a.asset_type.value == "transformer"),
        assets[0],
    )
    index_benchmarks: dict[str, Any] = {"available": False, "comparisons": []}
    if include_before_after_indexes:
        index_benchmarks = benchmark_before_after_indexes(
            db=db,
            settings=settings,
            window_start=start_time,
            window_end=end_time,
            sample_asset_id=sample_tx.asset_id,
            sample_feeder_id=sample_tx.feeder_id,
            iterations=explain_iterations,
        )

    storage_summary = collect_db_and_collection_stats(db, settings)
    best_batch = max(batch_results, key=lambda r: r["docs_per_second"])

    report: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "backend": "mongomock" if _is_mongomock(db) else "mongodb",
        "database": db.name,
        "total_assets": len(assets),
        "total_telemetry_docs": (
            scale_tiers[-1]["inserted_docs"] if scale_tiers else len(materialized)
        ),
        "window_start": start_time.isoformat(),
        "window_end": end_time.isoformat(),
        "generation_seconds": round(gen_elapsed, 4),
        "generation_docs_per_second": round(len(materialized) / gen_elapsed, 1),
        "ingestion_by_batch_size": batch_results,
        "best_batch_size": best_batch["batch_size"],
        "peak_ingest_docs_per_second": best_batch["docs_per_second"],
        "scale_tiers": scale_tiers,
        "risk_aggregation": {
            "mode": agg_first["mode"],
            "snapshots_written": agg_first["snapshots_written"],
            "first_run_ms": agg_first_ms,
            "idempotent_rerun_ms": agg_second_ms,
            "idempotent_count_match": (
                agg_first["snapshots_written"] == agg_second["snapshots_written"]
            ),
        },
        "index_benchmarks": index_benchmarks,
        "storage": storage_summary,
    }
    logger.info("Benchmark completed", extra={"peak_ingest_dps": report["peak_ingest_docs_per_second"]})
    return report


# --------------------------------------------------------------------------------------
# Markdown & JSON Report Generation
# --------------------------------------------------------------------------------------


def render_benchmark_markdown_report(report: dict[str, Any]) -> str:
    """Render a structured Big Data performance evidence report in Markdown."""
    agg = report["risk_aggregation"]
    lines = [
        "# Grid Risk Engine — Big Data Performance Benchmark Report",
        "",
        f"- **Generated (UTC)**: `{report.get('generated_at', '')}`",
        f"- **Backend / Database**: `{report['backend']}` / `{report.get('database', 'grid_risk_engine_bench')}`",
        f"- **Topology Assets**: **{report['total_assets']:,}**",
        f"- **Final Telemetry Volume**: **{report['total_telemetry_docs']:,}** documents",
        f"- **Window (UTC)**: `{report.get('window_start', '')}` → `{report.get('window_end', '')}`",
        "",
    ]

    # Section 1: Scale-Tier Ingestion & Storage
    scale_tiers = report.get("scale_tiers") or []
    if scale_tiers:
        lines.extend(
            [
                "## 1. Ingestion Throughput & Storage Footprint Across Record Scales",
                "",
                "| Target Records | Inserted | Total Time (s) | End-to-End (docs/s) | Write-Only (docs/s) | Logical Size | Compressed Storage | Compression Ratio | Bytes / Record | TS Buckets |",
                "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
            ]
        )
        for tier in scale_tiers:
            t_store = (tier.get("storage") or {}).get("grid_telemetry") or {}
            ts_meta = t_store.get("timeseries") or {}
            logical = _human_bytes(t_store.get("size")) if t_store.get("available") else "n/a"
            compressed = _human_bytes(t_store.get("storageSize")) if t_store.get("available") else "n/a"
            ratio = (
                f"{t_store['compression_ratio']:.2f}×"
                if isinstance(t_store.get("compression_ratio"), (int, float))
                else "n/a"
            )
            bpr = (
                f"{t_store['storage_bytes_per_record']:.2f} B"
                if isinstance(t_store.get("storage_bytes_per_record"), (int, float))
                else "n/a"
            )
            buckets = f"{ts_meta['bucketCount']:,}" if "bucketCount" in ts_meta else "n/a"
            lines.append(
                f"| **{tier['target_records']:,}** | {tier['inserted_docs']:,} | "
                f"{tier['elapsed_seconds']:.3f} | **{tier['docs_per_second']:,.1f}** | "
                f"{tier['write_docs_per_second']:,.1f} | {logical} | {compressed} | "
                f"{ratio} | {bpr} | {buckets} |"
            )
        lines.append("")

    # Section 2: Batch-Size Ingestion Sweep
    lines.extend(
        [
            "## 2. Batch-Size Ingestion Throughput Sweep",
            "",
            "| Batch Size | Inserted Docs | Elapsed (s) | Throughput (docs/s) |",
            "| ---: | ---: | ---: | ---: |",
        ]
    )
    for row in report.get("ingestion_by_batch_size", []):
        marker = " *(best)*" if row["batch_size"] == report.get("best_batch_size") else ""
        lines.append(
            f"| `{row['batch_size']:,}`{marker} | {row['inserted_docs']:,} | "
            f"{row['elapsed_seconds']:.4f} | **{row['docs_per_second']:,.1f}** |"
        )
    lines.append("")

    # Section 3: Before vs. After Secondary/Compound Index Benchmarks
    idx_bench = report.get("index_benchmarks") or {}
    lines.append("## 3. Query & Aggregation Benchmarks: Before vs. After Secondary/Compound Indexes")
    lines.append("")
    if not idx_bench.get("available"):
        lines.append(f"> `explain('executionStats')` unavailable: `{idx_bench.get('reason', 'skipped')}`")
        lines.append("")
    else:
        lines.extend(
            [
                f"Captured via MongoDB `explain('executionStats')` across `{idx_bench.get('iterations', 3)}` iterations (median latency).",
                "",
                "| Workload | Collection | Before Scan | After Scan | Index Used | Exec ms (B → A) | Wall ms (B → A) | Docs/Buckets Examined (B → A) | nReturned | Docs Examined Reduction |",
                "| --- | --- | --- | --- | --- | --- | --- | --- | ---: | ---: |",
            ]
        )
        for c in idx_bench.get("comparisons", []):
            b, a = c["before"], c["after"]
            idx_used = ", ".join(f"`{n}`" for n in a.get("indexNames", [])) or "—"
            lines.append(
                f"| **{c['title']}** (`{c['id']}`) | `{c['collection']}` | `{b['scanType']}` | `{a['scanType']}` | "
                f"{idx_used} | {b['executionTimeMillis']:.2f} → {a['executionTimeMillis']:.2f} | "
                f"{b['wallTimeMillis']:.2f} → {a['wallTimeMillis']:.2f} | "
                f"{b['totalDocsExamined']:,} → {a['totalDocsExamined']:,} | "
                f"{a['nReturned']:,} | **{c['docs_examined_reduction_pct']:.1f}%** |"
            )
        lines.extend(
            [
                "",
                "### Winning Plan Stages Comparison",
                "",
                "| Workload | Before Stages | After Stages | Wall Speedup |",
                "| --- | --- | --- | ---: |",
            ]
        )
        for c in idx_bench.get("comparisons", []):
            b_st = " → ".join(c["before"].get("stages", [])) or "—"
            a_st = " → ".join(c["after"].get("stages", [])) or "—"
            lines.append(f"| `{c['id']}` | `{b_st}` | `{a_st}` | **{c['wall_speedup_x']:.2f}×** |")
        lines.append("")

    # Section 4: Risk Aggregation & Idempotency
    lines.extend(
        [
            "## 4. Risk Aggregation & Idempotent `$merge` Performance",
            "",
            "| Metric | Value |",
            "| --- | --- |",
            f"| Execution Mode | `{agg['mode']}` |",
            f"| Snapshots Written | **{agg['snapshots_written']:,}** |",
            f"| First Run Latency | **{agg['first_run_ms']:.2f} ms** |",
            f"| Idempotent Re-Run Latency | **{agg['idempotent_rerun_ms']:.2f} ms** |",
            f"| Idempotent Count Match | `{agg['idempotent_count_match']}` |",
            "",
        ]
    )

    # Section 5: Storage Stats (dbStats & collStats)
    storage = report.get("storage") or {}
    db_st = storage.get("db_stats") or {}
    telem_st = storage.get("grid_telemetry") or {}
    risk_st = storage.get("risk_snapshots") or {}
    lines.extend(["## 5. Final Storage Footprint (`dbStats` & `collStats`)", ""])
    if db_st.get("available") or telem_st.get("available"):
        lines.extend(
            [
                "| Scope | Documents / Objects | Logical Data Size | Compressed Storage Size | Index Size | Total Size |",
                "| --- | ---: | ---: | ---: | ---: | ---: |",
            ]
        )
        if db_st.get("available"):
            lines.append(
                f"| Database (`{db_st.get('db', '')}`) | {db_st.get('objects', 0):,} | "
                f"{_human_bytes(db_st.get('dataSize'))} | {_human_bytes(db_st.get('storageSize'))} | "
                f"{_human_bytes(db_st.get('indexSize'))} | {_human_bytes(db_st.get('totalSize'))} |"
            )
        if telem_st.get("available"):
            lines.append(
                f"| `grid_telemetry` (Time Series) | {telem_st.get('document_count', 0):,} | "
                f"{_human_bytes(telem_st.get('size'))} | {_human_bytes(telem_st.get('storageSize'))} | "
                f"{_human_bytes(telem_st.get('totalIndexSize'))} | {_human_bytes(telem_st.get('totalSize'))} |"
            )
        if risk_st.get("available"):
            lines.append(
                f"| `risk_snapshots` | {risk_st.get('document_count', 0):,} | "
                f"{_human_bytes(risk_st.get('size'))} | {_human_bytes(risk_st.get('storageSize'))} | "
                f"{_human_bytes(risk_st.get('totalIndexSize'))} | {_human_bytes(risk_st.get('totalSize'))} |"
            )
        lines.append("")
    else:
        lines.append("> Storage stats unavailable on mock backend.")
        lines.append("")

    return "\n".join(lines)


def write_benchmark_reports(
    report: dict[str, Any],
    *,
    md_path: str | Path | None = "reports/benchmark_report.md",
    json_path: str | Path | None = None,
) -> dict[str, str]:
    """Write Markdown (and optional JSON) benchmark reports to disk."""
    written: dict[str, str] = {}
    if md_path:
        mp = Path(md_path)
        mp.parent.mkdir(parents=True, exist_ok=True)
        mp.write_text(render_benchmark_markdown_report(report) + "\n", encoding="utf-8")
        written["markdown"] = str(mp)
    if json_path:
        jp = Path(json_path)
        jp.parent.mkdir(parents=True, exist_ok=True)
        jp.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
        written["json"] = str(jp)
    return written


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run reproducible Big Data ingestion, storage, and before/after index benchmarks."
    )
    parser.add_argument("--substations-per-zone", type=int, default=1, help="Substations per zone (x3 zones).")
    parser.add_argument("--duration-minutes", type=int, default=30, help="Batch-sweep window length in minutes.")
    parser.add_argument("--interval-seconds", type=int, default=30, help="Batch-sweep sampling interval in seconds.")
    parser.add_argument("--batch-sizes", type=str, default="250,1000,5000", help="Comma-separated batch sizes.")
    parser.add_argument(
        "--record-counts",
        type=str,
        default=None,
        help="Optional comma-separated record count scale tiers (e.g. '10000,100000' or '10000,100000,500000').",
    )
    parser.add_argument(
        "--skip-index-benchmark",
        action="store_true",
        help="Skip before/after explain('executionStats') index comparison.",
    )
    parser.add_argument("--explain-iterations", type=int, default=3, help="Explain trials per workload per phase.")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed.")
    parser.add_argument("--in-memory", action="store_true", help="Run against in-memory mongomock.")
    parser.add_argument(
        "--output-md",
        type=str,
        default="reports/benchmark_report.md",
        help="Markdown report output path (default: reports/benchmark_report.md; pass '' to disable).",
    )
    parser.add_argument("--output-json", type=str, default=None, help="Optional JSON report path.")
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(
        level=settings.log_level,
        log_format=args.log_format or settings.log_format,
    )
    batch_sizes = [int(x.strip()) for x in args.batch_sizes.split(",") if x.strip()]
    record_counts = (
        [int(x.strip()) for x in args.record_counts.split(",") if x.strip()]
        if args.record_counts
        else None
    )

    mock_client: Any = None
    try:
        if args.in_memory:
            import mongomock

            mock_client = mongomock.MongoClient(tz_aware=True)
            db = mock_client[f"{settings.mongodb_db}_bench"]
        else:
            client = get_mongo_client(settings)
            db = client[f"{settings.mongodb_db}_bench"]

        report = run_benchmark(
            db=db,
            settings=settings,
            substations_per_zone=args.substations_per_zone,
            duration_minutes=args.duration_minutes,
            interval_seconds=args.interval_seconds,
            batch_sizes=batch_sizes,
            record_counts=record_counts,
            include_before_after_indexes=not args.skip_index_benchmark,
            explain_iterations=args.explain_iterations,
            seed=args.seed,
        )
        written = write_benchmark_reports(
            report,
            md_path=args.output_md or None,
            json_path=args.output_json,
        )
        print(json.dumps({"written_reports": written, **report}, indent=2, default=str))
        return 0
    finally:
        if mock_client is not None:
            mock_client.close()
        else:
            close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
