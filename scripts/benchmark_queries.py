"""Before-vs-after MongoDB query & aggregation benchmark harness using explain('executionStats').

Benchmarks representative workloads on ``grid_telemetry``, ``risk_snapshots``, and
``grid_incidents`` both *before* (custom indexes dropped) and *after* compound index
creation, prints a formatted comparison table, and writes Markdown + JSON reports to
``reports/benchmark_results.md`` and ``reports/benchmark_results.json``.
"""

from __future__ import annotations

import argparse
import json
import statistics
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from pymongo import DESCENDING
from pymongo.database import Database

from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.connection import (
    close_mongo_client,
    get_database,
    get_incidents_collection,
    get_risk_snapshots_collection,
    get_telemetry_collection,
)
from src.db.indexes import create_indexes, drop_custom_indexes, get_index_definitions, list_indexes
from src.ingest.simulator import load_or_seed_topology, run_simulation_ingest
from src.logging_utils import configure_logging, get_logger
from src.risk.pipeline import resolve_window_end, run_risk_pipeline

logger = get_logger(__name__)


# --------------------------------------------------------------------------------------
# explain("executionStats") recursive extractor (handles standard & Time Series plans)
# --------------------------------------------------------------------------------------


def _collect_plan_nodes(node: Any, stages: list[str], index_names: list[str]) -> None:
    if isinstance(node, dict):
        stage = node.get("stage")
        if isinstance(stage, str):
            if stage not in stages:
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
        pipeline_stages = explain_doc["stages"]
        sum_stage_ms = 0.0
        for st in pipeline_stages:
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
        if exec_stats:
            total_exec_ms = max(float(exec_stats.get("executionTimeMillis", 0)), sum_stage_ms)
        else:
            total_exec_ms = sum_stage_ms

    # Determine canonical scan classification (distinguish secondary IXSCAN vs full TS CLUSTERED_IXSCAN)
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


def _explain_find(
    db: Database[dict[str, Any]],
    collection_name: str,
    filter_doc: dict[str, Any],
    sort_doc: dict[str, int] | None = None,
) -> dict[str, Any]:
    cmd: dict[str, Any] = {"find": collection_name, "filter": filter_doc}
    if sort_doc:
        cmd["sort"] = sort_doc
    t0 = time.perf_counter()
    explain_doc = db.command({"explain": cmd, "verbosity": "executionStats"})
    wall_ms = (time.perf_counter() - t0) * 1000.0
    return extract_explain_stats(explain_doc, wall_ms=wall_ms)


def _explain_aggregate(
    db: Database[dict[str, Any]],
    collection_name: str,
    pipeline: list[dict[str, Any]],
) -> dict[str, Any]:
    cmd: dict[str, Any] = {
        "aggregate": collection_name,
        "pipeline": pipeline,
        "cursor": {},
    }
    t0 = time.perf_counter()
    explain_doc = db.command({"explain": cmd, "verbosity": "executionStats"})
    wall_ms = (time.perf_counter() - t0) * 1000.0
    return extract_explain_stats(explain_doc, wall_ms=wall_ms)


# --------------------------------------------------------------------------------------
# Representative Workloads
# --------------------------------------------------------------------------------------


def build_workloads(
    settings: GridSettings,
    *,
    anchor_time: datetime,
    feeder_id: str,
    substation_id: str,
) -> list[dict[str, Any]]:
    """Build representative query and aggregation workloads across grid collections."""
    t_24h = anchor_time - timedelta(hours=24)
    t_2h = anchor_time - timedelta(hours=2)

    return [
        {
            "id": "W1_feeder_24h_lookup",
            "title": "Feeder 24h time-series range lookup",
            "collection": settings.telemetry_collection,
            "kind": "find",
            "filter": {
                "metadata.feeder_id": feeder_id,
                "timestamp": {"$gte": t_24h, "$lte": anchor_time},
            },
            "sort": {"timestamp": -1},
        },
        {
            "id": "W2_substation_24h_lookup",
            "title": "Substation 24h time-series range lookup",
            "collection": settings.telemetry_collection,
            "kind": "find",
            "filter": {
                "metadata.substation_id": substation_id,
                "timestamp": {"$gte": t_24h, "$lte": anchor_time},
            },
            "sort": {"timestamp": -1},
        },
        {
            "id": "W3_feeder_peak_load_agg",
            "title": "Aggregation: peak load & events per feeder (24h)",
            "collection": settings.telemetry_collection,
            "kind": "aggregate",
            "pipeline": [
                {
                    "$match": {
                        "metadata.substation_id": substation_id,
                        "timestamp": {"$gte": t_24h, "$lte": anchor_time},
                    }
                },
                {
                    "$group": {
                        "_id": "$metadata.feeder_id",
                        "zone_type": {"$first": "$metadata.zone_type"},
                        "samples": {"$sum": 1},
                        "peak_power_kw": {"$max": "$active_power_kw"},
                        "avg_power_kw": {"$avg": "$active_power_kw"},
                        "peak_current_a": {"$max": "$current_a"},
                        "trip_events": {
                            "$sum": {"$cond": [{"$eq": ["$event_flag", "BREAKER_TRIP"]}, 1, 0]}
                        },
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
                {
                    "$match": {
                        "feeder_id": feeder_id,
                        "window_end": {"$gte": t_24h, "$lte": anchor_time},
                    }
                },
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
            "filter": {
                "risk_level": "CRITICAL",
                "window_end": {"$gte": t_2h, "$lte": anchor_time},
            },
            "sort": {"risk_score": -1},
        },
        {
            "id": "W6_critical_incidents_2h",
            "title": "CRITICAL grid_incidents in last 2h sorted by risk_score",
            "collection": settings.incidents_collection,
            "kind": "find",
            "filter": {
                "risk_level": "CRITICAL",
                "window_end": {"$gte": t_2h, "$lte": anchor_time},
            },
            "sort": {"risk_score": -1},
        },
    ]


def _run_workload_trials(
    db: Database[dict[str, Any]],
    workload: dict[str, Any],
    iterations: int = 5,
) -> dict[str, Any]:
    runs: list[dict[str, Any]] = []
    for _ in range(max(1, iterations)):
        if workload["kind"] == "find":
            stats = _explain_find(
                db,
                workload["collection"],
                workload["filter"],
                workload.get("sort"),
            )
        else:
            stats = _explain_aggregate(db, workload["collection"], workload["pipeline"])
        runs.append(stats)

    median_exec = round(statistics.median(r["executionTimeMillis"] for r in runs), 2)
    median_wall = round(statistics.median(r["wallTimeMillis"] for r in runs), 2)
    representative = runs[-1]
    return {
        "executionTimeMillis": median_exec,
        "wallTimeMillis": median_wall,
        "totalDocsExamined": representative["totalDocsExamined"],
        "totalKeysExamined": representative["totalKeysExamined"],
        "nReturned": representative["nReturned"],
        "scanType": representative["scanType"],
        "stages": representative["stages"],
        "indexNames": representative["indexNames"],
        "iterations": len(runs),
    }


def ensure_benchmark_dataset(
    db: Database[dict[str, Any]],
    settings: GridSettings,
    *,
    seed_24h: bool = False,
    anchor_end: datetime | None = None,
    seed: int = 42,
) -> dict[str, Any]:
    """Ensure collections exist and optionally populate a full 24h dataset + multi-window snapshots."""
    initialize_collections(db, settings)
    assets = load_or_seed_topology(db, settings, seed=seed)

    telem_coll = get_telemetry_collection(db, settings)
    risk_coll = get_risk_snapshots_collection(db, settings)
    inc_coll = get_incidents_collection(db, settings)

    seeded_telemetry = 0
    seeded_windows = 0
    if seed_24h:
        end_dt = (anchor_end or datetime(2026, 11, 28, 16, 0, tzinfo=timezone.utc)).astimezone(timezone.utc)
        # 24h at 60s interval across 57 assets = 82,080 records
        records_24h = len(assets) * 1440
        logger.info("Seeding 24h heatwave telemetry dataset for benchmark", extra={"records": records_24h})
        run = run_simulation_ingest(
            db,
            settings,
            assets,
            records=records_24h,
            days=1.0,
            interval_sec=60,
            batch_size=5000,
            scenario="evening_peak_heatwave",
            end_time=end_dt,
            seed=seed,
            validate_sample=200,
        )
        seeded_telemetry = run.stats.inserted
        # Generate 12 snapshot windows (every 2 hours across the 24h span) so last-2h selectivity is realistic
        for offset_hr in range(22, -1, -2):
            win_end = end_dt - timedelta(hours=offset_hr)
            run_risk_pipeline(
                db,
                window_minutes=120,
                as_of=win_end,
                rolling_window_minutes=15,
                mode="auto",
                settings=settings,
                auto_resolve_recovered=False,
            )
            seeded_windows += 1

    return {
        "telemetry_count": telem_coll.count_documents({}),
        "risk_snapshots_count": risk_coll.count_documents({}),
        "incidents_count": inc_coll.count_documents({}),
        "seeded_telemetry": seeded_telemetry,
        "seeded_windows": seeded_windows,
    }


def run_before_after_benchmark(
    db: Database[dict[str, Any]],
    settings: GridSettings,
    *,
    feeder_id: str = "FDR11-RES-01-01-01",
    substation_id: str = "SUB-RES-01",
    as_of: str | datetime | None = "latest",
    iterations: int = 5,
    seed_24h: bool = False,
) -> dict[str, Any]:
    """Drop custom indexes -> benchmark (Before) -> create indexes -> benchmark (After)."""
    dataset = ensure_benchmark_dataset(db, settings, seed_24h=seed_24h)
    anchor_time = resolve_window_end(db, as_of=as_of, settings=settings)
    workloads = build_workloads(
        settings,
        anchor_time=anchor_time,
        feeder_id=feeder_id,
        substation_id=substation_id,
    )
    target_colls = [
        settings.telemetry_collection,
        settings.risk_collection,
        settings.incidents_collection,
    ]

    before_results: dict[str, dict[str, Any]] = {}
    after_results: dict[str, dict[str, Any]] = {}
    dropped_indexes: dict[str, list[str]] = {}
    created_indexes: dict[str, list[str]] = {}

    try:
        # Phase 1: Drop custom indexes and measure unindexed baseline
        dropped_indexes = drop_custom_indexes(db, settings, collections=target_colls, include_unique=True)
        indexes_before = list_indexes(db, settings, collections=target_colls)
        for wl in workloads:
            before_results[wl["id"]] = _run_workload_trials(db, wl, iterations=iterations)

        # Phase 2: Create optimized compound indexes and measure indexed execution
        created_indexes = create_indexes(db, settings, collections=target_colls)
        indexes_after = list_indexes(db, settings, collections=target_colls)
        for wl in workloads:
            after_results[wl["id"]] = _run_workload_trials(db, wl, iterations=iterations)
    finally:
        # Guarantee all defined indexes are restored even if a workload fails
        create_indexes(db, settings)

    comparisons: list[dict[str, Any]] = []
    for wl in workloads:
        wid = wl["id"]
        b = before_results[wid]
        a = after_results[wid]
        docs_reduction_pct = (
            round((1.0 - (a["totalDocsExamined"] / b["totalDocsExamined"])) * 100.0, 1)
            if b["totalDocsExamined"] > 0
            else 0.0
        )
        speedup = (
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
                "docs_examined_reduction_pct": docs_reduction_pct,
                "wall_speedup_x": speedup,
            }
        )

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "database": settings.mongodb_db,
        "anchor_time": anchor_time.isoformat(),
        "feeder_id": feeder_id,
        "substation_id": substation_id,
        "iterations": iterations,
        "dataset": dataset,
        "dropped_indexes_phase1": dropped_indexes,
        "created_indexes_phase2": created_indexes,
        "indexes_before": indexes_before,
        "indexes_after": indexes_after,
        "index_definitions": get_index_definitions(settings),
        "comparisons": comparisons,
    }


# --------------------------------------------------------------------------------------
# Console Table & Markdown Report Formatting
# --------------------------------------------------------------------------------------


def render_console_table(report: dict[str, Any]) -> str:
    ds = report["dataset"]
    lines = [
        "=" * 118,
        " MongoDB Query & Aggregation Index Benchmark (Before vs After Index Creation)",
        "=" * 118,
        f" Database: {report['database']}  |  Anchor UTC: {report['anchor_time']}  |  Iterations: {report['iterations']}",
        f" Dataset : grid_telemetry={ds['telemetry_count']:,}  |  risk_snapshots={ds['risk_snapshots_count']:,}  |  grid_incidents={ds['incidents_count']:,}",
        "-" * 118,
        f" {'WORKLOAD':<26} {'BEFORE SCAN':<15} {'AFTER SCAN':<11} {'EXEC ms (B->A)':<17} "
        f"{'WALL ms (B->A)':<17} {'DOCS EXAM (B->A)':<19} {'RET':>5} {'REDUC':>7}",
        "-" * 122,
    ]
    for c in report["comparisons"]:
        b, a = c["before"], c["after"]
        exec_str = f"{b['executionTimeMillis']:5.1f} -> {a['executionTimeMillis']:5.1f}"
        wall_str = f"{b['wallTimeMillis']:5.1f} -> {a['wallTimeMillis']:5.1f}"
        docs_str = f"{b['totalDocsExamined']:,} -> {a['totalDocsExamined']:,}"
        lines.append(
            f" {c['id']:<26} {b['scanType']:<15} {a['scanType']:<11} {exec_str:<17} "
            f"{wall_str:<17} {docs_str:<19} {a['nReturned']:>5} {c['docs_examined_reduction_pct']:>6.1f}%"
        )
    lines.append("=" * 118)
    return "\n".join(lines)


def render_markdown_report(report: dict[str, Any]) -> str:
    ds = report["dataset"]
    lines = [
        "# MongoDB Query & Aggregation Benchmark Report",
        "",
        f"- **Generated (UTC)**: `{report['generated_at']}`",
        f"- **Database**: `{report['database']}`",
        f"- **Anchor Timestamp (UTC)**: `{report['anchor_time']}`",
        f"- **Benchmark Filters**: `feeder_id={report['feeder_id']}`, `substation_id={report['substation_id']}`",
        f"- **Iterations per Phase**: `{report['iterations']}` (median latency reported)",
        f"- **Collection Sizes**: `grid_telemetry` = **{ds['telemetry_count']:,}** docs, "
        f"`risk_snapshots` = **{ds['risk_snapshots_count']:,}** docs, "
        f"`grid_incidents` = **{ds['incidents_count']:,}** docs",
        "",
        "## Before vs. After Index Creation (`explain('executionStats')`)",
        "",
        "| Workload | Collection | Before Scan | After Scan | Index Used | Exec ms (B -> A) | Wall ms (B -> A) | Docs Examined (B -> A) | Keys Examined (After) | nReturned | Docs Examined Reduction |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- | ---: | ---: |",
    ]

    for c in report["comparisons"]:
        b, a = c["before"], c["after"]
        idx_used = ", ".join(f"`{n}`" for n in a["indexNames"]) if a["indexNames"] else "—"
        lines.append(
            f"| **{c['title']}** (`{c['id']}`) | `{c['collection']}` | `{b['scanType']}` | `{a['scanType']}` | "
            f"{idx_used} | {b['executionTimeMillis']:.2f} → {a['executionTimeMillis']:.2f} | "
            f"{b['wallTimeMillis']:.2f} → {a['wallTimeMillis']:.2f} | "
            f"{b['totalDocsExamined']:,} → {a['totalDocsExamined']:,} | "
            f"{a['totalKeysExamined']:,} | {a['nReturned']:,} | **{c['docs_examined_reduction_pct']:.1f}%** |"
        )

    lines.extend(
        [
            "",
            "## Detailed Execution Plan Stages",
            "",
            "| Workload | Before Stages | After Stages | Wall Speedup |",
            "| --- | --- | --- | ---: |",
        ]
    )
    for c in report["comparisons"]:
        b_stages = " → ".join(c["before"]["stages"]) or "—"
        a_stages = " → ".join(c["after"]["stages"]) or "—"
        lines.append(
            f"| `{c['id']}` | `{b_stages}` | `{a_stages}` | **{c['wall_speedup_x']:.2f}×** |"
        )

    lines.extend(["", "## Compound Index Definitions Applied", ""])
    for coll_name in ("grid_telemetry", "risk_snapshots", "grid_incidents"):
        specs = report["index_definitions"].get(coll_name, [])
        if not specs:
            continue
        lines.append(f"### `{coll_name}`")
        lines.append("")
        lines.append("| Index Name | Keys | Unique | Purpose |")
        lines.append("| --- | --- | --- | --- |")
        for spec in specs:
            key_str = ", ".join(f"`{k}: {v}`" for k, v in spec["keys"])
            lines.append(
                f"| `{spec['name']}` | {key_str} | `{spec['unique']}` | {spec['purpose']} |"
            )
        lines.append("")

    return "\n".join(lines)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Benchmark MongoDB query & aggregation performance before and after index creation."
    )
    parser.add_argument("--feeder-id", type=str, default="FDR11-RES-01-01-01", help="Feeder ID for lookup/agg workloads.")
    parser.add_argument("--substation-id", type=str, default="SUB-RES-01", help="Substation ID for lookup/agg workloads.")
    parser.add_argument("--as-of", type=str, default="latest", help="Anchor UTC timestamp ('latest', 'now', or ISO-8601).")
    parser.add_argument("--iterations", type=int, default=5, help="Explain trials per workload per phase (default: 5).")
    parser.add_argument(
        "--seed-24h",
        action="store_true",
        help="Populate 24h heatwave telemetry (82,080 docs) + 12 risk snapshot windows before benchmarking.",
    )
    parser.add_argument(
        "--md-out",
        type=str,
        default="reports/benchmark_results.md",
        help="Output path for Markdown benchmark report (default: reports/benchmark_results.md).",
    )
    parser.add_argument(
        "--json-out",
        type=str,
        default="reports/benchmark_results.json",
        help="Output path for JSON benchmark report (default: reports/benchmark_results.json).",
    )
    parser.add_argument("--db-name", type=str, default=None, help="Override MONGODB_DB.")
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    if args.db_name:
        settings = settings.model_copy(update={"mongodb_db": args.db_name})
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)

    try:
        db = get_database(settings)
        report = run_before_after_benchmark(
            db,
            settings,
            feeder_id=args.feeder_id,
            substation_id=args.substation_id,
            as_of=args.as_of,
            iterations=args.iterations,
            seed_24h=args.seed_24h,
        )

        md_path = Path(args.md_out)
        md_path.parent.mkdir(parents=True, exist_ok=True)
        md_path.write_text(render_markdown_report(report) + "\n", encoding="utf-8")

        json_path = Path(args.json_out)
        json_path.parent.mkdir(parents=True, exist_ok=True)
        json_path.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")

        print(render_console_table(report))
        print(f"Saved Markdown report -> {md_path}")
        print(f"Saved JSON report     -> {json_path}")
        return 0
    finally:
        close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
