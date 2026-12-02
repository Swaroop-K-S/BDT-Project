"""Unified Grid Risk Engine pipeline & risk assessment CLI runner.

Supports two execution modes:
- ``--mode end-to-end`` (default): Initialize collections, seed topology, generate and
  bulk-ingest telemetry, run MongoDB risk aggregation, and evaluate incidents.
- ``--mode assess-only``: Run the MongoDB ``$setWindowFields`` + ``$lookup`` + ``$merge``
  risk assessment pipeline over existing ``grid_telemetry`` data and print a control-room
  summary table plus sample snapshot/incident documents.
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timedelta, timezone
from typing import Any

from pymongo import ASCENDING, DESCENDING

from scripts.seed_topology import generate_hierarchical_topology, seed_topology
from src.alerts.incident_manager import evaluate_incidents
from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.connection import (
    close_mongo_client,
    get_database,
    get_incidents_collection,
    get_risk_snapshots_collection,
)
from src.ingest.simulator import (
    FaultProfile,
    generate_telemetry_readings,
    ingest_telemetry_batches,
    run_simulation_ingest,
)
from src.logging_utils import configure_logging, get_logger
from src.risk.cascading_risk import propagate_cascading_risk
from src.risk.pipeline_builder import build_risk_pipeline
from src.risk.risk_runner import (
    AggregationMode,
    ExecutionMode,
    run_risk_aggregation,
    run_risk_pipeline,
)

logger = get_logger(__name__)


def run_end_to_end_pipeline(
    db: Any,
    settings: GridSettings,
    *,
    substations_per_zone: int = 1,
    duration_minutes: int = 30,
    interval_seconds: int = 60,
    batch_size: int = 1000,
    fault_profile: FaultProfile = "mixed_stress",
    agg_mode: AggregationMode = "auto",
    include_cascading: bool = False,
    seed: int = 42,
    verify_idempotency: bool = False,
) -> dict[str, Any]:
    """Execute collections init -> topology seed -> telemetry ingest -> risk agg -> incidents."""
    end_time = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    start_time = end_time - timedelta(minutes=duration_minutes)

    schema_report = initialize_collections(db, settings)
    assets = generate_hierarchical_topology(
        substations_per_zone=substations_per_zone,
        seed=seed,
        as_of=end_time,
    )
    topo_stats = seed_topology(db, assets, settings)

    readings = generate_telemetry_readings(
        assets=assets,
        duration_minutes=duration_minutes,
        interval_seconds=interval_seconds,
        end_time=end_time,
        fault_profile=fault_profile,
        nominal_frequency_hz=settings.nominal_frequency_hz,
        seed=seed,
    )
    ingest_stats = ingest_telemetry_batches(
        db=db,
        readings=readings,
        batch_size=batch_size,
        settings=settings,
    )
    agg_stats = run_risk_aggregation(
        db=db,
        window_start=start_time,
        window_end=end_time,
        settings=settings,
        mode=agg_mode,
    )
    incident_stats = evaluate_incidents(
        db=db,
        settings=settings,
        window_end=end_time,
    )

    report: dict[str, Any] = {
        "window_start": start_time.isoformat(),
        "window_end": end_time.isoformat(),
        "collections": schema_report,
        "topology": topo_stats,
        "ingestion": ingest_stats,
        "risk_aggregation": agg_stats,
        "incidents": incident_stats,
    }
    if include_cascading:
        report["cascading_risk"] = propagate_cascading_risk(
            db=db, window_end=end_time, settings=settings
        )

    if verify_idempotency:
        risk_coll = get_risk_snapshots_collection(db, settings)
        inc_coll = get_incidents_collection(db, settings)
        before_snapshots = risk_coll.count_documents({})
        before_incidents = inc_coll.count_documents({})
        seed_topology(db, assets, settings)
        run_risk_aggregation(
            db=db,
            window_start=start_time,
            window_end=end_time,
            settings=settings,
            mode=agg_mode,
        )
        evaluate_incidents(db=db, settings=settings, window_end=end_time)
        after_snapshots = risk_coll.count_documents({})
        after_incidents = inc_coll.count_documents({})
        report["idempotency_check"] = {
            "snapshots_before": before_snapshots,
            "snapshots_after": after_snapshots,
            "incidents_before": before_incidents,
            "incidents_after": after_incidents,
            "passed": (before_snapshots == after_snapshots and before_incidents == after_incidents),
        }

    logger.info(
        "End-to-end pipeline execution finished",
        extra={"idempotency": report.get("idempotency_check")},
    )
    return report


def _render_assessment_report(
    summary: dict[str, Any],
    top_snapshots: list[dict[str, Any]],
    active_incidents: list[dict[str, Any]],
    elapsed_ms: float,
    idempotency: dict[str, Any] | None = None,
) -> str:
    counts = summary["risk_level_counts"]
    inc = summary["incidents"]
    lines = [
        "=" * 88,
        " Grid Risk Assessment Summary",
        "=" * 88,
        f" Execution mode    : {summary['mode']}   ({elapsed_ms:.1f} ms)",
        f" Window (UTC)      : {summary['window_start']} -> {summary['window_end']} ({summary['window_minutes']} min)",
        f" Rolling window    : {summary['rolling_window_minutes']} min ($setWindowFields)",
        f" Filters           : feeder_id={summary['filters']['feeder_id']}  substation_id={summary['filters']['substation_id']}",
        f" Snapshots written : {summary['snapshots_written']}   "
        f"[CRITICAL={counts.get('CRITICAL', 0)}, HIGH={counts.get('HIGH', 0)}, "
        f"WATCH={counts.get('WATCH', 0)}, NORMAL={counts.get('NORMAL', 0)}]",
        f" Grid incidents    : active_upserted={inc['upserted_active']} "
        f"(CRITICAL={inc['critical_count']}, HIGH={inc['high_count']}), resolved={inc['resolved']}",
    ]
    if idempotency is not None:
        lines.append(
            f" Idempotency check : passed={idempotency['passed']} "
            f"(snapshots {idempotency['snapshots_before']}->{idempotency['snapshots_after']}, "
            f"incidents {idempotency['incidents_before']}->{idempotency['incidents_after']})"
        )

    lines.append("-" * 88)
    lines.append(
        f" {'ASSET_ID':<22} {'ZONE':<11} {'LEVEL':<9} {'SCORE':>6} {'LOAD':>6} {'THERM':>6} {'PQ':>5}  TOP REASON"
    )
    lines.append("-" * 88)
    for snap in top_snapshots:
        reason = (snap.get("triggered_reasons") or [""])[0]
        if len(reason) > 46:
            reason = reason[:43] + "..."
        lines.append(
            f" {snap['asset_id']:<22} {snap['zone_type']:<11} {snap['risk_level']:<9} "
            f"{snap['risk_score']:6.1f} {snap['load_utilization_ratio']:6.2f} "
            f"{snap['thermal_stress_index']:6.1f} {snap['power_quality_penalty']:5.1f}  {reason}"
        )

    if top_snapshots:
        lines.append("-" * 88)
        lines.append(" Sample risk_snapshots document (highest risk):")
        lines.append(json.dumps(top_snapshots[0], indent=2, default=str))

    if active_incidents:
        lines.append("-" * 88)
        lines.append(f" Sample active grid_incidents document (1 of {len(active_incidents)}):")
        lines.append(json.dumps(active_incidents[0], indent=2, default=str))

    lines.append("=" * 88)
    return "\n".join(lines)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the Grid Risk Engine end-to-end pipeline or windowed $setWindowFields assessment."
    )
    parser.add_argument(
        "--mode",
        choices=["end-to-end", "assess-only"],
        default="end-to-end",
        help="Execution mode: 'end-to-end' (seed+ingest+agg+incidents) or 'assess-only' ($setWindowFields).",
    )
    parser.add_argument("--substations-per-zone", type=int, default=1, help="Substations per zone (x3 zones).")
    parser.add_argument("--duration-minutes", type=int, default=30, help="Telemetry simulation window in minutes.")
    parser.add_argument("--interval-seconds", type=int, default=60, help="Sampling interval in seconds.")
    parser.add_argument("--batch-size", type=int, default=1000, help="Bulk insert batch size.")
    parser.add_argument(
        "--fault-profile",
        choices=["normal", "mixed_stress", "extreme_storm"],
        default="mixed_stress",
        help="Fault injection scenario profile (end-to-end mode).",
    )
    parser.add_argument(
        "--agg-mode",
        choices=["auto", "merge", "bulk_upsert", "python_fallback"],
        default="auto",
        help="Risk aggregation execution/persistence mode.",
    )
    parser.add_argument("--window-minutes", type=int, default=90, help="Lookback window for assess-only mode (default: 90).")
    parser.add_argument("--rolling-minutes", type=int, default=15, help="$setWindowFields rolling interval in minutes.")
    parser.add_argument("--as-of", type=str, default="latest", help="Window end for assess-only: 'latest', 'now', or ISO-8601.")
    parser.add_argument("--feeder-id", type=str, default=None, help="Optional feeder_id filter (assess-only mode).")
    parser.add_argument("--substation-id", type=str, default=None, help="Optional substation_id filter (assess-only mode).")
    parser.add_argument("--top", type=int, default=10, help="Highest-risk assets displayed in assess-only mode.")
    parser.add_argument("--include-cascading", action="store_true", help="Also propagate cascading risk upstream.")
    parser.add_argument("--print-pipeline", action="store_true", help="Print $setWindowFields pipeline JSON and exit.")
    parser.add_argument("--json", action="store_true", help="Print assess-only output as JSON.")
    parser.add_argument("--db-name", type=str, default=None, help="Override MONGODB_DB.")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed.")
    parser.add_argument("--in-memory", action="store_true", help="Run against in-memory mongomock.")
    parser.add_argument(
        "--verify-idempotency",
        action="store_true",
        help="Re-run persistence stages to assert zero duplicate snapshots or incidents.",
    )
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    if args.db_name:
        settings = settings.model_copy(update={"mongodb_db": args.db_name})
    configure_logging(
        level=settings.log_level,
        log_format=args.log_format or settings.log_format,
    )

    if args.print_pipeline:
        we = datetime.now(timezone.utc).replace(microsecond=0)
        ws = we - timedelta(minutes=args.window_minutes)
        pipeline = build_risk_pipeline(
            window_start=ws,
            window_end=we,
            settings=settings,
            feeder_id=args.feeder_id,
            substation_id=args.substation_id,
            rolling_window_minutes=args.rolling_minutes,
            include_merge=True,
        )
        print(json.dumps(pipeline, indent=2, default=str))
        return 0

    mock_client: Any = None
    try:
        if args.in_memory:
            import mongomock

            mock_client = mongomock.MongoClient(tz_aware=True)
            db = mock_client[settings.mongodb_db]
        else:
            db = get_database(settings)

        if args.mode == "assess-only":
            initialize_collections(db, settings)
            if args.in_memory:
                # Seed a small heatwave slice so --mode assess-only --in-memory works standalone
                end_dt = datetime(2026, 11, 28, 16, 0, tzinfo=timezone.utc)
                assets = generate_hierarchical_topology(seed=args.seed, as_of=end_dt)
                seed_topology(db, assets, settings)
                run_simulation_ingest(
                    db,
                    settings,
                    assets,
                    records=57 * min(90, max(15, args.window_minutes)),
                    interval_sec=60,
                    batch_size=1000,
                    scenario="evening_peak_heatwave",
                    end_time=end_dt,
                    seed=args.seed,
                )

            exec_mode: ExecutionMode = (
                "python_fallback" if args.agg_mode == "bulk_upsert" else args.agg_mode  # type: ignore[assignment]
            )
            t0 = time.perf_counter()
            summary = run_risk_pipeline(
                db=db,
                window_minutes=args.window_minutes,
                as_of=args.as_of,
                feeder_id=args.feeder_id,
                substation_id=args.substation_id,
                rolling_window_minutes=args.rolling_minutes,
                mode=exec_mode,
                settings=settings,
            )
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            window_end = datetime.fromisoformat(summary["window_end"])

            if args.include_cascading:
                summary["cascading_risk"] = propagate_cascading_risk(
                    db=db, window_end=window_end, settings=settings
                )

            idempotency: dict[str, Any] | None = None
            if args.verify_idempotency:
                risk_coll = get_risk_snapshots_collection(db, settings)
                inc_coll = get_incidents_collection(db, settings)
                snaps_before = risk_coll.count_documents({})
                incs_before = inc_coll.count_documents({})
                run_risk_pipeline(
                    db=db,
                    window_minutes=args.window_minutes,
                    as_of=window_end,
                    feeder_id=args.feeder_id,
                    substation_id=args.substation_id,
                    rolling_window_minutes=args.rolling_minutes,
                    mode=exec_mode,
                    settings=settings,
                )
                snaps_after = risk_coll.count_documents({})
                incs_after = inc_coll.count_documents({})
                idempotency = {
                    "snapshots_before": snaps_before,
                    "snapshots_after": snaps_after,
                    "incidents_before": incs_before,
                    "incidents_after": incs_after,
                    "passed": (snaps_before == snaps_after and incs_before == incs_after),
                }

            snap_query: dict[str, Any] = {"window_end": window_end}
            if args.feeder_id:
                snap_query["feeder_id"] = args.feeder_id
            if args.substation_id:
                snap_query["substation_id"] = args.substation_id

            top_snaps = list(
                get_risk_snapshots_collection(db, settings)
                .find(snap_query, {"_id": 0})
                .sort([("risk_score", DESCENDING), ("asset_id", ASCENDING)])
                .limit(args.top)
            )
            active_incs = list(
                get_incidents_collection(db, settings)
                .find({"status": {"$in": ["OPEN", "ACKNOWLEDGED"]}}, {"_id": 0})
                .sort([("risk_score", DESCENDING), ("asset_id", ASCENDING)])
            )

            if args.json:
                print(
                    json.dumps(
                        {
                            "summary": summary,
                            "elapsed_ms": round(elapsed_ms, 2),
                            "idempotency": idempotency,
                            "top_snapshots": top_snaps,
                            "active_incidents": active_incs,
                        },
                        indent=2,
                        default=str,
                    )
                )
            else:
                print(_render_assessment_report(summary, top_snaps, active_incs, elapsed_ms, idempotency))
            if idempotency is not None and not idempotency["passed"]:
                return 1
            return 0

        agg_mode: AggregationMode = (
            "bulk_upsert" if args.agg_mode == "python_fallback" else args.agg_mode  # type: ignore[assignment]
        )
        report = run_end_to_end_pipeline(
            db=db,
            settings=settings,
            substations_per_zone=args.substations_per_zone,
            duration_minutes=args.duration_minutes,
            interval_seconds=args.interval_seconds,
            batch_size=args.batch_size,
            fault_profile=args.fault_profile,
            agg_mode=agg_mode,
            include_cascading=args.include_cascading,
            seed=args.seed,
            verify_idempotency=args.verify_idempotency,
        )
        print(json.dumps(report, indent=2, default=str))
        if args.verify_idempotency and not report["idempotency_check"]["passed"]:
            return 1
        return 0
    finally:
        if mock_client is not None:
            mock_client.close()
        else:
            close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
