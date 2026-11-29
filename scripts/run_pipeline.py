"""End-to-end Grid Risk Engine pipeline orchestrator CLI."""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from typing import Any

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
from src.ingest.telemetry_simulator import (
    FaultProfile,
    generate_telemetry_readings,
    ingest_telemetry_batches,
)
from src.logging_utils import configure_logging, get_logger
from src.risk.aggregator import AggregationMode, run_risk_aggregation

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


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the complete Grid Risk Engine pipeline end-to-end."
    )
    parser.add_argument("--substations-per-zone", type=int, default=1, help="Substations per zone (x3 zones).")
    parser.add_argument("--duration-minutes", type=int, default=30, help="Telemetry simulation window in minutes.")
    parser.add_argument("--interval-seconds", type=int, default=60, help="Sampling interval in seconds.")
    parser.add_argument("--batch-size", type=int, default=1000, help="Bulk insert batch size.")
    parser.add_argument(
        "--fault-profile",
        choices=["normal", "mixed_stress", "extreme_storm"],
        default="mixed_stress",
        help="Fault injection scenario profile.",
    )
    parser.add_argument(
        "--agg-mode",
        choices=["auto", "merge", "bulk_upsert"],
        default="auto",
        help="Risk aggregation persistence mode.",
    )
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed.")
    parser.add_argument("--in-memory", action="store_true", help="Run against in-memory mongomock.")
    parser.add_argument(
        "--verify-idempotency",
        action="store_true",
        help="Re-run topology, risk aggregation, and incident evaluation to assert zero duplicates.",
    )
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(
        level=settings.log_level,
        log_format=args.log_format or settings.log_format,
    )

    mock_client: Any = None
    try:
        if args.in_memory:
            import mongomock

            mock_client = mongomock.MongoClient(tz_aware=True)
            db = mock_client[settings.mongodb_db]
        else:
            db = get_database(settings)

        report = run_end_to_end_pipeline(
            db=db,
            settings=settings,
            substations_per_zone=args.substations_per_zone,
            duration_minutes=args.duration_minutes,
            interval_seconds=args.interval_seconds,
            batch_size=args.batch_size,
            fault_profile=args.fault_profile,
            agg_mode=args.agg_mode,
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
