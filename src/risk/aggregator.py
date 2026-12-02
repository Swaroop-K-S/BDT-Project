"""MongoDB Grid Risk Aggregator facade & CLI orchestrator.

Delegates to focused modules for clarity and testability:
- ``src.risk.pipeline_builder``: MongoDB aggregation pipeline stages (``$match`` -> ``$merge``).
- ``src.risk.risk_runner``: ``$merge`` / ``ReplaceOne`` execution & Time Series ``$group`` queries.
- ``src.risk.cascading_risk``: Upstream transformer -> feeder -> substation risk propagation.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from typing import Any

from src.config import GridSettings
from src.db.connection import close_mongo_client, get_database
from src.logging_utils import configure_logging
from src.risk.cascading_risk import (
    build_cascading_graph_pipeline,
    compute_cascading_risk,
    propagate_cascading_risk,
)
from src.risk.pipeline_builder import (
    build_distinct_metadata_pipeline,
    build_risk_aggregation_pipeline,
)
from src.risk.risk_runner import (
    AggregationMode,
    _compute_snapshots_python,
    fetch_distinct_metadata_values,
    run_risk_aggregation,
    upsert_risk_snapshots,
)

__all__ = [
    "AggregationMode",
    "_compute_snapshots_python",
    "build_cascading_graph_pipeline",
    "build_distinct_metadata_pipeline",
    "build_risk_aggregation_pipeline",
    "compute_cascading_risk",
    "fetch_distinct_metadata_values",
    "main",
    "propagate_cascading_risk",
    "run_risk_aggregation",
    "upsert_risk_snapshots",
]


def _parse_iso_datetime(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Aggregate grid_telemetry into idempotent MongoDB risk_snapshots."
    )
    parser.add_argument("--window-minutes", type=int, default=30, help="Lookback window in minutes.")
    parser.add_argument("--as-of", type=str, default=None, help="Window end ISO-8601 UTC timestamp.")
    parser.add_argument(
        "--zone-type",
        choices=["residential", "commercial", "industrial"],
        default=None,
        help="Optional zone filter.",
    )
    parser.add_argument(
        "--mode",
        choices=["auto", "merge", "bulk_upsert"],
        default="auto",
        help="Execution mode: native MongoDB $merge, bulk_upsert, or auto.",
    )
    parser.add_argument(
        "--include-cascading",
        action="store_true",
        help="Also propagate downstream transformer/feeder risk upward to parent feeders & substations.",
    )
    parser.add_argument(
        "--print-pipeline",
        action="store_true",
        help="Print the MongoDB Aggregation Pipeline JSON and exit.",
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
    window_end = (
        _parse_iso_datetime(args.as_of)
        if args.as_of
        else datetime.now(timezone.utc).replace(microsecond=0)
    )
    window_start = window_end - timedelta(minutes=args.window_minutes)

    if args.print_pipeline:
        pipeline = build_risk_aggregation_pipeline(
            window_start=window_start,
            window_end=window_end,
            settings=settings,
            zone_type=args.zone_type,
            include_merge=True,
        )
        print(json.dumps(pipeline, indent=2, default=str))
        return 0

    try:
        db = get_database(settings)
        summary: dict[str, Any] = run_risk_aggregation(
            db=db,
            window_start=window_start,
            window_end=window_end,
            settings=settings,
            zone_type=args.zone_type,
            mode=args.mode,
        )
        if args.include_cascading:
            summary["cascading"] = propagate_cascading_risk(
                db=db,
                window_end=window_end,
                zone_type=args.zone_type,
                settings=settings,
            )
        print(json.dumps(summary, indent=2, default=str))
        return 0
    finally:
        close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
