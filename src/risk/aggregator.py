"""Canonical MongoDB Grid Risk Aggregator facade & CLI orchestrator.

Delegates to focused modules in ``src/risk/``:
- ``src.risk.scoring``: Pure multi-factor & windowed operational risk formulas.
- ``src.risk.pipeline_builder``: MongoDB ``$setWindowFields`` / ``$group`` / ``$merge`` stage builders.
- ``src.risk.risk_runner``: Native ``$merge`` & Python fallback execution + incident sync.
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
    build_risk_pipeline,
)
from src.risk.risk_runner import (
    AggregationMode,
    ExecutionMode,
    _compute_snapshots_python,
    ensure_risk_merge_index,
    fetch_distinct_metadata_values,
    resolve_window_end,
    run_risk_aggregation,
    run_risk_pipeline,
    upsert_high_risk_incidents,
    upsert_risk_snapshots,
)

__all__ = [
    "AggregationMode",
    "ExecutionMode",
    "_compute_snapshots_python",
    "build_cascading_graph_pipeline",
    "build_distinct_metadata_pipeline",
    "build_risk_aggregation_pipeline",
    "build_risk_pipeline",
    "compute_cascading_risk",
    "ensure_risk_merge_index",
    "fetch_distinct_metadata_values",
    "main",
    "propagate_cascading_risk",
    "resolve_window_end",
    "run_risk_aggregation",
    "run_risk_pipeline",
    "upsert_high_risk_incidents",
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
    parser.add_argument("--engine", choices=["windowed", "standard"], default="standard")
    parser.add_argument("--window-minutes", type=int, default=30, help="Lookback window in minutes.")
    parser.add_argument("--rolling-minutes", type=int, default=15, help="Rolling window for $setWindowFields.")
    parser.add_argument("--as-of", type=str, default=None, help="Window end ISO-8601 UTC, 'latest', or 'now'.")
    parser.add_argument(
        "--zone-type",
        choices=["residential", "commercial", "industrial"],
        default=None,
        help="Optional zone filter (standard engine).",
    )
    parser.add_argument("--feeder-id", type=str, default=None, help="Optional feeder_id filter (windowed engine).")
    parser.add_argument("--substation-id", type=str, default=None, help="Optional substation_id filter (windowed engine).")
    parser.add_argument(
        "--mode",
        choices=["auto", "merge", "bulk_upsert", "python_fallback"],
        default="auto",
        help="Execution mode: native MongoDB $merge, fallback upsert, or auto.",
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
        if args.as_of and args.as_of not in {"latest", "now"}
        else datetime.now(timezone.utc).replace(microsecond=0)
    )
    window_start = window_end - timedelta(minutes=args.window_minutes)

    if args.print_pipeline:
        if args.engine == "windowed":
            pipeline = build_risk_pipeline(
                window_start=window_start,
                window_end=window_end,
                settings=settings,
                feeder_id=args.feeder_id,
                substation_id=args.substation_id,
                rolling_window_minutes=args.rolling_minutes,
                include_merge=True,
            )
        else:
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
        if args.engine == "windowed":
            exec_mode: ExecutionMode = "python_fallback" if args.mode == "bulk_upsert" else args.mode  # type: ignore[assignment]
            summary: dict[str, Any] = run_risk_pipeline(
                db=db,
                window_minutes=args.window_minutes,
                as_of=args.as_of or "latest",
                feeder_id=args.feeder_id,
                substation_id=args.substation_id,
                rolling_window_minutes=args.rolling_minutes,
                mode=exec_mode,
                settings=settings,
            )
            resolved_end = _parse_iso_datetime(summary["window_end"])
        else:
            agg_mode: AggregationMode = "bulk_upsert" if args.mode == "python_fallback" else args.mode  # type: ignore[assignment]
            summary = run_risk_aggregation(
                db=db,
                window_start=window_start,
                window_end=window_end,
                settings=settings,
                zone_type=args.zone_type,
                mode=agg_mode,
            )
            resolved_end = window_end

        if args.include_cascading:
            summary["cascading"] = propagate_cascading_risk(
                db=db,
                window_end=resolved_end,
                zone_type=args.zone_type,
                settings=settings,
            )
        print(json.dumps(summary, indent=2, default=str))
        return 0
    finally:
        close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
