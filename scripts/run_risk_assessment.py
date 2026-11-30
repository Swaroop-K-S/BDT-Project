"""CLI runner for the MongoDB Grid Risk Assessment Engine.

Executes the ``$setWindowFields`` + ``$lookup`` + ``$merge`` pipeline over ``grid_telemetry``,
writes idempotent snapshots into ``risk_snapshots`` keyed on ``{asset_id, window_end}``,
upserts ``HIGH``/``CRITICAL`` incidents into ``grid_incidents``, and prints a summary
plus sample output documents.
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from typing import Any

from pymongo import ASCENDING, DESCENDING

from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.connection import (
    close_mongo_client,
    get_database,
    get_incidents_collection,
    get_risk_snapshots_collection,
)
from src.logging_utils import configure_logging, get_logger
from src.risk.pipeline import build_risk_pipeline, run_risk_pipeline

logger = get_logger(__name__)


def _render_report(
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
        description="Execute MongoDB grid risk assessment pipeline and inspect output documents."
    )
    parser.add_argument("--window-minutes", type=int, default=90, help="Lookback window in minutes (default: 90).")
    parser.add_argument("--rolling-minutes", type=int, default=15, help="$setWindowFields rolling interval in minutes (default: 15).")
    parser.add_argument("--as-of", type=str, default="latest", help="Window end: 'latest', 'now', or ISO-8601 UTC.")
    parser.add_argument("--feeder-id", type=str, default=None, help="Optional feeder_id filter.")
    parser.add_argument("--substation-id", type=str, default=None, help="Optional substation_id filter.")
    parser.add_argument("--mode", choices=["auto", "merge", "python_fallback"], default="auto")
    parser.add_argument("--top", type=int, default=10, help="Number of highest-risk assets to display (default: 10).")
    parser.add_argument(
        "--verify-idempotency",
        action="store_true",
        help="Re-run the pipeline on the exact same window_end to verify zero duplicate snapshots/incidents.",
    )
    parser.add_argument("--print-pipeline", action="store_true", help="Print the aggregation pipeline JSON and exit.")
    parser.add_argument("--json", action="store_true", help="Print full output as JSON.")
    parser.add_argument("--db-name", type=str, default=None, help="Override MONGODB_DB.")
    parser.add_argument("--in-memory", action="store_true", help="Run against in-memory mongomock.")
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    if args.db_name:
        settings = settings.model_copy(update={"mongodb_db": args.db_name})
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)

    if args.print_pipeline:
        from datetime import timedelta

        end_dt = (
            datetime.now(timezone.utc).replace(microsecond=0)
            if args.as_of in ("latest", "now")
            else datetime.fromisoformat(args.as_of.replace("Z", "+00:00")).astimezone(timezone.utc)
        )
        pipeline = build_risk_pipeline(
            window_start=end_dt - timedelta(minutes=args.window_minutes),
            window_end=end_dt,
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
            initialize_collections(db, settings)
        else:
            db = get_database(settings)

        t0 = time.perf_counter()
        summary = run_risk_pipeline(
            db,
            window_minutes=args.window_minutes,
            as_of=args.as_of,
            feeder_id=args.feeder_id,
            substation_id=args.substation_id,
            rolling_window_minutes=args.rolling_minutes,
            mode=args.mode,
            settings=settings,
        )
        elapsed_ms = (time.perf_counter() - t0) * 1000.0

        window_end = datetime.fromisoformat(summary["window_end"])
        snap_query: dict[str, Any] = {"window_end": window_end}
        if args.feeder_id:
            snap_query["feeder_id"] = args.feeder_id
        if args.substation_id:
            snap_query["substation_id"] = args.substation_id

        risk_coll = get_risk_snapshots_collection(db=db, settings=settings)
        inc_coll = get_incidents_collection(db=db, settings=settings)

        idempotency: dict[str, Any] | None = None
        if args.verify_idempotency:
            snaps_before = risk_coll.count_documents(snap_query)
            incs_before = inc_coll.count_documents({"window_end": window_end})
            run_risk_pipeline(
                db,
                window_minutes=args.window_minutes,
                as_of=window_end,
                feeder_id=args.feeder_id,
                substation_id=args.substation_id,
                rolling_window_minutes=args.rolling_minutes,
                mode=args.mode,
                settings=settings,
            )
            snaps_after = risk_coll.count_documents(snap_query)
            incs_after = inc_coll.count_documents({"window_end": window_end})
            idempotency = {
                "snapshots_before": snaps_before,
                "snapshots_after": snaps_after,
                "incidents_before": incs_before,
                "incidents_after": incs_after,
                "passed": (snaps_before == snaps_after and incs_before == incs_after),
            }

        top_snapshots = list(
            risk_coll.find(snap_query, {"_id": 0})
            .sort([("risk_score", DESCENDING), ("asset_id", ASCENDING)])
            .limit(max(1, args.top))
        )
        inc_query: dict[str, Any] = {"status": {"$in": ["OPEN", "ACKNOWLEDGED"]}}
        if args.feeder_id:
            inc_query["feeder_id"] = args.feeder_id
        if args.substation_id:
            inc_query["substation_id"] = args.substation_id
        active_incidents = list(
            inc_coll.find(inc_query, {"_id": 0}).sort([("risk_score", DESCENDING), ("asset_id", ASCENDING)])
        )

        if args.json:
            payload = {
                "summary": summary,
                "elapsed_ms": round(elapsed_ms, 2),
                "idempotency": idempotency,
                "top_snapshots": top_snapshots,
                "active_incidents": active_incidents,
            }
            print(json.dumps(payload, indent=2, default=str))
        else:
            print(_render_report(summary, top_snapshots, active_incidents, elapsed_ms, idempotency))

        if idempotency is not None and not idempotency["passed"]:
            return 1
        return 0
    finally:
        if mock_client is not None:
            mock_client.close()
        else:
            close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
