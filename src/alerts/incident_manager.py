"""Idempotent incident evaluation, escalation, acknowledgement, and auto-resolution."""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from typing import Any

from pymongo import DESCENDING, ReplaceOne
from pymongo.database import Database

from src.config import GridSettings, get_settings
from src.db.connection import (
    close_mongo_client,
    execute_idempotent_replace_bulk,
    get_database,
    get_incidents_collection,
    get_risk_snapshots_collection,
)
from src.logging_utils import configure_logging, get_logger
from src.models import Incident, IncidentSeverity, IncidentStatus, RiskTier

logger = get_logger(__name__)


def _severity_for_tier(tier: RiskTier) -> IncidentSeverity | None:
    if tier == RiskTier.CRITICAL:
        return IncidentSeverity.CRITICAL
    if tier == RiskTier.HIGH:
        return IncidentSeverity.HIGH
    return None


def _build_deterministic_incident_id(
    asset_id: str,
    incident_type: str,
    window_end: datetime,
) -> str:
    day_key = window_end.astimezone(timezone.utc).strftime("%Y%m%d")
    driver_token = incident_type.upper().replace(" ", "_")
    return f"INC-{asset_id}-{driver_token}-{day_key}"


def _latest_snapshots_per_asset(
    db: Database[dict[str, Any]],
    settings: GridSettings,
    window_end: datetime | None = None,
    zone_type: str | None = None,
) -> list[dict[str, Any]]:
    query: dict[str, Any] = {}
    if window_end is not None:
        query["window_end"] = window_end.astimezone(timezone.utc)
    if zone_type:
        query["zone_type"] = zone_type

    docs = list(
        get_risk_snapshots_collection(db=db, settings=settings)
        .find(query, {"_id": 0})
        .sort([("window_end", DESCENDING), ("asset_id", 1)])
    )
    latest_by_asset: dict[str, dict[str, Any]] = {}
    for doc in docs:
        asset_id = doc["asset_id"]
        if asset_id not in latest_by_asset:
            latest_by_asset[asset_id] = doc
    return list(latest_by_asset.values())


def evaluate_incidents(
    db: Database[dict[str, Any]],
    settings: GridSettings | None = None,
    window_end: datetime | None = None,
    zone_type: str | None = None,
    include_moderate_warnings: bool = False,
) -> dict[str, Any]:
    """Evaluate risk_snapshots and idempotently upsert/resolve grid_incidents via ReplaceOne."""
    cfg = settings or get_settings()
    snapshots = _latest_snapshots_per_asset(db, cfg, window_end=window_end, zone_type=zone_type)
    if not snapshots:
        summary = {
            "evaluated_snapshots": 0,
            "opened_or_updated": 0,
            "resolved": 0,
            "active_critical": 0,
            "active_high": 0,
        }
        logger.info("No risk snapshots found for incident evaluation", extra=summary)
        return summary

    incidents_coll = get_incidents_collection(db=db, settings=cfg)
    now = datetime.now(timezone.utc)

    active_by_asset: dict[str, list[dict[str, Any]]] = {}
    for inc in incidents_coll.find(
        {"status": {"$in": [IncidentStatus.OPEN.value, IncidentStatus.ACKNOWLEDGED.value]}},
        {"_id": 0},
    ):
        active_by_asset.setdefault(inc["asset_id"], []).append(inc)

    ops: list[ReplaceOne[dict[str, Any]]] = []
    opened_or_updated = 0
    resolved = 0
    active_critical = 0
    active_high = 0

    for snap in snapshots:
        asset_id = snap["asset_id"]
        tier = RiskTier(snap["risk_tier"])
        severity = _severity_for_tier(tier)
        if severity is None and include_moderate_warnings and tier == RiskTier.MODERATE:
            severity = IncidentSeverity.WARNING

        snap_start = snap["window_start"]
        snap_end = snap["window_end"]
        if isinstance(snap_start, datetime) and snap_start.tzinfo is None:
            snap_start = snap_start.replace(tzinfo=timezone.utc)
        if isinstance(snap_end, datetime) and snap_end.tzinfo is None:
            snap_end = snap_end.replace(tzinfo=timezone.utc)

        existing_active = active_by_asset.get(asset_id, [])

        if severity is not None:
            incident_type = str(snap.get("dominant_driver") or "elevated_risk")
            matched_existing = next(
                (i for i in existing_active if i.get("incident_type") == incident_type),
                None,
            )
            if matched_existing is not None:
                incident_id = matched_existing["incident_id"]
                opened_at = matched_existing["opened_at"]
                status = IncidentStatus(matched_existing["status"])
                acknowledged_by = matched_existing.get("acknowledged_by")
            else:
                incident_id = _build_deterministic_incident_id(asset_id, incident_type, snap_end)
                prior = incidents_coll.find_one({"incident_id": incident_id}, {"_id": 0})
                opened_at = prior["opened_at"] if prior else snap_end
                status = (
                    IncidentStatus(prior["status"])
                    if prior and prior["status"] == IncidentStatus.ACKNOWLEDGED.value
                    else IncidentStatus.OPEN
                )
                acknowledged_by = prior.get("acknowledged_by") if prior else None

            oil_temp = snap.get("max_oil_temp_c")
            oil_text = f"{oil_temp:.1f}C" if oil_temp is not None else "n/a"
            summary_text = (
                f"{tier.value} grid risk ({snap['risk_score']:.1f}/100) on {snap['asset_name']} "
                f"[{snap['zone_type']} | {snap['feeder_id']}]: driver={incident_type}, "
                f"max_util={snap['max_utilization_pct']:.1f}%, "
                f"max_oil_temp={oil_text}, "
                f"v_dev={snap['max_voltage_dev_pu']:.4f}pu, "
                f"trips={snap['breaker_trips']}"
            )
            incident = Incident(
                incident_id=incident_id,
                asset_id=asset_id,
                asset_name=str(snap["asset_name"]),
                feeder_id=str(snap["feeder_id"]),
                substation_id=str(snap["substation_id"]),
                zone_type=str(snap["zone_type"]),
                incident_type=incident_type,
                severity=severity,
                status=status,
                risk_score=float(snap["risk_score"]),
                risk_tier=tier,
                dominant_driver=incident_type,
                summary=summary_text,
                window_start=snap_start,
                window_end=snap_end,
                opened_at=opened_at,
                updated_at=now,
                resolved_at=None,
                acknowledged_by=acknowledged_by,
            )
            ops.append(
                ReplaceOne({"incident_id": incident.incident_id}, incident.to_mongo_doc(), upsert=True)
            )
            opened_or_updated += 1
            if severity == IncidentSeverity.CRITICAL:
                active_critical += 1
            elif severity == IncidentSeverity.HIGH:
                active_high += 1
        else:
            for prior in existing_active:
                resolved_inc = Incident(
                    incident_id=prior["incident_id"],
                    asset_id=prior["asset_id"],
                    asset_name=prior["asset_name"],
                    feeder_id=prior["feeder_id"],
                    substation_id=prior["substation_id"],
                    zone_type=prior["zone_type"],
                    incident_type=prior["incident_type"],
                    severity=IncidentSeverity(prior["severity"]),
                    status=IncidentStatus.RESOLVED,
                    risk_score=float(snap["risk_score"]),
                    risk_tier=tier,
                    dominant_driver=str(snap.get("dominant_driver", "nominal")),
                    summary=f"Auto-resolved: risk normalized to {snap['risk_score']:.1f}/100 ({tier.value}).",
                    window_start=snap_start,
                    window_end=snap_end,
                    opened_at=prior["opened_at"],
                    updated_at=now,
                    resolved_at=snap_end,
                    acknowledged_by=prior.get("acknowledged_by"),
                )
                ops.append(
                    ReplaceOne(
                        {"incident_id": resolved_inc.incident_id},
                        resolved_inc.to_mongo_doc(),
                        upsert=True,
                    )
                )
                resolved += 1

    if ops:
        execute_idempotent_replace_bulk(incidents_coll, ops)

    summary = {
        "evaluated_snapshots": len(snapshots),
        "opened_or_updated": opened_or_updated,
        "resolved": resolved,
        "active_critical": active_critical,
        "active_high": active_high,
    }
    logger.info("Incident evaluation completed", extra=summary)
    return summary


def acknowledge_incident(
    db: Database[dict[str, Any]],
    incident_id: str,
    operator: str,
    settings: GridSettings | None = None,
) -> bool:
    """Mark an OPEN incident as ACKNOWLEDGED by a control-room operator."""
    cfg = settings or get_settings()
    res = get_incidents_collection(db=db, settings=cfg).update_one(
        {"incident_id": incident_id, "status": IncidentStatus.OPEN.value},
        {
            "$set": {
                "status": IncidentStatus.ACKNOWLEDGED.value,
                "acknowledged_by": operator,
                "updated_at": datetime.now(timezone.utc),
            }
        },
    )
    updated = res.modified_count > 0
    logger.info(
        "Incident acknowledgement attempted",
        extra={"incident_id": incident_id, "operator": operator, "updated": updated},
    )
    return updated


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Evaluate MongoDB risk_snapshots and manage grid_incidents idempotently."
    )
    parser.add_argument(
        "--zone-type",
        choices=["residential", "commercial", "industrial"],
        default=None,
        help="Optional zone filter.",
    )
    parser.add_argument(
        "--include-moderate",
        action="store_true",
        help="Also emit WARNING incidents for MODERATE risk tier snapshots.",
    )
    parser.add_argument("--acknowledge", type=str, default=None, help="Acknowledge OPEN incident_id.")
    parser.add_argument("--operator", type=str, default="control-room", help="Operator ID for --acknowledge.")
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(
        level=settings.log_level,
        log_format=args.log_format or settings.log_format,
    )
    try:
        db = get_database(settings)
        if args.acknowledge:
            ok = acknowledge_incident(db, args.acknowledge, args.operator, settings)
            print(json.dumps({"incident_id": args.acknowledge, "acknowledged": ok}, indent=2))
            return 0 if ok else 1

        summary = evaluate_incidents(
            db=db,
            settings=settings,
            zone_type=args.zone_type,
            include_moderate_warnings=args.include_moderate,
        )
        print(json.dumps(summary, indent=2))
        return 0
    finally:
        close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
