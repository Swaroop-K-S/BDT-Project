"""Idempotent incident evaluation, closed-loop state transitions, and on-call routing."""

from __future__ import annotations

import argparse
import hashlib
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
    get_oncall_contacts_collection,
    get_risk_snapshots_collection,
)
from src.logging_utils import configure_logging, get_logger
from src.models import Incident, IncidentSeverity, IncidentStatus, RiskTier

logger = get_logger(__name__)

ACTIVE_INCIDENT_STATUSES: tuple[str, ...] = (
    IncidentStatus.OPEN.value,
    IncidentStatus.ACKNOWLEDGED.value,
    IncidentStatus.VERIFYING.value,
    IncidentStatus.ESCALATED.value,
)
PRESERVED_ACTIVE_STATUSES: frozenset[str] = frozenset(
    {
        IncidentStatus.ACKNOWLEDGED.value,
        IncidentStatus.VERIFYING.value,
        IncidentStatus.ESCALATED.value,
    }
)

_LEVEL_TO_TIER = {
    "NORMAL": RiskTier.LOW,
    "WATCH": RiskTier.MODERATE,
    "HIGH": RiskTier.HIGH,
    "CRITICAL": RiskTier.CRITICAL,
}
_TIER_TO_LEVEL = {
    RiskTier.LOW: "NORMAL",
    RiskTier.MODERATE: "WATCH",
    RiskTier.HIGH: "HIGH",
    RiskTier.CRITICAL: "CRITICAL",
}


def make_short_id(incident_id: str) -> str:
    """Derive a deterministic 10-char hex short_id so Telegram callback_data stays << 64 bytes."""
    return hashlib.sha256(incident_id.encode("utf-8")).hexdigest()[:10]


def _severity_for_tier(tier: RiskTier) -> IncidentSeverity | None:
    if tier == RiskTier.CRITICAL:
        return IncidentSeverity.CRITICAL
    if tier == RiskTier.HIGH:
        return IncidentSeverity.HIGH
    return None


def _resolve_tier_and_level(snap: dict[str, Any]) -> tuple[RiskTier, str]:
    """Normalize either risk_level (NORMAL/WATCH/HIGH/CRITICAL) or risk_tier (LOW/MODERATE/HIGH/CRITICAL)."""
    raw_level = snap.get("risk_level")
    if isinstance(raw_level, str) and raw_level.upper() in _LEVEL_TO_TIER:
        level = raw_level.upper()
        return _LEVEL_TO_TIER[level], level
    tier = RiskTier(snap.get("risk_tier", RiskTier.LOW.value))
    return tier, _TIER_TO_LEVEL[tier]


def _ensure_utc(value: Any, fallback: datetime) -> datetime:
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)
    return fallback


def _build_deterministic_incident_id(
    asset_id: str,
    incident_type: str,
    window_end: datetime,
) -> str:
    day_key = window_end.astimezone(timezone.utc).strftime("%Y%m%d")
    driver_token = incident_type.upper().replace(" ", "_")
    return f"INC-{asset_id}-{driver_token}-{day_key}"


def resolve_oncall_contacts(
    db: Database[dict[str, Any]],
    *,
    substation_id: str | None = None,
    zone_type: str | None = None,
    tier: int = 1,
    settings: GridSettings | None = None,
) -> list[dict[str, Any]]:
    """Resolve active on-call contacts for an incident's substation/zone and escalation tier.

    Resolution priority:
    1. Exact ``(substation_id, tier)`` match in ``oncall_contacts``.
    2. Fallback ``(zone_type, tier)`` match.
    3. Fallback global default ``(substation_id=None, zone_type=None, tier)``.
    4. Synthetic env-backed default contact when ``oncall_contacts`` is empty.
    """
    cfg = settings or get_settings()
    coll = get_oncall_contacts_collection(db=db, settings=cfg)

    if substation_id:
        hits = list(
            coll.find({"substation_id": substation_id, "tier": tier, "active": True}, {"_id": 0})
        )
        if hits:
            return hits

    if zone_type:
        hits = list(
            coll.find({"zone_type": zone_type, "tier": tier, "active": True}, {"_id": 0})
        )
        if hits:
            return hits

    defaults = list(
        coll.find({"substation_id": None, "zone_type": None, "tier": tier, "active": True}, {"_id": 0})
    )
    if defaults:
        return defaults

    # Graceful fallback when oncall_contacts has not been seeded yet
    chat_id = cfg.telegram_tier1_chat_id if tier == 1 else cfg.telegram_tier2_chat_id
    ntfy_topic = cfg.ntfy_tier1_topic if tier == 1 else cfg.ntfy_tier2_topic
    email = cfg.oncall_tier1_email if tier == 1 else cfg.oncall_tier2_email
    role = "Field Engineer" if tier == 1 else "Control Room Manager"
    return [
        {
            "contact_id": f"ENV-DEFAULT-T{tier}",
            "substation_id": substation_id,
            "zone_type": zone_type,
            "tier": tier,
            "name": f"Default Tier {tier} {role}",
            "role": role,
            "ntfy_topic": ntfy_topic,
            "email": email,
            "telegram_chat_id": chat_id,
            "authorized_user_ids": cfg.parsed_authorized_user_ids(),
            "active": True,
        }
    ]


def find_incident_by_id(
    db: Database[dict[str, Any]],
    identifier: str,
    settings: GridSettings | None = None,
) -> dict[str, Any] | None:
    """Look up an incident by either full ``incident_id`` or compact ``short_id``."""
    cfg = settings or get_settings()
    coll = get_incidents_collection(db=db, settings=cfg)
    doc = coll.find_one({"incident_id": identifier}, {"_id": 0})
    if doc is not None:
        return doc
    return coll.find_one({"short_id": identifier}, {"_id": 0})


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


def _plan_snapshot_incident_ops(
    snap: dict[str, Any],
    *,
    db: Database[dict[str, Any]],
    settings: GridSettings,
    existing_active: list[dict[str, Any]],
    incidents_coll: Any,
    now: datetime,
    include_moderate_warnings: bool = False,
    auto_resolve_immediately: bool = True,
) -> tuple[list[ReplaceOne[dict[str, Any]]], dict[str, Any]]:
    """Build idempotent ReplaceOne operations for a single risk_snapshots document."""
    asset_id = str(snap["asset_id"])
    tier, risk_level = _resolve_tier_and_level(snap)
    severity = _severity_for_tier(tier)
    if severity is None and include_moderate_warnings and tier == RiskTier.MODERATE:
        severity = IncidentSeverity.WARNING

    snap_end = _ensure_utc(snap.get("window_end"), now)
    snap_start = _ensure_utc(snap.get("window_start"), snap_end)

    ops: list[ReplaceOne[dict[str, Any]]] = []
    if severity is not None:
        incident_type = str(snap.get("dominant_driver") or "elevated_risk")
        matched_existing = next(
            (i for i in existing_active if i.get("incident_type") == incident_type),
            existing_active[0] if existing_active else None,
        )
        prior: dict[str, Any] | None = matched_existing
        if matched_existing is not None:
            incident_id = matched_existing["incident_id"]
            opened_at = _ensure_utc(matched_existing.get("opened_at"), snap_end)
            status = IncidentStatus(matched_existing["status"])
        else:
            incident_id = _build_deterministic_incident_id(asset_id, incident_type, snap_end)
            prior = incidents_coll.find_one({"incident_id": incident_id}, {"_id": 0})
            opened_at = _ensure_utc(prior.get("opened_at"), snap_end) if prior else snap_end
            prior_status = prior.get("status") if prior else None
            status = (
                IncidentStatus(prior_status)
                if prior_status in PRESERVED_ACTIVE_STATUSES
                else IncidentStatus.OPEN
            )

        short_id = (prior.get("short_id") if prior else None) or make_short_id(incident_id)
        escalation_level = int(prior.get("escalation_level", 1)) if prior else 1
        contacts = resolve_oncall_contacts(
            db,
            substation_id=str(snap.get("substation_id", "")),
            zone_type=str(snap.get("zone_type", "")),
            tier=min(2, max(1, escalation_level)),
            settings=settings,
        )
        assigned_contact_id = (
            (prior.get("assigned_contact_id") if prior else None)
            or (contacts[0]["contact_id"] if contacts else None)
        )

        oil_temp = snap.get("max_oil_temp_c")
        oil_text = f"{float(oil_temp):.1f}C" if oil_temp is not None else "n/a"
        max_util = float(snap.get("max_utilization_pct", float(snap.get("load_utilization_ratio", 0.0)) * 100.0))
        v_dev = float(snap.get("max_voltage_dev_pu", 0.0))
        trips = int(snap.get("breaker_trips", 0))
        reasons = list(snap.get("triggered_reasons") or [])
        if reasons:
            summary_text = (
                f"{risk_level} grid risk ({float(snap['risk_score']):.1f}/100) on "
                f"{snap.get('asset_name', asset_id)} [{snap.get('zone_type', 'unknown')} | "
                f"{snap.get('feeder_id', 'UNKNOWN')}]: " + "; ".join(str(r) for r in reasons)
            )
        else:
            summary_text = (
                f"{tier.value} grid risk ({float(snap['risk_score']):.1f}/100) on "
                f"{snap.get('asset_name', asset_id)} [{snap.get('zone_type', 'unknown')} | "
                f"{snap.get('feeder_id', 'UNKNOWN')}]: driver={incident_type}, "
                f"max_util={max_util:.1f}%, max_oil_temp={oil_text}, "
                f"v_dev={v_dev:.4f}pu, trips={trips}"
            )

        incident = Incident(
            incident_id=incident_id,
            short_id=short_id,
            asset_id=asset_id,
            asset_name=str(snap.get("asset_name", asset_id)),
            feeder_id=str(snap.get("feeder_id", "UNKNOWN")),
            substation_id=str(snap.get("substation_id", "UNKNOWN")),
            zone_type=str(snap.get("zone_type", "unknown")),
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
            acknowledged_by=prior.get("acknowledged_by") if prior else None,
            acknowledged_at=(
                _ensure_utc(prior["acknowledged_at"], now)
                if prior and prior.get("acknowledged_at")
                else None
            ),
            fix_applied_by=prior.get("fix_applied_by") if prior else None,
            verifying_started_at=(
                _ensure_utc(prior["verifying_started_at"], now)
                if prior and prior.get("verifying_started_at")
                else None
            ),
            escalated_at=(
                _ensure_utc(prior["escalated_at"], now)
                if prior and prior.get("escalated_at")
                else None
            ),
            escalation_level=escalation_level,
            escalation_reason=prior.get("escalation_reason") if prior else None,
            auto_verified=False,
            consecutive_normal_windows=0,
            verification_readings=list(prior.get("verification_readings") or []) if prior else [],
            assigned_contact_id=assigned_contact_id,
            telegram_message_refs=list(prior.get("telegram_message_refs") or []) if prior else [],
        )
        doc = incident.to_mongo_doc()
        doc["risk_level"] = risk_level
        if reasons:
            doc["triggered_reasons"] = reasons
        if snap.get("recommended_action"):
            doc["recommended_action"] = str(snap["recommended_action"])
        ops.append(ReplaceOne({"incident_id": incident.incident_id}, doc, upsert=True))
        return ops, {
            "action": "opened_or_updated",
            "incident_id": incident.incident_id,
            "short_id": short_id,
            "severity": severity.value,
            "status": status.value,
            "risk_level": risk_level,
        }

    if not auto_resolve_immediately:
        return ops, {"action": "deferred_to_verifier", "risk_level": risk_level}

    resolved_ids: list[str] = []
    for prior in existing_active:
        resolved_inc = Incident(
            incident_id=prior["incident_id"],
            short_id=prior.get("short_id") or make_short_id(prior["incident_id"]),
            asset_id=prior["asset_id"],
            asset_name=prior["asset_name"],
            feeder_id=prior["feeder_id"],
            substation_id=prior["substation_id"],
            zone_type=prior["zone_type"],
            incident_type=prior["incident_type"],
            severity=IncidentSeverity(prior["severity"]),
            status=IncidentStatus.RESOLVED,
            risk_score=float(snap.get("risk_score", 0.0)),
            risk_tier=tier,
            dominant_driver=str(snap.get("dominant_driver", "nominal")),
            summary=f"Auto-resolved: risk normalized to {float(snap.get('risk_score', 0.0)):.1f}/100 ({tier.value}).",
            window_start=snap_start,
            window_end=snap_end,
            opened_at=_ensure_utc(prior.get("opened_at"), snap_end),
            updated_at=now,
            resolved_at=snap_end,
            acknowledged_by=prior.get("acknowledged_by"),
            fix_applied_by=prior.get("fix_applied_by"),
            escalation_level=int(prior.get("escalation_level", 1)),
            auto_verified=True,
            consecutive_normal_windows=int(prior.get("consecutive_normal_windows", 0)) + 1,
            verification_readings=list(prior.get("verification_readings") or []),
            assigned_contact_id=prior.get("assigned_contact_id"),
            telegram_message_refs=list(prior.get("telegram_message_refs") or []),
        )
        doc = resolved_inc.to_mongo_doc()
        doc["risk_level"] = risk_level
        ops.append(ReplaceOne({"incident_id": resolved_inc.incident_id}, doc, upsert=True))
        resolved_ids.append(resolved_inc.incident_id)

    return ops, {
        "action": "resolved" if resolved_ids else "ignored",
        "resolved_ids": resolved_ids,
        "risk_level": risk_level,
    }


def process_snapshot_event(
    db: Database[dict[str, Any]],
    snapshot: dict[str, Any],
    *,
    settings: GridSettings | None = None,
    include_moderate_warnings: bool = False,
    auto_resolve_immediately: bool = True,
) -> dict[str, Any]:
    """Route a single risk_snapshots event idempotently through incident_manager logic."""
    cfg = settings or get_settings()
    asset_id = snapshot.get("asset_id")
    if not asset_id:
        return {"action": "ignored", "reason": "missing_asset_id"}

    incidents_coll = get_incidents_collection(db=db, settings=cfg)
    existing_active = list(
        incidents_coll.find(
            {"asset_id": asset_id, "status": {"$in": list(ACTIVE_INCIDENT_STATUSES)}},
            {"_id": 0},
        )
    )
    now = datetime.now(timezone.utc)
    ops, outcome = _plan_snapshot_incident_ops(
        snapshot,
        db=db,
        settings=cfg,
        existing_active=existing_active,
        incidents_coll=incidents_coll,
        now=now,
        include_moderate_warnings=include_moderate_warnings,
        auto_resolve_immediately=auto_resolve_immediately,
    )
    if ops:
        outcome["write_stats"] = execute_idempotent_replace_bulk(incidents_coll, ops)
    logger.info(
        "Processed snapshot event via incident manager",
        extra={"asset_id": asset_id, **outcome},
    )
    return outcome


def evaluate_incidents(
    db: Database[dict[str, Any]],
    settings: GridSettings | None = None,
    window_end: datetime | None = None,
    zone_type: str | None = None,
    include_moderate_warnings: bool = False,
    auto_resolve_immediately: bool = True,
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
        {"status": {"$in": list(ACTIVE_INCIDENT_STATUSES)}},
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
        snap_ops, outcome = _plan_snapshot_incident_ops(
            snap,
            db=db,
            settings=cfg,
            existing_active=active_by_asset.get(asset_id, []),
            incidents_coll=incidents_coll,
            now=now,
            include_moderate_warnings=include_moderate_warnings,
            auto_resolve_immediately=auto_resolve_immediately,
        )
        ops.extend(snap_ops)
        if outcome["action"] == "opened_or_updated":
            opened_or_updated += 1
            if outcome["severity"] == IncidentSeverity.CRITICAL.value:
                active_critical += 1
            elif outcome["severity"] == IncidentSeverity.HIGH.value:
                active_high += 1
        elif outcome["action"] == "resolved":
            resolved += len(outcome.get("resolved_ids", []))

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


# --------------------------------------------------------------------------------------
# Closed-Loop Operator State Transitions (Dashboard / CLI / Telegram Inline Buttons)
# --------------------------------------------------------------------------------------


def acknowledge_incident(
    db: Database[dict[str, Any]],
    incident_id: str,
    operator: str,
    settings: GridSettings | None = None,
) -> bool:
    """Transition an OPEN or ESCALATED incident to ACKNOWLEDGED (accepts incident_id or short_id)."""
    cfg = settings or get_settings()
    target = find_incident_by_id(db, incident_id, cfg)
    if target is None or target.get("status") not in {
        IncidentStatus.OPEN.value,
        IncidentStatus.ESCALATED.value,
    }:
        return False

    now = datetime.now(timezone.utc)
    res = get_incidents_collection(db=db, settings=cfg).update_one(
        {
            "incident_id": target["incident_id"],
            "status": {"$in": [IncidentStatus.OPEN.value, IncidentStatus.ESCALATED.value]},
        },
        {
            "$set": {
                "status": IncidentStatus.ACKNOWLEDGED.value,
                "acknowledged_by": operator,
                "acknowledged_at": now,
                "updated_at": now,
            }
        },
    )
    updated = res.modified_count > 0
    logger.info(
        "Incident acknowledgement attempted",
        extra={"incident_id": target["incident_id"], "operator": operator, "updated": updated},
    )
    return updated


def mark_fix_applied(
    db: Database[dict[str, Any]],
    incident_id: str,
    operator: str,
    settings: GridSettings | None = None,
    *,
    now: datetime | None = None,
) -> bool:
    """Transition an active incident into VERIFYING so telemetry auto-verification can confirm the fix."""
    cfg = settings or get_settings()
    target = find_incident_by_id(db, incident_id, cfg)
    if target is None or target.get("status") not in {
        IncidentStatus.OPEN.value,
        IncidentStatus.ACKNOWLEDGED.value,
        IncidentStatus.ESCALATED.value,
    }:
        return False

    ts = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    update_fields: dict[str, Any] = {
        "status": IncidentStatus.VERIFYING.value,
        "fix_applied_by": operator,
        "verifying_started_at": ts,
        "consecutive_normal_windows": 0,
        "updated_at": ts,
    }
    if not target.get("acknowledged_by"):
        update_fields["acknowledged_by"] = operator
        update_fields["acknowledged_at"] = ts

    res = get_incidents_collection(db=db, settings=cfg).update_one(
        {"incident_id": target["incident_id"], "status": {"$in": list(ACTIVE_INCIDENT_STATUSES)}},
        {"$set": update_fields},
    )
    updated = res.modified_count > 0
    logger.info(
        "Incident marked fix applied -> VERIFYING",
        extra={"incident_id": target["incident_id"], "operator": operator, "updated": updated},
    )
    return updated


def escalate_incident(
    db: Database[dict[str, Any]],
    incident_id: str,
    actor: str,
    reason: str = "Manual operator escalation",
    settings: GridSettings | None = None,
    *,
    target_tier: int = 2,
    now: datetime | None = None,
) -> bool:
    """Transition an active incident to ESCALATED and bump escalation_level to Tier 2."""
    cfg = settings or get_settings()
    target = find_incident_by_id(db, incident_id, cfg)
    if target is None or target.get("status") == IncidentStatus.RESOLVED.value:
        return False

    ts = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    new_level = max(int(target.get("escalation_level", 1)), target_tier)
    contacts = resolve_oncall_contacts(
        db,
        substation_id=target.get("substation_id"),
        zone_type=target.get("zone_type"),
        tier=min(2, new_level),
        settings=cfg,
    )
    assigned = contacts[0]["contact_id"] if contacts else target.get("assigned_contact_id")

    res = get_incidents_collection(db=db, settings=cfg).update_one(
        {"incident_id": target["incident_id"], "status": {"$ne": IncidentStatus.RESOLVED.value}},
        {
            "$set": {
                "status": IncidentStatus.ESCALATED.value,
                "escalation_level": new_level,
                "escalated_at": ts,
                "escalation_reason": f"{reason} (by {actor})",
                "assigned_contact_id": assigned,
                "updated_at": ts,
            }
        },
    )
    updated = res.modified_count > 0
    logger.warning(
        "Incident escalated to Tier 2",
        extra={
            "incident_id": target["incident_id"],
            "actor": actor,
            "escalation_level": new_level,
            "reason": reason,
            "updated": updated,
        },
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
    parser.add_argument("--acknowledge", type=str, default=None, help="Acknowledge incident_id or short_id.")
    parser.add_argument("--mark-fix", type=str, default=None, help="Mark fix applied -> VERIFYING.")
    parser.add_argument("--escalate", type=str, default=None, help="Escalate incident to Tier 2.")
    parser.add_argument("--operator", type=str, default="control-room", help="Operator ID for actions.")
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
        if args.mark_fix:
            ok = mark_fix_applied(db, args.mark_fix, args.operator, settings)
            print(json.dumps({"incident_id": args.mark_fix, "verifying": ok}, indent=2))
            return 0 if ok else 1
        if args.escalate:
            ok = escalate_incident(db, args.escalate, args.operator, settings=settings)
            print(json.dumps({"incident_id": args.escalate, "escalated": ok}, indent=2))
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
