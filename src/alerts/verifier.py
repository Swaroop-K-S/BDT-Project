"""Closed-loop incident auto-verification and SLA escalation engine.

Runs after every risk aggregation cycle to close the operational loop:
1. Hysteresis auto-resolution: when an active incident's asset returns to NORMAL
   (``risk_score < VERIFY_NORMAL_RISK_THRESHOLD``, default ``45.0``) for ``N``
   consecutive distinct snapshot windows (default ``2``), transitions the incident
   to ``RESOLVED`` with ``resolved_at``, ``verification_readings``, and
   ``auto_verified=True``.
2. SLA escalation: if an incident stays ``OPEN`` past ``SLA_ACK_SECONDS``
   (default ``60s``) without acknowledgement, transitions to ``ESCALATED``
   (``escalation_level = 2``).
3. Failed-fix escalation: if an incident is in ``VERIFYING`` (crew marked fix
   applied) but telemetry stays ``HIGH``/``CRITICAL`` past ``VERIFY_TIMEOUT_SECONDS``
   (default ``45s``), transitions to ``ESCALATED`` (``escalation_level = 2``).
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any

from pymongo import DESCENDING
from pymongo.database import Database

from src.alerts.incident_manager import (
    ACTIVE_INCIDENT_STATUSES,
    _ensure_utc,
    resolve_oncall_contacts,
)
from src.config import GridSettings, get_settings
from src.db.connection import (
    close_mongo_client,
    get_database,
    get_incidents_collection,
    get_risk_snapshots_collection,
)
from src.logging_utils import configure_logging, get_logger
from src.models import IncidentStatus

logger = get_logger(__name__)


def _snapshot_window_key(snap: dict[str, Any]) -> str:
    we = snap.get("window_end")
    if isinstance(we, datetime):
        return _ensure_utc(we, datetime.now(timezone.utc)).isoformat()
    return str(we or "")


def _is_high_or_critical(snap: dict[str, Any], normal_threshold: float) -> bool:
    level = str(snap.get("risk_level") or snap.get("risk_tier") or "").upper()
    if level in {"HIGH", "CRITICAL"}:
        return True
    return float(snap.get("risk_score", 0.0)) >= normal_threshold


def verify_active_incidents(
    db: Database[dict[str, Any]],
    *,
    settings: GridSettings | None = None,
    now: datetime | None = None,
    normal_risk_threshold: float | None = None,
    consecutive_windows: int | None = None,
    sla_ack_seconds: int | None = None,
    verify_timeout_seconds: int | None = None,
    on_transition: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Verify all active incidents against latest risk_snapshots and enforce SLA / hysteresis."""
    cfg = settings or get_settings()
    ts_now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    threshold = (
        float(normal_risk_threshold)
        if normal_risk_threshold is not None
        else float(cfg.verify_normal_risk_threshold)
    )
    required_windows = (
        int(consecutive_windows)
        if consecutive_windows is not None
        else int(cfg.verify_consecutive_windows)
    )
    ack_sla = int(sla_ack_seconds) if sla_ack_seconds is not None else int(cfg.sla_ack_seconds)
    verify_timeout = (
        int(verify_timeout_seconds)
        if verify_timeout_seconds is not None
        else int(cfg.verify_timeout_seconds)
    )

    inc_coll = get_incidents_collection(db=db, settings=cfg)
    risk_coll = get_risk_snapshots_collection(db=db, settings=cfg)

    active_incidents = list(
        inc_coll.find({"status": {"$in": list(ACTIVE_INCIDENT_STATUSES)}}, {"_id": 0})
    )

    resolved_ids: list[str] = []
    escalated_ids: list[str] = []
    progressed_ids: list[str] = []
    transitions: list[dict[str, Any]] = []

    for inc in active_incidents:
        incident_id = str(inc["incident_id"])
        asset_id = str(inc["asset_id"])
        status = str(inc.get("status", IncidentStatus.OPEN.value))

        latest_snap = risk_coll.find_one(
            {"asset_id": asset_id},
            {"_id": 0},
            sort=[("window_end", DESCENDING), ("computed_at", DESCENDING)],
        )
        if latest_snap is None:
            continue

        risk_score = float(latest_snap.get("risk_score", 0.0))
        risk_level = str(latest_snap.get("risk_level") or latest_snap.get("risk_tier") or "NORMAL")
        win_key = _snapshot_window_key(latest_snap)
        prev_readings = list(inc.get("verification_readings") or [])
        prev_count = int(inc.get("consecutive_normal_windows", 0))

        # 1. Hysteresis auto-resolution check: asset returned to NORMAL (risk_score < threshold)
        if risk_score < threshold:
            already_counted = any(r.get("window_end") == win_key for r in prev_readings)
            if already_counted:
                new_count = prev_count
                new_readings = prev_readings
            else:
                new_count = prev_count + 1
                reading_entry = {
                    "window_end": win_key,
                    "risk_score": round(risk_score, 2),
                    "risk_level": risk_level,
                    "max_utilization_pct": latest_snap.get("max_utilization_pct"),
                    "max_oil_temp_c": latest_snap.get("max_oil_temp_c"),
                    "verified_at": ts_now.isoformat(),
                }
                new_readings = (prev_readings + [reading_entry])[-max(required_windows, 5) :]

            if new_count >= required_windows:
                summary_msg = (
                    f"Auto-verified RESOLVED after {new_count}/{required_windows} consecutive NORMAL windows "
                    f"(latest risk_score={risk_score:.1f} < {threshold:.1f})."
                )
                update_doc = {
                    "status": IncidentStatus.RESOLVED.value,
                    "risk_score": risk_score,
                    "risk_level": "NORMAL",
                    "risk_tier": "LOW",
                    "resolved_at": ts_now,
                    "updated_at": ts_now,
                    "auto_verified": True,
                    "consecutive_normal_windows": new_count,
                    "verification_readings": new_readings,
                    "summary": summary_msg,
                }
                inc_coll.update_one({"incident_id": incident_id}, {"$set": update_doc})
                updated = {**inc, **update_doc}
                resolved_ids.append(incident_id)
                event = {
                    "event": "auto_resolved",
                    "incident_id": incident_id,
                    "asset_id": asset_id,
                    "incident": updated,
                    "reason": summary_msg,
                }
                transitions.append(event)
                if on_transition is not None:
                    on_transition(event)
            elif not already_counted:
                inc_coll.update_one(
                    {"incident_id": incident_id},
                    {
                        "$set": {
                            "consecutive_normal_windows": new_count,
                            "verification_readings": new_readings,
                            "risk_score": risk_score,
                            "updated_at": ts_now,
                        }
                    },
                )
                progressed_ids.append(incident_id)
            continue

        # 2. Telemetry is NOT normal -> reset hysteresis counter & check SLA / verify timeout
        reset_needed = prev_count > 0
        opened_at = _ensure_utc(inc.get("opened_at"), ts_now)
        verifying_started_at = (
            _ensure_utc(inc.get("verifying_started_at"), ts_now)
            if inc.get("verifying_started_at")
            else None
        )

        escalation_event_name: str | None = None
        escalation_reason: str | None = None

        if (
            status == IncidentStatus.VERIFYING.value
            and verifying_started_at is not None
            and _is_high_or_critical(latest_snap, threshold)
            and (ts_now - verifying_started_at).total_seconds() >= verify_timeout
        ):
            escalation_event_name = "verify_failed_escalated"
            elapsed = int((ts_now - verifying_started_at).total_seconds())
            escalation_reason = (
                f"Fix verification FAILED after {elapsed}s (timeout {verify_timeout}s): "
                f"telemetry remained {risk_level} ({risk_score:.1f}/100)."
            )
        elif (
            status == IncidentStatus.OPEN.value
            and (ts_now - opened_at).total_seconds() >= ack_sla
        ):
            escalation_event_name = "sla_escalated"
            elapsed = int((ts_now - opened_at).total_seconds())
            escalation_reason = (
                f"Acknowledgement SLA breached ({elapsed}s >= {ack_sla}s): "
                f"incident remained OPEN with risk {risk_score:.1f}/100."
            )

        if escalation_event_name is not None and escalation_reason is not None:
            new_level = max(2, int(inc.get("escalation_level", 1)))
            tier2_contacts = resolve_oncall_contacts(
                db,
                substation_id=inc.get("substation_id"),
                zone_type=inc.get("zone_type"),
                tier=2,
                settings=cfg,
            )
            assigned_t2 = tier2_contacts[0]["contact_id"] if tier2_contacts else inc.get("assigned_contact_id")
            update_doc = {
                "status": IncidentStatus.ESCALATED.value,
                "escalation_level": new_level,
                "escalated_at": ts_now,
                "escalation_reason": escalation_reason,
                "assigned_contact_id": assigned_t2,
                "consecutive_normal_windows": 0,
                "risk_score": risk_score,
                "risk_level": risk_level,
                "updated_at": ts_now,
            }
            inc_coll.update_one({"incident_id": incident_id}, {"$set": update_doc})
            updated = {**inc, **update_doc}
            escalated_ids.append(incident_id)
            event = {
                "event": escalation_event_name,
                "incident_id": incident_id,
                "asset_id": asset_id,
                "incident": updated,
                "reason": escalation_reason,
            }
            transitions.append(event)
            if on_transition is not None:
                on_transition(event)
        elif reset_needed:
            inc_coll.update_one(
                {"incident_id": incident_id},
                {
                    "$set": {
                        "consecutive_normal_windows": 0,
                        "risk_score": risk_score,
                        "updated_at": ts_now,
                    }
                },
            )

    summary = {
        "checked_active": len(active_incidents),
        "auto_resolved_count": len(resolved_ids),
        "escalated_count": len(escalated_ids),
        "progressed_normal_count": len(progressed_ids),
        "resolved_ids": resolved_ids,
        "escalated_ids": escalated_ids,
        "transitions": [
            {"event": t["event"], "incident_id": t["incident_id"], "reason": t["reason"]}
            for t in transitions
        ],
        "thresholds": {
            "normal_risk_threshold": threshold,
            "consecutive_windows": required_windows,
            "sla_ack_seconds": ack_sla,
            "verify_timeout_seconds": verify_timeout,
        },
    }
    logger.info("Incident verification pass completed", extra={k: v for k, v in summary.items() if k != "transitions"})
    return summary


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run closed-loop incident auto-verification and SLA escalation."
    )
    parser.add_argument("--normal-threshold", type=float, default=None, help="Risk score < threshold counts as NORMAL.")
    parser.add_argument("--consecutive-windows", type=int, default=None, help="Consecutive NORMAL windows to resolve.")
    parser.add_argument("--sla-ack-seconds", type=int, default=None, help="OPEN unacknowledged SLA seconds.")
    parser.add_argument("--verify-timeout-seconds", type=int, default=None, help="VERIFYING timeout seconds.")
    parser.add_argument("--in-memory", action="store_true", help="Run against in-memory mongomock.")
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)

    mock_client: Any = None
    try:
        if args.in_memory:
            import mongomock

            mock_client = mongomock.MongoClient(tz_aware=True)
            db = mock_client[settings.mongodb_db]
        else:
            db = get_database(settings)

        summary = verify_active_incidents(
            db,
            settings=settings,
            normal_risk_threshold=args.normal_threshold,
            consecutive_windows=args.consecutive_windows,
            sla_ack_seconds=args.sla_ack_seconds,
            verify_timeout_seconds=args.verify_timeout_seconds,
        )
        print(json.dumps(summary, indent=2, default=str))
        return 0
    finally:
        if mock_client is not None:
            mock_client.close()
        else:
            close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
