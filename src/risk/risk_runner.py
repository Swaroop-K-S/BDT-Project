"""Execution runner and idempotent persistence for MongoDB risk snapshots.

Executes both:
- Standard windowed aggregation (``run_risk_aggregation``: ``$group`` + ``$lookup`` + ``$merge``).
- Rolling-slope assessment (``run_risk_pipeline``: ``$setWindowFields`` + ``$lookup`` + ``$merge``
  plus active ``HIGH``/``CRITICAL`` incident synchronization into ``grid_incidents``).
"""

from __future__ import annotations

import argparse
import json
import math
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any, Literal

from pymongo import ASCENDING, DESCENDING, ReplaceOne
from pymongo.database import Database

from src.alerts.incident_manager import (
    ACTIVE_INCIDENT_STATUSES,
    PRESERVED_ACTIVE_STATUSES,
    make_short_id,
    resolve_oncall_contacts,
)
from src.config import GridSettings, get_settings
from src.db.connection import (
    close_mongo_client,
    execute_idempotent_replace_bulk,
    get_database,
    get_incidents_collection,
    get_risk_snapshots_collection,
    get_telemetry_collection,
    get_topology_collection,
)
from src.logging_utils import configure_logging, get_logger
from src.models import IncidentSeverity, IncidentStatus, RiskSnapshot
from src.risk.pipeline_builder import (
    build_distinct_metadata_pipeline,
    build_risk_aggregation_pipeline,
    build_risk_pipeline,
)
from src.risk.scoring import (
    LEVEL_TO_TIER,
    evaluate_asset_risk,
    score_windowed_asset_metrics,
)

logger = get_logger(__name__)

AggregationMode = Literal["auto", "merge", "bulk_upsert"]
ExecutionMode = Literal["auto", "merge", "python_fallback"]


def _is_mongomock_db(db: Database[dict[str, Any]]) -> bool:
    if getattr(db, "is_mirror_only", False):
        return True
    primary = getattr(db, "primary_db", None)
    if primary is not None:
        return type(primary).__module__.startswith("mongomock")
    return type(db).__module__.startswith("mongomock")


def fetch_distinct_metadata_values(
    db: Database[dict[str, Any]],
    field: str,
    *,
    filters: dict[str, Any] | None = None,
    settings: GridSettings | None = None,
) -> list[str]:
    """Query unique Time Series ``metaField`` values via ``$group`` (never ``distinct()``)."""
    cfg = settings or get_settings()
    pipeline = build_distinct_metadata_pipeline(field, filters=filters)
    rows = list(get_telemetry_collection(db=db, settings=cfg).aggregate(pipeline))
    return [str(r["_id"]) for r in rows if r.get("_id") is not None]


def ensure_risk_merge_index(
    db: Database[dict[str, Any]],
    settings: GridSettings | None = None,
) -> str:
    """Ensure the unique ``{asset_id, window_end}`` index required by ``$merge`` exists."""
    cfg = settings or get_settings()
    coll = get_risk_snapshots_collection(db=db, settings=cfg)
    return coll.create_index(
        [("asset_id", ASCENDING), ("window_end", ASCENDING)],
        name="uq_risk_asset_window_end",
        unique=True,
    )


def resolve_window_end(
    db: Database[dict[str, Any]],
    as_of: str | datetime | None = "latest",
    *,
    settings: GridSettings | None = None,
    feeder_id: str | None = None,
    substation_id: str | None = None,
) -> datetime:
    """Resolve the assessment window_end timestamp ('latest', 'now', or explicit UTC datetime)."""
    cfg = settings or get_settings()
    if isinstance(as_of, datetime):
        dt = as_of.replace(tzinfo=timezone.utc) if as_of.tzinfo is None else as_of.astimezone(timezone.utc)
        return dt.replace(microsecond=0)

    if as_of is None or str(as_of).lower() == "latest":
        query: dict[str, Any] = {}
        if feeder_id:
            query["metadata.feeder_id"] = feeder_id
        if substation_id:
            query["metadata.substation_id"] = substation_id
        latest_doc = get_telemetry_collection(db=db, settings=cfg).find_one(
            query,
            projection={"timestamp": 1, "_id": 0},
            sort=[("timestamp", DESCENDING)],
        )
        if latest_doc and isinstance(latest_doc.get("timestamp"), datetime):
            ts = latest_doc["timestamp"]
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            return ts.astimezone(timezone.utc).replace(microsecond=0)
        return datetime.now(timezone.utc).replace(microsecond=0)

    if str(as_of).lower() == "now":
        return datetime.now(timezone.utc).replace(microsecond=0)

    parsed = datetime.fromisoformat(str(as_of).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).replace(microsecond=0)


# --------------------------------------------------------------------------------------
# Standard Multi-Factor Risk Aggregation ($group + $lookup + $merge)
# --------------------------------------------------------------------------------------


def _compute_snapshots_python(
    db: Database[dict[str, Any]],
    window_start: datetime,
    window_end: datetime,
    settings: GridSettings,
    zone_type: str | None = None,
) -> list[RiskSnapshot]:
    """Compute validated RiskSnapshots from grid_telemetry + grid_topology."""
    ws = window_start.astimezone(timezone.utc)
    we = window_end.astimezone(timezone.utc)

    query: dict[str, Any] = {"timestamp": {"$gte": ws, "$lt": we}}
    if zone_type:
        query["metadata.zone_type"] = zone_type

    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for doc in get_telemetry_collection(db=db, settings=settings).find(query):
        asset_id = doc["metadata"]["asset_id"]
        grouped[asset_id].append(doc)

    if not grouped:
        return []

    topology_map: dict[str, dict[str, Any]] = {
        doc["asset_id"]: doc
        for doc in get_topology_collection(db=db, settings=settings).find(
            {"asset_id": {"$in": list(grouped.keys())}},
            {"_id": 0},
        )
    }

    now = datetime.now(timezone.utc)
    snapshots: list[RiskSnapshot] = []
    for asset_id, docs in sorted(grouped.items()):
        topo = topology_map.get(asset_id, {})
        meta = docs[0]["metadata"]
        utils = [float(d["utilization_pct"]) for d in docs]
        currents = [float(d["current_a"]) for d in docs]
        volts = [float(d["voltage_pu"]) for d in docs]
        freqs = [float(d["frequency_hz"]) for d in docs if d.get("frequency_hz") is not None]
        temps = [float(d["oil_temp_c"]) for d in docs if d.get("oil_temp_c") is not None]
        trips = sum(1 for d in docs if d.get("breaker_status") == "TRIPPED")

        avg_util = round(sum(utils) / len(utils), 2)
        max_util = round(max(utils), 2)
        max_curr = round(max(currents), 2)
        min_v = round(min(volts), 4)
        max_v = round(max(volts), 4)
        max_v_dev = round(max(abs(v - 1.0) for v in volts), 4)
        max_f_dev = (
            round(max(abs(f - settings.nominal_frequency_hz) for f in freqs), 4) if freqs else 0.0
        )
        max_temp: float | None = round(max(temps), 2) if temps else None
        thermal_limit = float(topo.get("max_oil_temp_c", 95.0))
        crit_weight = float(topo.get("criticality_weight", 1.0))

        evaluation = evaluate_asset_risk(
            avg_utilization_pct=avg_util,
            max_utilization_pct=max_util,
            max_voltage_dev_pu=max_v_dev,
            max_freq_dev_hz=max_f_dev,
            max_temperature_c=max_temp if max_temp is not None else float("-inf"),
            breaker_trips=trips,
            thermal_limit_c=thermal_limit,
            criticality_weight=crit_weight,
            settings=settings,
        )

        snapshots.append(
            RiskSnapshot(
                asset_id=asset_id,
                asset_name=str(topo.get("name", asset_id)),
                asset_type=str(topo.get("asset_type", "unknown")),
                feeder_id=str(meta.get("feeder_id", "UNKNOWN")),
                substation_id=str(meta.get("substation_id", "UNKNOWN")),
                zone_type=str(meta.get("zone_type", "unknown")),
                window_start=ws,
                window_end=we,
                sample_count=len(docs),
                avg_utilization_pct=avg_util,
                max_utilization_pct=max_util,
                max_current_a=max_curr,
                min_voltage_pu=min_v,
                max_voltage_pu=max_v,
                max_voltage_dev_pu=max_v_dev,
                max_freq_dev_hz=max_f_dev,
                max_oil_temp_c=max_temp,
                breaker_trips=trips,
                criticality_weight=crit_weight,
                factors=evaluation.factors,
                risk_score=evaluation.risk_score,
                risk_tier=evaluation.risk_tier,
                dominant_driver=evaluation.dominant_driver,
                computed_at=now,
            )
        )

    return snapshots


def upsert_risk_snapshots(
    db: Database[dict[str, Any]],
    snapshots: list[RiskSnapshot],
    settings: GridSettings | None = None,
) -> dict[str, int]:
    """Idempotently persist RiskSnapshots via ReplaceOne(..., upsert=True)."""
    cfg = settings or get_settings()
    if not snapshots:
        return {"total": 0, "upserted": 0, "modified": 0, "matched": 0}

    ops = [
        ReplaceOne(
            {
                "asset_id": snap.asset_id,
                "window_start": snap.window_start,
                "window_end": snap.window_end,
            },
            snap.to_mongo_doc(),
            upsert=True,
        )
        for snap in snapshots
    ]
    return execute_idempotent_replace_bulk(
        get_risk_snapshots_collection(db=db, settings=cfg), ops
    )


def run_risk_aggregation(
    db: Database[dict[str, Any]],
    window_start: datetime,
    window_end: datetime,
    settings: GridSettings | None = None,
    zone_type: str | None = None,
    mode: AggregationMode = "auto",
) -> dict[str, Any]:
    """Execute idempotent risk snapshot aggregation via $merge or ReplaceOne bulk upsert."""
    cfg = settings or get_settings()
    ws = window_start.astimezone(timezone.utc)
    we = window_end.astimezone(timezone.utc)
    if ws >= we:
        raise ValueError("window_start must be strictly earlier than window_end.")

    effective_mode = mode
    if mode == "auto":
        effective_mode = "bulk_upsert" if _is_mongomock_db(db) else "merge"

    if effective_mode == "merge":
        pipeline = build_risk_aggregation_pipeline(
            window_start=ws,
            window_end=we,
            settings=cfg,
            zone_type=zone_type,
            include_merge=True,
        )
        list(get_telemetry_collection(db=db, settings=cfg).aggregate(pipeline, allowDiskUse=True))
        query: dict[str, Any] = {"window_start": ws, "window_end": we}
        if zone_type:
            query["zone_type"] = zone_type
        risk_coll = get_risk_snapshots_collection(db=db, settings=cfg)
        snapshots_count = risk_coll.count_documents(query)
        high_or_crit = risk_coll.count_documents(
            {**query, "risk_tier": {"$in": ["HIGH", "CRITICAL"]}}
        )
        summary: dict[str, Any] = {
            "mode": "merge",
            "window_start": ws.isoformat(),
            "window_end": we.isoformat(),
            "snapshots_written": snapshots_count,
            "high_or_critical_count": high_or_crit,
        }
    else:
        snapshots = _compute_snapshots_python(
            db=db,
            window_start=ws,
            window_end=we,
            settings=cfg,
            zone_type=zone_type,
        )
        write_stats = upsert_risk_snapshots(db=db, snapshots=snapshots, settings=cfg)
        high_or_crit = sum(1 for s in snapshots if s.risk_tier.value in {"HIGH", "CRITICAL"})
        summary = {
            "mode": "bulk_upsert",
            "window_start": ws.isoformat(),
            "window_end": we.isoformat(),
            "snapshots_written": len(snapshots),
            "high_or_critical_count": high_or_crit,
            "write_stats": write_stats,
        }

    logger.info("Risk aggregation window completed", extra=summary)
    return summary


# --------------------------------------------------------------------------------------
# Windowed Trend Risk Pipeline ($setWindowFields + $lookup + $merge + Incidents)
# --------------------------------------------------------------------------------------


def _rolling_window_slope(points: list[tuple[datetime, float]], window_minutes: int) -> float:
    """Compute max rate-of-change per hour across sliding sub-windows, matching $derivative."""
    if len(points) < 2:
        return 0.0
    max_slope = float("-inf")
    window_delta = timedelta(minutes=window_minutes)
    left = 0
    for right in range(1, len(points)):
        ts_r, val_r = points[right]
        while left < right and (ts_r - points[left][0]) > window_delta:
            left += 1
        ts_l, val_l = points[left]
        dt_hr = (ts_r - ts_l).total_seconds() / 3600.0
        if dt_hr > 0:
            slope = (val_r - val_l) / dt_hr
            if slope > max_slope:
                max_slope = slope
    return 0.0 if max_slope == float("-inf") else max_slope


def _compute_windowed_snapshots_fallback(
    db: Database[dict[str, Any]],
    window_start: datetime,
    window_end: datetime,
    *,
    settings: GridSettings,
    feeder_id: str | None = None,
    substation_id: str | None = None,
    rolling_window_minutes: int = 15,
) -> list[dict[str, Any]]:
    """Compute windowed risk snapshots in Python when running on mongomock."""
    ws = window_start.astimezone(timezone.utc)
    we = window_end.astimezone(timezone.utc)

    query: dict[str, Any] = {"timestamp": {"$gte": ws, "$lte": we}}
    if feeder_id:
        query["metadata.feeder_id"] = feeder_id
    if substation_id:
        query["metadata.substation_id"] = substation_id

    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for doc in get_telemetry_collection(db=db, settings=settings).find(query):
        grouped[doc["metadata"]["asset_id"]].append(doc)
    if not grouped:
        return []

    topo_map = {
        doc["asset_id"]: doc
        for doc in get_topology_collection(db=db, settings=settings).find(
            {"asset_id": {"$in": list(grouped.keys())}}, {"_id": 0}
        )
    }

    now = datetime.now(timezone.utc)
    window_delta = timedelta(minutes=rolling_window_minutes)
    snapshots: list[dict[str, Any]] = []

    for asset_id, docs in sorted(grouped.items()):
        docs.sort(key=lambda d: d["timestamp"])
        topo = topo_map.get(asset_id, {})
        meta = docs[0]["metadata"]

        rated_kva = float(topo.get("rated_kva", 1000.0))
        max_curr_rating = float(topo.get("max_current_a", 1000.0))
        max_oil_limit = float(topo.get("max_oil_temp_c", 95.0))
        crit_weight = float(topo.get("criticality_weight", 1.0))

        powers = [
            float(d["active_power_kw"])
            if d.get("active_power_kw") is not None
            else float(d.get("load_mw", 0.0)) * 1000.0
            for d in docs
        ]
        reactives = [float(d.get("reactive_power_kvar") or 0.0) for d in docs]
        currents = [float(d.get("current_a") or 0.0) for d in docs]
        apparents = [math.hypot(p, q) for p, q in zip(powers, reactives)]
        oils = [float(d["oil_temp_c"]) for d in docs if d.get("oil_temp_c") is not None]
        ambients = [float(d.get("ambient_temp_c") or 0.0) for d in docs]
        pfs = [float(d["power_factor"]) for d in docs if d.get("power_factor") is not None]
        v_devs = [
            abs(float(d["voltage_pu"]) - 1.0) if float(d.get("voltage_pu") or 0.0) > 0.0 else 0.0
            for d in docs
        ]

        ts_list = [
            d["timestamp"].replace(tzinfo=timezone.utc)
            if d["timestamp"].tzinfo is None
            else d["timestamp"].astimezone(timezone.utc)
            for d in docs
        ]
        last_ts = ts_list[-1]
        recent_idx = [i for i, t in enumerate(ts_list) if (last_ts - t) <= window_delta]
        rolling_avg_power = sum(powers[i] for i in recent_idx) / len(recent_idx)
        rolling_avg_current = sum(currents[i] for i in recent_idx) / len(recent_idx)
        recent_oils = [float(docs[i]["oil_temp_c"]) for i in recent_idx if docs[i].get("oil_temp_c") is not None]
        rolling_avg_oil = (sum(recent_oils) / len(recent_oils)) if recent_oils else None

        power_slope = _rolling_window_slope(list(zip(ts_list, powers)), rolling_window_minutes)
        current_slope = _rolling_window_slope(list(zip(ts_list, currents)), rolling_window_minutes)
        oil_points = [
            (ts_list[i], float(docs[i]["oil_temp_c"]))
            for i in range(len(docs))
            if docs[i].get("oil_temp_c") is not None
        ]
        has_oil = bool(oils)
        oil_slope = _rolling_window_slope(oil_points, rolling_window_minutes) if has_oil else 0.0

        latest_p_delta = powers[-1] - powers[-2] if len(powers) >= 2 else 0.0
        latest_c_delta = currents[-1] - currents[-2] if len(currents) >= 2 else 0.0
        latest_oil_delta = (
            (oil_points[-1][1] - oil_points[-2][1]) if len(oil_points) >= 2 else (0.0 if has_oil else None)
        )

        sag_count = sum(1 for d in docs if d.get("event_flag") == "VOLTAGE_SAG")
        harm_count = sum(1 for d in docs if d.get("event_flag") == "HARMONIC_SPIKE")
        trip_count = sum(
            1
            for d in docs
            if d.get("event_flag") == "BREAKER_TRIP" or d.get("breaker_status") == "TRIPPED"
        )

        peak_apparent = max(apparents)
        peak_current = max(currents)
        avg_current = sum(currents) / len(currents)
        max_oil = max(oils) if has_oil else None
        max_v_dev = max(v_devs)
        min_pf = min(pfs) if pfs else None

        scored = score_windowed_asset_metrics(
            peak_apparent_kva=peak_apparent,
            peak_current_a=peak_current,
            rated_kva=rated_kva,
            max_current_a=max_curr_rating,
            current_slope_a_per_hr=current_slope,
            max_oil_temp_c=max_oil,
            max_oil_temp_limit_c=max_oil_limit,
            oil_slope_c_per_hr=oil_slope,
            max_voltage_dev_pu=max_v_dev,
            min_power_factor=min_pf,
            voltage_sag_count=sag_count,
            harmonic_spike_count=harm_count,
            breaker_trip_count=trip_count,
            criticality_weight=crit_weight,
        )

        snapshots.append(
            {
                "asset_id": asset_id,
                "asset_name": str(topo.get("name", asset_id)),
                "asset_type": str(topo.get("asset_type", "unknown")),
                "feeder_id": str(meta.get("feeder_id", "UNKNOWN")),
                "substation_id": str(meta.get("substation_id", "UNKNOWN")),
                "upstream_feeder_id": topo.get("upstream_feeder_id"),
                "zone_type": str(topo.get("zone_type", meta.get("zone_type", "unknown"))),
                "window_start": ws,
                "window_end": we,
                "sample_count": len(docs),
                "ratings": {
                    "rated_kva": rated_kva,
                    "max_current_a": max_curr_rating,
                    "max_oil_temp_c": max_oil_limit,
                },
                "window_metrics": {
                    "peak_active_power_kw": round(max(powers), 2),
                    "peak_apparent_kva": round(peak_apparent, 2),
                    "peak_current_a": round(peak_current, 2),
                    "rolling_avg_power_kw": round(rolling_avg_power, 2),
                    "rolling_avg_current_a": round(rolling_avg_current, 2),
                    "rolling_avg_oil_temp_c": round(rolling_avg_oil, 2) if rolling_avg_oil is not None else None,
                    "max_power_slope_kw_per_hr": round(power_slope, 2),
                    "max_current_slope_a_per_hr": round(current_slope, 2),
                    "max_oil_temp_slope_c_per_hr": round(oil_slope, 2) if has_oil else None,
                    "latest_power_delta_kw": round(latest_p_delta, 2),
                    "latest_current_delta_a": round(latest_c_delta, 2),
                    "latest_oil_temp_delta_c": round(latest_oil_delta, 2) if latest_oil_delta is not None else None,
                    "max_oil_temp_c": round(max_oil, 2) if max_oil is not None else None,
                    "avg_ambient_temp_c": round(sum(ambients) / len(ambients), 2),
                    "max_voltage_dev_pu": round(max_v_dev, 4),
                    "min_power_factor": round(min_pf, 3) if min_pf is not None else None,
                    "voltage_sag_count": sag_count,
                    "harmonic_spike_count": harm_count,
                    "breaker_trip_count": trip_count,
                },
                **scored,
                "avg_utilization_pct": round((avg_current / max_curr_rating) * 100.0, 2),
                "max_utilization_pct": round(scored["load_utilization_ratio"] * 100.0, 2),
                "max_current_a": round(peak_current, 2),
                "max_oil_temp_c": round(max_oil, 2) if max_oil is not None else None,
                "max_voltage_dev_pu": round(max_v_dev, 4),
                "breaker_trips": trip_count,
                "computed_at": now,
            }
        )

    return snapshots


def upsert_high_risk_incidents(
    db: Database[dict[str, Any]],
    window_end: datetime,
    *,
    settings: GridSettings | None = None,
    feeder_id: str | None = None,
    substation_id: str | None = None,
    auto_resolve_recovered: bool = True,
) -> dict[str, Any]:
    """Upsert active incidents into grid_incidents for HIGH/CRITICAL risk snapshots."""
    cfg = settings or get_settings()
    we = window_end.astimezone(timezone.utc)

    query: dict[str, Any] = {"window_end": we}
    if feeder_id:
        query["feeder_id"] = feeder_id
    if substation_id:
        query["substation_id"] = substation_id

    snapshots = list(get_risk_snapshots_collection(db=db, settings=cfg).find(query, {"_id": 0}))
    if not snapshots:
        return {
            "evaluated_snapshots": 0,
            "upserted_active": 0,
            "resolved": 0,
            "critical_count": 0,
            "high_count": 0,
        }

    inc_coll = get_incidents_collection(db=db, settings=cfg)
    active_by_asset: dict[str, dict[str, Any]] = {}
    for inc in inc_coll.find(
        {"status": {"$in": list(ACTIVE_INCIDENT_STATUSES)}},
        {"_id": 0},
    ):
        active_by_asset[inc["asset_id"]] = inc

    now = datetime.now(timezone.utc)
    ops: list[ReplaceOne[dict[str, Any]]] = []
    upserted_active = 0
    resolved = 0
    critical_count = 0
    high_count = 0

    for snap in snapshots:
        asset_id = snap["asset_id"]
        level = str(snap.get("risk_level", "NORMAL"))
        existing = active_by_asset.get(asset_id)

        if level in ("HIGH", "CRITICAL"):
            severity = IncidentSeverity.CRITICAL.value if level == "CRITICAL" else IncidentSeverity.HIGH.value
            driver = str(snap.get("dominant_driver", "elevated_risk"))
            prior: dict[str, Any] | None = existing
            if existing is not None:
                incident_id = existing["incident_id"]
                opened_at = existing["opened_at"]
                status = existing["status"]
            else:
                incident_id = f"INC-{asset_id}-{we.strftime('%Y%m%d')}"
                prior = inc_coll.find_one({"incident_id": incident_id}, {"_id": 0})
                opened_at = prior["opened_at"] if prior else we
                prior_status = prior.get("status") if prior else None
                status = (
                    prior_status
                    if prior_status in PRESERVED_ACTIVE_STATUSES
                    else IncidentStatus.OPEN.value
                )

            short_id = (prior.get("short_id") if prior else None) or make_short_id(incident_id)
            esc_level = int(prior.get("escalation_level", 1)) if prior else 1
            contacts = resolve_oncall_contacts(
                db,
                substation_id=str(snap.get("substation_id", "")),
                zone_type=str(snap.get("zone_type", "")),
                tier=min(2, max(1, esc_level)),
                settings=cfg,
            )
            assigned_contact = (
                (prior.get("assigned_contact_id") if prior else None)
                or (contacts[0]["contact_id"] if contacts else None)
            )

            reasons = list(snap.get("triggered_reasons") or [])
            action = str(snap.get("recommended_action", ""))
            summary = f"{level} risk ({snap['risk_score']:.1f}/100) on {snap['asset_name']}: " + "; ".join(reasons)

            doc = {
                "incident_id": incident_id,
                "short_id": short_id,
                "asset_id": asset_id,
                "asset_name": snap["asset_name"],
                "asset_type": snap.get("asset_type", "unknown"),
                "feeder_id": snap["feeder_id"],
                "substation_id": snap["substation_id"],
                "zone_type": snap["zone_type"],
                "incident_type": driver,
                "severity": severity,
                "status": status,
                "risk_score": float(snap["risk_score"]),
                "risk_level": level,
                "risk_tier": LEVEL_TO_TIER[level],
                "dominant_driver": driver,
                "triggered_reasons": reasons,
                "recommended_action": action,
                "summary": summary,
                "window_start": snap["window_start"],
                "window_end": we,
                "opened_at": opened_at,
                "updated_at": now,
                "resolved_at": None,
                "acknowledged_by": prior.get("acknowledged_by") if prior else None,
                "acknowledged_at": prior.get("acknowledged_at") if prior else None,
                "fix_applied_by": prior.get("fix_applied_by") if prior else None,
                "verifying_started_at": prior.get("verifying_started_at") if prior else None,
                "escalated_at": prior.get("escalated_at") if prior else None,
                "escalation_level": esc_level,
                "escalation_reason": prior.get("escalation_reason") if prior else None,
                "auto_verified": False,
                "consecutive_normal_windows": 0,
                "verification_readings": list(prior.get("verification_readings") or []) if prior else [],
                "assigned_contact_id": assigned_contact,
                "telegram_message_refs": list(prior.get("telegram_message_refs") or []) if prior else [],
            }
            ops.append(ReplaceOne({"incident_id": incident_id}, doc, upsert=True))
            upserted_active += 1
            if level == "CRITICAL":
                critical_count += 1
            else:
                high_count += 1
        elif auto_resolve_recovered and existing is not None:
            resolved_doc = dict(existing)
            resolved_doc.update(
                {
                    "status": IncidentStatus.RESOLVED.value,
                    "risk_score": float(snap["risk_score"]),
                    "risk_level": level,
                    "risk_tier": LEVEL_TO_TIER.get(level, "LOW"),
                    "auto_verified": True,
                    "summary": f"Auto-resolved: asset risk returned to {level} ({snap['risk_score']:.1f}/100).",
                    "window_end": we,
                    "updated_at": now,
                    "resolved_at": we,
                }
            )
            ops.append(ReplaceOne({"incident_id": existing["incident_id"]}, resolved_doc, upsert=True))
            resolved += 1

    write_stats = execute_idempotent_replace_bulk(inc_coll, ops)
    report = {
        "evaluated_snapshots": len(snapshots),
        "upserted_active": upserted_active,
        "resolved": resolved,
        "critical_count": critical_count,
        "high_count": high_count,
        "write_stats": write_stats,
    }
    logger.info("High-risk incident synchronization complete", extra=report)
    return report


def run_risk_pipeline(
    db: Database[dict[str, Any]],
    *,
    window_minutes: int = 90,
    as_of: str | datetime | None = "latest",
    feeder_id: str | None = None,
    substation_id: str | None = None,
    rolling_window_minutes: int = 15,
    mode: ExecutionMode = "auto",
    settings: GridSettings | None = None,
    auto_resolve_recovered: bool = True,
) -> dict[str, Any]:
    """Run the MongoDB $setWindowFields + $merge risk pipeline and upsert HIGH/CRITICAL incidents."""
    if window_minutes < 1:
        raise ValueError("window_minutes must be >= 1.")

    cfg = settings or get_settings()
    ensure_risk_merge_index(db, cfg)

    window_end = resolve_window_end(
        db,
        as_of=as_of,
        settings=cfg,
        feeder_id=feeder_id,
        substation_id=substation_id,
    )
    window_start = window_end - timedelta(minutes=window_minutes)

    effective_mode = mode
    if mode == "auto":
        effective_mode = "python_fallback" if _is_mongomock_db(db) else "merge"

    write_stats: dict[str, int] | None = None
    if effective_mode == "merge":
        pipeline = build_risk_pipeline(
            window_start=window_start,
            window_end=window_end,
            settings=cfg,
            feeder_id=feeder_id,
            substation_id=substation_id,
            rolling_window_minutes=rolling_window_minutes,
            include_merge=True,
        )
        try:
            list(get_telemetry_collection(db=db, settings=cfg).aggregate(pipeline, allowDiskUse=True))
        except Exception as exc:
            if not _is_mongomock_db(db):
                raise
            logger.warning(
                "Native $merge failed over to RAM hot backup; completing risk assessment via python_fallback",
                extra={"reason": f"{type(exc).__name__}: {exc}"},
            )
            effective_mode = "python_fallback"

    if effective_mode != "merge":
        docs = _compute_windowed_snapshots_fallback(
            db=db,
            window_start=window_start,
            window_end=window_end,
            settings=cfg,
            feeder_id=feeder_id,
            substation_id=substation_id,
            rolling_window_minutes=rolling_window_minutes,
        )
        ops = [
            ReplaceOne({"asset_id": doc["asset_id"], "window_end": doc["window_end"]}, doc, upsert=True)
            for doc in docs
        ]
        write_stats = execute_idempotent_replace_bulk(
            get_risk_snapshots_collection(db=db, settings=cfg), ops
        )

    snap_query: dict[str, Any] = {"window_end": window_end}
    if feeder_id:
        snap_query["feeder_id"] = feeder_id
    if substation_id:
        snap_query["substation_id"] = substation_id

    snapshots = list(
        get_risk_snapshots_collection(db=db, settings=cfg)
        .find(snap_query, {"_id": 0})
        .sort([("risk_score", DESCENDING), ("asset_id", ASCENDING)])
    )
    level_counts = {"CRITICAL": 0, "HIGH": 0, "WATCH": 0, "NORMAL": 0}
    for snap in snapshots:
        lvl = str(snap.get("risk_level", "NORMAL"))
        level_counts[lvl] = level_counts.get(lvl, 0) + 1

    incident_report = upsert_high_risk_incidents(
        db=db,
        window_end=window_end,
        settings=cfg,
        feeder_id=feeder_id,
        substation_id=substation_id,
        auto_resolve_recovered=auto_resolve_recovered,
    )

    result: dict[str, Any] = {
        "mode": effective_mode,
        "window_start": window_start.isoformat(),
        "window_end": window_end.isoformat(),
        "window_minutes": window_minutes,
        "rolling_window_minutes": rolling_window_minutes,
        "filters": {"feeder_id": feeder_id, "substation_id": substation_id},
        "snapshots_written": len(snapshots),
        "risk_level_counts": level_counts,
        "incidents": incident_report,
    }
    if write_stats is not None:
        result["write_stats"] = write_stats
    logger.info("Grid risk assessment pipeline finished", extra=result)
    return result


def _parse_iso_datetime(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Execute MongoDB risk snapshot aggregation ($setWindowFields or standard $group)."
    )
    parser.add_argument("--engine", choices=["windowed", "standard"], default="windowed")
    parser.add_argument("--window-minutes", type=int, default=90, help="Lookback window in minutes.")
    parser.add_argument("--rolling-minutes", type=int, default=15, help="$setWindowFields rolling interval.")
    parser.add_argument("--as-of", type=str, default="latest", help="'latest', 'now', or ISO-8601 UTC.")
    parser.add_argument("--feeder-id", type=str, default=None, help="Optional feeder_id filter.")
    parser.add_argument("--substation-id", type=str, default=None, help="Optional substation_id filter.")
    parser.add_argument(
        "--zone-type",
        choices=["residential", "commercial", "industrial"],
        default=None,
        help="Optional zone filter (standard engine).",
    )
    parser.add_argument("--mode", choices=["auto", "merge", "bulk_upsert", "python_fallback"], default="auto")
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)

    try:
        db = get_database(settings)
        if args.engine == "windowed":
            mode: ExecutionMode = "python_fallback" if args.mode == "bulk_upsert" else args.mode  # type: ignore[assignment]
            summary = run_risk_pipeline(
                db=db,
                window_minutes=args.window_minutes,
                as_of=args.as_of,
                feeder_id=args.feeder_id,
                substation_id=args.substation_id,
                rolling_window_minutes=args.rolling_minutes,
                mode=mode,
                settings=settings,
            )
        else:
            we = (
                _parse_iso_datetime(args.as_of)
                if args.as_of not in (None, "latest", "now")
                else datetime.now(timezone.utc).replace(microsecond=0)
            )
            ws = we - timedelta(minutes=args.window_minutes)
            agg_mode: AggregationMode = "bulk_upsert" if args.mode == "python_fallback" else args.mode  # type: ignore[assignment]
            summary = run_risk_aggregation(
                db=db,
                window_start=ws,
                window_end=we,
                settings=settings,
                zone_type=args.zone_type,
                mode=agg_mode,
            )
        print(json.dumps(summary, indent=2, default=str))
        return 0
    finally:
        close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
