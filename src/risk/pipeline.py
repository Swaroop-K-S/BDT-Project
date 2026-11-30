"""MongoDB Aggregation Pipeline grid risk assessment engine with $setWindowFields & $merge.

Computes per-asset rolling averages and rate-of-change (slope/delta) over ``grid_telemetry``
using ``$setWindowFields``, joins equipment ratings from ``grid_topology`` via ``$lookup``,
scores normalized operational risk sub-indices (``load_utilization_ratio``,
``thermal_stress_index``, ``power_quality_penalty``), merges idempotent snapshots into
``risk_snapshots`` keyed on ``{asset_id, window_end}``, and upserts active incidents into
``grid_incidents`` for ``HIGH`` and ``CRITICAL`` assets.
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

from src.config import GridSettings, get_settings
from src.db.collections import initialize_collections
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
from src.models import IncidentSeverity, IncidentStatus

logger = get_logger(__name__)

RiskLevel = Literal["NORMAL", "WATCH", "HIGH", "CRITICAL"]
ExecutionMode = Literal["auto", "merge", "python_fallback"]

# Risk level thresholds (0-100 scale)
WATCH_THRESHOLD = 35.0
HIGH_THRESHOLD = 60.0
CRITICAL_THRESHOLD = 80.0

# Mapping from pipeline risk_level to legacy risk_tier for cross-module dashboard compatibility
_LEVEL_TO_TIER = {
    "NORMAL": "LOW",
    "WATCH": "MODERATE",
    "HIGH": "HIGH",
    "CRITICAL": "CRITICAL",
}


def _is_mongomock_db(db: Database[dict[str, Any]]) -> bool:
    return type(db).__module__.startswith("mongomock")


def _clamp(value: float, low: float = 0.0, high: float = 100.0) -> float:
    return low if value < low else high if value > high else value


def _num_str(expr: Any, decimals: int = 1) -> dict[str, Any]:
    return {"$toString": {"$round": [expr, decimals]}}


def ensure_risk_merge_index(
    db: Database[dict[str, Any]],
    settings: GridSettings | None = None,
) -> str:
    """Ensure the unique {asset_id, window_end} index required by $merge exists."""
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


def build_risk_pipeline(
    window_start: datetime,
    window_end: datetime,
    *,
    settings: GridSettings | None = None,
    feeder_id: str | None = None,
    substation_id: str | None = None,
    rolling_window_minutes: int = 15,
    include_merge: bool = True,
) -> list[dict[str, Any]]:
    """Build the native MongoDB Aggregation Pipeline for grid risk assessment.

    Stages:
        1. ``$match`` — time range + optional feeder/substation filters.
        2. ``$addFields`` — normalize optional fields across simulator schemas.
        3. ``$setWindowFields`` — rolling averages + hourly slopes (``$derivative``)
           and step deltas (``$shift``) for ``active_power_kw``, ``current_a``, and ``oil_temp_c``.
        4. ``$group`` — per-asset rollup of peak/rolling metrics, slopes, and event counts.
        5. ``$lookup`` + ``$unwind`` — join ratings from ``grid_topology``.
        6. ``$addFields`` — compute ``load_utilization_ratio``, ``thermal_stress_index``,
           ``power_quality_penalty``, composite ``risk_score`` (0–100), ``risk_level``,
           ``triggered_reasons``, and ``recommended_action``.
        7. ``$project`` — clean snapshot schema (excluding ``_id``).
        8. ``$merge`` — idempotent upsert into ``risk_snapshots`` keyed on ``{asset_id, window_end}``.
    """
    cfg = settings or get_settings()
    ws = window_start.astimezone(timezone.utc)
    we = window_end.astimezone(timezone.utc)
    if ws >= we:
        raise ValueError("window_start must be earlier than window_end.")
    if rolling_window_minutes < 1:
        raise ValueError("rolling_window_minutes must be >= 1.")

    match_filter: dict[str, Any] = {"timestamp": {"$gte": ws, "$lte": we}}
    if feeder_id:
        match_filter["metadata.feeder_id"] = feeder_id
    if substation_id:
        match_filter["metadata.substation_id"] = substation_id

    pipeline: list[dict[str, Any]] = [
        {"$match": match_filter},
        {
            "$addFields": {
                "_active_power_kw": {
                    "$ifNull": [
                        "$active_power_kw",
                        {"$multiply": [{"$ifNull": ["$load_mw", 0.0]}, 1000.0]},
                    ]
                },
                "_reactive_power_kvar": {"$ifNull": ["$reactive_power_kvar", 0.0]},
                "_current_a": {"$ifNull": ["$current_a", 0.0]},
                # MongoDB $derivative requires non-null numeric input; feeders (oil_temp_c=None) use 0.0
                # and are still masked out downstream via has_oil_sensor = (max_oil_temp_c != None).
                "_oil_temp_num": {"$ifNull": ["$oil_temp_c", 0.0]},
                "_event_flag": {
                    "$ifNull": [
                        "$event_flag",
                        {
                            "$cond": [
                                {"$eq": ["$breaker_status", "TRIPPED"]},
                                "BREAKER_TRIP",
                                "NONE",
                            ]
                        },
                    ]
                },
                "_energized_v_dev_pu": {
                    "$cond": [
                        {"$gt": [{"$ifNull": ["$voltage_pu", 0.0]}, 0.0]},
                        {"$abs": {"$subtract": ["$voltage_pu", 1.0]}},
                        0.0,
                    ]
                },
            }
        },
        {
            "$setWindowFields": {
                "partitionBy": "$metadata.asset_id",
                "sortBy": {"timestamp": 1},
                "output": {
                    "rolling_avg_power_kw": {
                        "$avg": "$_active_power_kw",
                        "window": {"range": [-rolling_window_minutes, "current"], "unit": "minute"},
                    },
                    "rolling_avg_current_a": {
                        "$avg": "$_current_a",
                        "window": {"range": [-rolling_window_minutes, "current"], "unit": "minute"},
                    },
                    "rolling_avg_oil_temp_c": {
                        "$avg": "$oil_temp_c",
                        "window": {"range": [-rolling_window_minutes, "current"], "unit": "minute"},
                    },
                    "power_slope_kw_per_hr": {
                        "$derivative": {"input": "$_active_power_kw", "unit": "hour"},
                        "window": {"range": [-rolling_window_minutes, "current"], "unit": "minute"},
                    },
                    "current_slope_a_per_hr": {
                        "$derivative": {"input": "$_current_a", "unit": "hour"},
                        "window": {"range": [-rolling_window_minutes, "current"], "unit": "minute"},
                    },
                    "oil_temp_slope_c_per_hr": {
                        "$derivative": {"input": "$_oil_temp_num", "unit": "hour"},
                        "window": {"range": [-rolling_window_minutes, "current"], "unit": "minute"},
                    },
                    "prev_power_kw": {
                        "$shift": {"output": "$_active_power_kw", "by": -1, "default": None},
                    },
                    "prev_current_a": {
                        "$shift": {"output": "$_current_a", "by": -1, "default": None},
                    },
                    "prev_oil_temp_c": {
                        "$shift": {"output": "$oil_temp_c", "by": -1, "default": None},
                    },
                },
            }
        },
        {
            "$addFields": {
                "power_delta_kw": {
                    "$cond": [
                        {"$ne": ["$prev_power_kw", None]},
                        {"$subtract": ["$_active_power_kw", "$prev_power_kw"]},
                        0.0,
                    ]
                },
                "current_delta_a": {
                    "$cond": [
                        {"$ne": ["$prev_current_a", None]},
                        {"$subtract": ["$_current_a", "$prev_current_a"]},
                        0.0,
                    ]
                },
                "oil_temp_delta_c": {
                    "$cond": [
                        {
                            "$and": [
                                {"$ne": ["$oil_temp_c", None]},
                                {"$ne": ["$prev_oil_temp_c", None]},
                            ]
                        },
                        {"$subtract": ["$oil_temp_c", "$prev_oil_temp_c"]},
                        None,
                    ]
                },
                "apparent_power_kva": {
                    "$sqrt": {
                        "$add": [
                            {"$pow": ["$_active_power_kw", 2]},
                            {"$pow": ["$_reactive_power_kvar", 2]},
                        ]
                    }
                },
            }
        },
        {
            "$group": {
                "_id": "$metadata.asset_id",
                "feeder_id": {"$first": "$metadata.feeder_id"},
                "substation_id": {"$first": "$metadata.substation_id"},
                "zone_type": {"$first": "$metadata.zone_type"},
                "sample_count": {"$sum": 1},
                "first_sample_at": {"$first": "$timestamp"},
                "last_sample_at": {"$last": "$timestamp"},
                "peak_active_power_kw": {"$max": "$_active_power_kw"},
                "peak_apparent_kva": {"$max": "$apparent_power_kva"},
                "peak_current_a": {"$max": "$_current_a"},
                "avg_current_a": {"$avg": "$_current_a"},
                "max_oil_temp_c": {"$max": "$oil_temp_c"},
                "avg_ambient_temp_c": {"$avg": "$ambient_temp_c"},
                "rolling_avg_power_kw": {"$last": "$rolling_avg_power_kw"},
                "rolling_avg_current_a": {"$last": "$rolling_avg_current_a"},
                "rolling_avg_oil_temp_c": {"$last": "$rolling_avg_oil_temp_c"},
                "max_power_slope_kw_per_hr": {"$max": "$power_slope_kw_per_hr"},
                "max_current_slope_a_per_hr": {"$max": "$current_slope_a_per_hr"},
                "max_oil_temp_slope_c_per_hr": {"$max": "$oil_temp_slope_c_per_hr"},
                "latest_power_delta_kw": {"$last": "$power_delta_kw"},
                "latest_current_delta_a": {"$last": "$current_delta_a"},
                "latest_oil_temp_delta_c": {"$last": "$oil_temp_delta_c"},
                "max_voltage_dev_pu": {"$max": "$_energized_v_dev_pu"},
                "min_power_factor": {"$min": "$power_factor"},
                "avg_power_factor": {"$avg": "$power_factor"},
                "voltage_sag_count": {
                    "$sum": {"$cond": [{"$eq": ["$_event_flag", "VOLTAGE_SAG"]}, 1, 0]}
                },
                "harmonic_spike_count": {
                    "$sum": {"$cond": [{"$eq": ["$_event_flag", "HARMONIC_SPIKE"]}, 1, 0]}
                },
                "breaker_trip_count": {
                    "$sum": {
                        "$cond": [
                            {
                                "$or": [
                                    {"$eq": ["$_event_flag", "BREAKER_TRIP"]},
                                    {"$eq": ["$breaker_status", "TRIPPED"]},
                                ]
                            },
                            1,
                            0,
                        ]
                    }
                },
            }
        },
        {
            "$lookup": {
                "from": cfg.topology_collection,
                "localField": "_id",
                "foreignField": "asset_id",
                "as": "topology",
            }
        },
        {
            "$unwind": {
                "path": "$topology",
                "preserveNullAndEmptyArrays": True,
            }
        },
        {
            "$addFields": {
                "asset_id": "$_id",
                "asset_name": {"$ifNull": ["$topology.name", "$_id"]},
                "asset_type": {"$ifNull": ["$topology.asset_type", "unknown"]},
                "zone_type": {"$ifNull": ["$topology.zone_type", "$zone_type"]},
                "upstream_feeder_id": "$topology.upstream_feeder_id",
                "rated_kva": {"$ifNull": ["$topology.rated_kva", 1000.0]},
                "max_current_a_rating": {"$ifNull": ["$topology.max_current_a", 1000.0]},
                "max_oil_temp_c_limit": {"$ifNull": ["$topology.max_oil_temp_c", 95.0]},
                "criticality_weight": {"$ifNull": ["$topology.criticality_weight", 1.0]},
                "has_oil_sensor": {"$ne": ["$max_oil_temp_c", None]},
                "safe_power_slope": {"$ifNull": ["$max_power_slope_kw_per_hr", 0.0]},
                "safe_current_slope": {"$ifNull": ["$max_current_slope_a_per_hr", 0.0]},
                "safe_oil_slope": {"$ifNull": ["$max_oil_temp_slope_c_per_hr", 0.0]},
                "safe_min_pf": {"$ifNull": ["$min_power_factor", 1.0]},
            }
        },
        {
            "$addFields": {
                "apparent_util_ratio": {"$divide": ["$peak_apparent_kva", "$rated_kva"]},
                "current_util_ratio": {"$divide": ["$peak_current_a", "$max_current_a_rating"]},
                "oil_temp_ratio": {
                    "$cond": [
                        "$has_oil_sensor",
                        {"$divide": ["$max_oil_temp_c", "$max_oil_temp_c_limit"]},
                        0.0,
                    ]
                },
                "current_ramp_ratio_per_hr": {
                    "$max": [0.0, {"$divide": ["$safe_current_slope", "$max_current_a_rating"]}]
                },
            }
        },
        {
            "$addFields": {
                # 1. Normalized load_utilization_ratio (ratio vs rated capacity, e.g. 0.0 - 2.0+)
                "load_utilization_ratio": {
                    "$round": [{"$max": ["$apparent_util_ratio", "$current_util_ratio"]}, 4]
                },
                # Internal load stress score (0 - 100) including rapid load ramp surcharge
                "load_stress_score": {
                    "$round": [
                        {
                            "$min": [
                                100.0,
                                {
                                    "$add": [
                                        {
                                            "$cond": [
                                                {
                                                    "$lte": [
                                                        {
                                                            "$max": [
                                                                "$apparent_util_ratio",
                                                                "$current_util_ratio",
                                                            ]
                                                        },
                                                        0.65,
                                                    ]
                                                },
                                                0.0,
                                                {
                                                    "$cond": [
                                                        {
                                                            "$lte": [
                                                                {
                                                                    "$max": [
                                                                        "$apparent_util_ratio",
                                                                        "$current_util_ratio",
                                                                    ]
                                                                },
                                                                1.0,
                                                            ]
                                                        },
                                                        {
                                                            "$multiply": [
                                                                {
                                                                    "$divide": [
                                                                        {
                                                                            "$subtract": [
                                                                                {
                                                                                    "$max": [
                                                                                        "$apparent_util_ratio",
                                                                                        "$current_util_ratio",
                                                                                    ]
                                                                                },
                                                                                0.65,
                                                                            ]
                                                                        },
                                                                        0.35,
                                                                    ]
                                                                },
                                                                60.0,
                                                            ]
                                                        },
                                                        {
                                                            "$add": [
                                                                60.0,
                                                                {
                                                                    "$multiply": [
                                                                        {
                                                                            "$divide": [
                                                                                {
                                                                                    "$subtract": [
                                                                                        {
                                                                                            "$max": [
                                                                                                "$apparent_util_ratio",
                                                                                                "$current_util_ratio",
                                                                                            ]
                                                                                        },
                                                                                        1.0,
                                                                                    ]
                                                                                },
                                                                                0.30,
                                                                            ]
                                                                        },
                                                                        40.0,
                                                                    ]
                                                                },
                                                            ]
                                                        },
                                                    ]
                                                },
                                            ]
                                        },
                                        {
                                            "$min": [
                                                12.0,
                                                {
                                                    "$multiply": [
                                                        {
                                                            "$max": [
                                                                0.0,
                                                                {
                                                                    "$subtract": [
                                                                        "$current_ramp_ratio_per_hr",
                                                                        0.20,
                                                                    ]
                                                                },
                                                            ]
                                                        },
                                                        15.0,
                                                    ]
                                                },
                                            ]
                                        },
                                    ]
                                },
                            ]
                        },
                        2,
                    ]
                },
                # 2. Normalized thermal_stress_index (0 - 100): oil ratio + positive rise rate
                "thermal_stress_index": {
                    "$round": [
                        {
                            "$cond": [
                                {"$not": "$has_oil_sensor"},
                                0.0,
                                {
                                    "$min": [
                                        100.0,
                                        {
                                            "$add": [
                                                {
                                                    "$cond": [
                                                        {"$lte": ["$oil_temp_ratio", 0.65]},
                                                        0.0,
                                                        {
                                                            "$cond": [
                                                                {"$lte": ["$oil_temp_ratio", 0.95]},
                                                                {
                                                                    "$multiply": [
                                                                        {
                                                                            "$divide": [
                                                                                {
                                                                                    "$subtract": [
                                                                                        "$oil_temp_ratio",
                                                                                        0.65,
                                                                                    ]
                                                                                },
                                                                                0.30,
                                                                            ]
                                                                        },
                                                                        65.0,
                                                                    ]
                                                                },
                                                                {
                                                                    "$add": [
                                                                        65.0,
                                                                        {
                                                                            "$multiply": [
                                                                                {
                                                                                    "$divide": [
                                                                                        {
                                                                                            "$subtract": [
                                                                                                "$oil_temp_ratio",
                                                                                                0.95,
                                                                                            ]
                                                                                        },
                                                                                        0.20,
                                                                                    ]
                                                                                },
                                                                                35.0,
                                                                            ]
                                                                        },
                                                                    ]
                                                                },
                                                            ]
                                                        },
                                                    ]
                                                },
                                                {
                                                    "$min": [
                                                        25.0,
                                                        {
                                                            "$multiply": [
                                                                {
                                                                    "$max": [
                                                                        0.0,
                                                                        {
                                                                            "$subtract": [
                                                                                "$safe_oil_slope",
                                                                                3.0,
                                                                            ]
                                                                        },
                                                                    ]
                                                                },
                                                                2.0,
                                                            ]
                                                        },
                                                    ]
                                                },
                                            ]
                                        },
                                    ]
                                },
                            ]
                        },
                        2,
                    ]
                },
                # 3. Normalized power_quality_penalty (0 - 100): voltage dev + low PF + events
                "power_quality_penalty": {
                    "$round": [
                        {
                            "$min": [
                                100.0,
                                {
                                    "$add": [
                                        # Voltage deviation penalty (0 at <=0.03 pu, up to 35 at >=0.12 pu)
                                        {
                                            "$min": [
                                                35.0,
                                                {
                                                    "$multiply": [
                                                        {
                                                            "$divide": [
                                                                {
                                                                    "$max": [
                                                                        0.0,
                                                                        {
                                                                            "$subtract": [
                                                                                "$max_voltage_dev_pu",
                                                                                0.03,
                                                                            ]
                                                                        },
                                                                    ]
                                                                },
                                                                0.09,
                                                            ]
                                                        },
                                                        35.0,
                                                    ]
                                                },
                                            ]
                                        },
                                        # Low power factor penalty (0 at >=0.92, up to 20 at <=0.78)
                                        {
                                            "$min": [
                                                20.0,
                                                {
                                                    "$multiply": [
                                                        {
                                                            "$divide": [
                                                                {
                                                                    "$max": [
                                                                        0.0,
                                                                        {
                                                                            "$subtract": [
                                                                                0.92,
                                                                                "$safe_min_pf",
                                                                            ]
                                                                        },
                                                                    ]
                                                                },
                                                                0.14,
                                                            ]
                                                        },
                                                        20.0,
                                                    ]
                                                },
                                            ]
                                        },
                                        {"$min": [30.0, {"$multiply": ["$voltage_sag_count", 10.0]}]},
                                        {
                                            "$min": [
                                                25.0,
                                                {"$multiply": ["$harmonic_spike_count", 12.0]},
                                            ]
                                        },
                                        {"$min": [65.0, {"$multiply": ["$breaker_trip_count", 45.0]}]},
                                    ]
                                },
                            ]
                        },
                        2,
                    ]
                },
            }
        },
        {
            "$addFields": {
                "weighted_score": {
                    "$cond": [
                        "$has_oil_sensor",
                        {
                            "$add": [
                                {"$multiply": [0.40, "$load_stress_score"]},
                                {"$multiply": [0.35, "$thermal_stress_index"]},
                                {"$multiply": [0.25, "$power_quality_penalty"]},
                            ]
                        },
                        {
                            "$add": [
                                {"$multiply": [0.55, "$load_stress_score"]},
                                {"$multiply": [0.45, "$power_quality_penalty"]},
                            ]
                        },
                    ]
                },
                "peak_sub_score": {
                    "$max": [
                        "$load_stress_score",
                        "$thermal_stress_index",
                        "$power_quality_penalty",
                    ]
                },
                "crit_multiplier": {
                    "$add": [
                        1.0,
                        {"$multiply": [0.15, {"$subtract": ["$criticality_weight", 1.0]}]},
                    ]
                },
            }
        },
        {
            "$addFields": {
                "risk_score": {
                    "$round": [
                        {
                            "$min": [
                                100.0,
                                {
                                    "$max": [
                                        0.0,
                                        {
                                            "$multiply": [
                                                {
                                                    "$max": [
                                                        "$weighted_score",
                                                        {"$multiply": [0.85, "$peak_sub_score"]},
                                                    ]
                                                },
                                                "$crit_multiplier",
                                            ]
                                        },
                                    ]
                                },
                            ]
                        },
                        2,
                    ]
                }
            }
        },
        {
            "$addFields": {
                "risk_level": {
                    "$switch": {
                        "branches": [
                            {"case": {"$gte": ["$risk_score", CRITICAL_THRESHOLD]}, "then": "CRITICAL"},
                            {"case": {"$gte": ["$risk_score", HIGH_THRESHOLD]}, "then": "HIGH"},
                            {"case": {"$gte": ["$risk_score", WATCH_THRESHOLD]}, "then": "WATCH"},
                        ],
                        "default": "NORMAL",
                    }
                },
                "raw_reasons": {
                    "$filter": {
                        "input": [
                            {
                                "$cond": [
                                    {"$gt": ["$breaker_trip_count", 0]},
                                    {
                                        "$concat": [
                                            "Breaker trip event(s) detected (",
                                            {"$toString": "$breaker_trip_count"},
                                            " trips in window)",
                                        ]
                                    },
                                    None,
                                ]
                            },
                            {
                                "$cond": [
                                    {"$gte": ["$load_utilization_ratio", 0.85]},
                                    {
                                        "$concat": [
                                            "Elevated load utilization at ",
                                            _num_str({"$multiply": ["$load_utilization_ratio", 100.0]}, 1),
                                            "% of rated capacity",
                                        ]
                                    },
                                    None,
                                ]
                            },
                            {
                                "$cond": [
                                    {"$gte": ["$current_ramp_ratio_per_hr", 0.25]},
                                    {
                                        "$concat": [
                                            "Rapid load ramp detected (+",
                                            _num_str("$safe_current_slope", 1),
                                            " A/hr)",
                                        ]
                                    },
                                    None,
                                ]
                            },
                            {
                                "$cond": [
                                    {"$and": ["$has_oil_sensor", {"$gte": ["$oil_temp_ratio", 0.85]}]},
                                    {
                                        "$concat": [
                                            "Oil temperature reached ",
                                            _num_str("$max_oil_temp_c", 1),
                                            "C (",
                                            _num_str({"$multiply": ["$oil_temp_ratio", 100.0]}, 1),
                                            "% of ",
                                            _num_str("$max_oil_temp_c_limit", 1),
                                            "C limit)",
                                        ]
                                    },
                                    None,
                                ]
                            },
                            {
                                "$cond": [
                                    {"$and": ["$has_oil_sensor", {"$gte": ["$safe_oil_slope", 5.0]}]},
                                    {
                                        "$concat": [
                                            "Rapid oil temperature rise (+",
                                            _num_str("$safe_oil_slope", 1),
                                            " C/hr)",
                                        ]
                                    },
                                    None,
                                ]
                            },
                            {
                                "$cond": [
                                    {
                                        "$or": [
                                            {"$gt": ["$voltage_sag_count", 0]},
                                            {"$gte": ["$max_voltage_dev_pu", 0.06]},
                                        ]
                                    },
                                    {
                                        "$concat": [
                                            "Voltage sag/deviation observed (max ",
                                            _num_str("$max_voltage_dev_pu", 3),
                                            " pu, ",
                                            {"$toString": "$voltage_sag_count"},
                                            " sag events)",
                                        ]
                                    },
                                    None,
                                ]
                            },
                            {
                                "$cond": [
                                    {"$gt": ["$harmonic_spike_count", 0]},
                                    {
                                        "$concat": [
                                            "Harmonic distortion spike(s) recorded (",
                                            {"$toString": "$harmonic_spike_count"},
                                            " events)",
                                        ]
                                    },
                                    None,
                                ]
                            },
                            {
                                "$cond": [
                                    {"$lt": ["$safe_min_pf", 0.88]},
                                    {
                                        "$concat": [
                                            "Low power factor observed (min PF ",
                                            _num_str("$safe_min_pf", 3),
                                            ")",
                                        ]
                                    },
                                    None,
                                ]
                            },
                        ],
                        "as": "r",
                        "cond": {"$ne": ["$$r", None]},
                    }
                },
            }
        },
        {
            "$addFields": {
                "triggered_reasons": {
                    "$cond": [
                        {"$gt": [{"$size": "$raw_reasons"}, 0]},
                        "$raw_reasons",
                        ["All monitored electrical and thermal parameters within nominal operating limits"],
                    ]
                },
                "dominant_driver": {
                    "$switch": {
                        "branches": [
                            {"case": {"$gt": ["$breaker_trip_count", 0]}, "then": "breaker_trip"},
                            {
                                "case": {
                                    "$and": [
                                        {"$gte": ["$thermal_stress_index", "$load_stress_score"]},
                                        {"$gte": ["$thermal_stress_index", "$power_quality_penalty"]},
                                        {"$gte": ["$thermal_stress_index", 25.0]},
                                    ]
                                },
                                "then": "thermal_stress",
                            },
                            {
                                "case": {
                                    "$and": [
                                        {"$gte": ["$load_stress_score", "$power_quality_penalty"]},
                                        {"$gte": ["$load_stress_score", 25.0]},
                                    ]
                                },
                                "then": "load_overload",
                            },
                            {"case": {"$gte": ["$power_quality_penalty", 25.0]}, "then": "power_quality"},
                        ],
                        "default": "nominal",
                    }
                },
                "recommended_action": {
                    "$switch": {
                        "branches": [
                            {
                                "case": {"$gt": ["$breaker_trip_count", 0]},
                                "then": (
                                    "Dispatch field crew for fault patrol, inspect relay trip logs, "
                                    "and execute feeder reconfiguration via adjacent tie switches."
                                ),
                            },
                            {
                                "case": {
                                    "$and": [
                                        "$has_oil_sensor",
                                        {"$gte": ["$thermal_stress_index", 65.0]},
                                    ]
                                },
                                "then": (
                                    "Shift downstream load to adjacent feeder, inspect transformer "
                                    "cooling fans/radiators, and schedule oil DGA inspection."
                                ),
                            },
                            {
                                "case": {"$gte": ["$load_utilization_ratio", 1.0]},
                                "then": (
                                    "Initiate immediate load shifting via tie-switch reconfiguration "
                                    "or demand-response curtailment to relieve overloaded asset."
                                ),
                            },
                            {
                                "case": {
                                    "$or": [
                                        {"$gt": ["$voltage_sag_count", 0]},
                                        {"$lt": ["$safe_min_pf", 0.88]},
                                    ]
                                },
                                "then": (
                                    "Switch in feeder capacitor banks, verify substation OLTC tap "
                                    "range, and inspect upstream feeder for voltage drop sources."
                                ),
                            },
                            {
                                "case": {"$gt": ["$harmonic_spike_count", 0]},
                                "then": (
                                    "Inspect nonlinear industrial/commercial loads on feeder and "
                                    "verify harmonic filter bank status."
                                ),
                            },
                            {
                                "case": {"$gte": ["$risk_score", WATCH_THRESHOLD]},
                                "then": (
                                    "Increase SCADA monitoring cadence, track 15-minute load/oil "
                                    "trends, and pre-stage feeder load-transfer switching plan."
                                ),
                            },
                        ],
                        "default": "Continue standard automated SCADA monitoring; no operator action required.",
                    }
                },
                "risk_tier": {
                    "$switch": {
                        "branches": [
                            {"case": {"$gte": ["$risk_score", CRITICAL_THRESHOLD]}, "then": "CRITICAL"},
                            {"case": {"$gte": ["$risk_score", HIGH_THRESHOLD]}, "then": "HIGH"},
                            {"case": {"$gte": ["$risk_score", WATCH_THRESHOLD]}, "then": "MODERATE"},
                        ],
                        "default": "LOW",
                    }
                },
            }
        },
        {
            "$project": {
                "_id": 0,
                "asset_id": 1,
                "asset_name": 1,
                "asset_type": 1,
                "feeder_id": 1,
                "substation_id": 1,
                "upstream_feeder_id": 1,
                "zone_type": 1,
                "window_start": {"$literal": ws},
                "window_end": {"$literal": we},
                "sample_count": 1,
                "ratings": {
                    "rated_kva": "$rated_kva",
                    "max_current_a": "$max_current_a_rating",
                    "max_oil_temp_c": "$max_oil_temp_c_limit",
                },
                "window_metrics": {
                    "peak_active_power_kw": {"$round": ["$peak_active_power_kw", 2]},
                    "peak_apparent_kva": {"$round": ["$peak_apparent_kva", 2]},
                    "peak_current_a": {"$round": ["$peak_current_a", 2]},
                    "rolling_avg_power_kw": {"$round": ["$rolling_avg_power_kw", 2]},
                    "rolling_avg_current_a": {"$round": ["$rolling_avg_current_a", 2]},
                    "rolling_avg_oil_temp_c": {
                        "$cond": [
                            {"$ne": ["$rolling_avg_oil_temp_c", None]},
                            {"$round": ["$rolling_avg_oil_temp_c", 2]},
                            None,
                        ]
                    },
                    "max_power_slope_kw_per_hr": {"$round": ["$safe_power_slope", 2]},
                    "max_current_slope_a_per_hr": {"$round": ["$safe_current_slope", 2]},
                    "max_oil_temp_slope_c_per_hr": {
                        "$cond": ["$has_oil_sensor", {"$round": ["$safe_oil_slope", 2]}, None]
                    },
                    "latest_power_delta_kw": {"$round": ["$latest_power_delta_kw", 2]},
                    "latest_current_delta_a": {"$round": ["$latest_current_delta_a", 2]},
                    "latest_oil_temp_delta_c": {
                        "$cond": [
                            {"$ne": ["$latest_oil_temp_delta_c", None]},
                            {"$round": ["$latest_oil_temp_delta_c", 2]},
                            None,
                        ]
                    },
                    "max_oil_temp_c": {
                        "$cond": ["$has_oil_sensor", {"$round": ["$max_oil_temp_c", 2]}, None]
                    },
                    "avg_ambient_temp_c": {"$round": ["$avg_ambient_temp_c", 2]},
                    "max_voltage_dev_pu": {"$round": ["$max_voltage_dev_pu", 4]},
                    "min_power_factor": {
                        "$cond": [
                            {"$ne": ["$min_power_factor", None]},
                            {"$round": ["$min_power_factor", 3]},
                            None,
                        ]
                    },
                    "voltage_sag_count": "$voltage_sag_count",
                    "harmonic_spike_count": "$harmonic_spike_count",
                    "breaker_trip_count": "$breaker_trip_count",
                },
                "load_utilization_ratio": 1,
                "load_stress_score": 1,
                "thermal_stress_index": 1,
                "power_quality_penalty": 1,
                "risk_score": 1,
                "risk_level": 1,
                "risk_tier": 1,
                "dominant_driver": 1,
                "triggered_reasons": 1,
                "recommended_action": 1,
                # Compatibility summary fields for downstream dashboard/alerts
                "avg_utilization_pct": {
                    "$round": [
                        {
                            "$multiply": [
                                {"$divide": ["$avg_current_a", "$max_current_a_rating"]},
                                100.0,
                            ]
                        },
                        2,
                    ]
                },
                "max_utilization_pct": {"$round": [{"$multiply": ["$load_utilization_ratio", 100.0]}, 2]},
                "max_current_a": {"$round": ["$peak_current_a", 2]},
                "max_oil_temp_c": {
                    "$cond": ["$has_oil_sensor", {"$round": ["$max_oil_temp_c", 2]}, None]
                },
                "max_voltage_dev_pu": {"$round": ["$max_voltage_dev_pu", 4]},
                "breaker_trips": "$breaker_trip_count",
                "computed_at": "$$NOW",
            }
        },
    ]

    if include_merge:
        pipeline.append(
            {
                "$merge": {
                    "into": cfg.risk_collection,
                    "on": ["asset_id", "window_end"],
                    "whenMatched": "replace",
                    "whenNotMatched": "insert",
                }
            }
        )

    return pipeline


# --------------------------------------------------------------------------------------
# Python fallback (for mongomock, which lacks $setWindowFields / $merge)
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


def _compute_snapshots_fallback(
    db: Database[dict[str, Any]],
    window_start: datetime,
    window_end: datetime,
    *,
    settings: GridSettings,
    feeder_id: str | None = None,
    substation_id: str | None = None,
    rolling_window_minutes: int = 15,
) -> list[dict[str, Any]]:
    """Compute risk_snapshots documents with identical semantics when running on mongomock."""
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
        safe_min_pf = min_pf if min_pf is not None else 1.0

        load_util_ratio = round(max(peak_apparent / rated_kva, peak_current / max_curr_rating), 4)
        current_ramp_ratio = max(0.0, current_slope / max_curr_rating)

        if load_util_ratio <= 0.65:
            base_load = 0.0
        elif load_util_ratio <= 1.0:
            base_load = ((load_util_ratio - 0.65) / 0.35) * 60.0
        else:
            base_load = 60.0 + ((load_util_ratio - 1.0) / 0.30) * 40.0
        ramp_add = min(12.0, max(0.0, current_ramp_ratio - 0.20) * 15.0)
        load_stress_score = round(_clamp(base_load + ramp_add), 2)

        oil_ratio = (max_oil / max_oil_limit) if (has_oil and max_oil is not None) else 0.0
        if not has_oil:
            thermal_stress_index = 0.0
        else:
            if oil_ratio <= 0.65:
                base_th = 0.0
            elif oil_ratio <= 0.95:
                base_th = ((oil_ratio - 0.65) / 0.30) * 65.0
            else:
                base_th = 65.0 + ((oil_ratio - 0.95) / 0.20) * 35.0
            slope_add = min(25.0, max(0.0, oil_slope - 3.0) * 2.0)
            thermal_stress_index = round(_clamp(base_th + slope_add), 2)

        v_pen = min(35.0, max(0.0, max_v_dev - 0.03) / 0.09 * 35.0)
        pf_pen = min(20.0, max(0.0, 0.92 - safe_min_pf) / 0.14 * 20.0)
        pq_penalty = round(
            _clamp(v_pen + pf_pen + min(30.0, sag_count * 10.0) + min(25.0, harm_count * 12.0) + min(65.0, trip_count * 45.0)),
            2,
        )

        if has_oil:
            weighted = 0.40 * load_stress_score + 0.35 * thermal_stress_index + 0.25 * pq_penalty
        else:
            weighted = 0.55 * load_stress_score + 0.45 * pq_penalty
        peak_sub = max(load_stress_score, thermal_stress_index, pq_penalty)
        crit_mult = 1.0 + 0.15 * (crit_weight - 1.0)
        risk_score = round(_clamp(max(weighted, 0.85 * peak_sub) * crit_mult), 2)

        if risk_score >= CRITICAL_THRESHOLD:
            risk_level = "CRITICAL"
        elif risk_score >= HIGH_THRESHOLD:
            risk_level = "HIGH"
        elif risk_score >= WATCH_THRESHOLD:
            risk_level = "WATCH"
        else:
            risk_level = "NORMAL"

        reasons: list[str] = []
        if trip_count > 0:
            reasons.append(f"Breaker trip event(s) detected ({trip_count} trips in window)")
        if load_util_ratio >= 0.85:
            reasons.append(f"Elevated load utilization at {load_util_ratio * 100.0:.1f}% of rated capacity")
        if current_ramp_ratio >= 0.25:
            reasons.append(f"Rapid load ramp detected (+{current_slope:.1f} A/hr)")
        if has_oil and max_oil is not None and oil_ratio >= 0.85:
            reasons.append(
                f"Oil temperature reached {max_oil:.1f}C ({oil_ratio * 100.0:.1f}% of {max_oil_limit:.1f}C limit)"
            )
        if has_oil and oil_slope >= 5.0:
            reasons.append(f"Rapid oil temperature rise (+{oil_slope:.1f} C/hr)")
        if sag_count > 0 or max_v_dev >= 0.06:
            reasons.append(f"Voltage sag/deviation observed (max {max_v_dev:.3f} pu, {sag_count} sag events)")
        if harm_count > 0:
            reasons.append(f"Harmonic distortion spike(s) recorded ({harm_count} events)")
        if safe_min_pf < 0.88:
            reasons.append(f"Low power factor observed (min PF {safe_min_pf:.3f})")
        if not reasons:
            reasons.append("All monitored electrical and thermal parameters within nominal operating limits")

        if trip_count > 0:
            dominant = "breaker_trip"
            action = (
                "Dispatch field crew for fault patrol, inspect relay trip logs, "
                "and execute feeder reconfiguration via adjacent tie switches."
            )
        elif has_oil and thermal_stress_index >= 65.0:
            dominant = "thermal_stress"
            action = (
                "Shift downstream load to adjacent feeder, inspect transformer "
                "cooling fans/radiators, and schedule oil DGA inspection."
            )
        elif load_util_ratio >= 1.0:
            dominant = "load_overload"
            action = (
                "Initiate immediate load shifting via tie-switch reconfiguration "
                "or demand-response curtailment to relieve overloaded asset."
            )
        elif sag_count > 0 or safe_min_pf < 0.88:
            dominant = "power_quality"
            action = (
                "Switch in feeder capacitor banks, verify substation OLTC tap "
                "range, and inspect upstream feeder for voltage drop sources."
            )
        elif harm_count > 0:
            dominant = "power_quality"
            action = (
                "Inspect nonlinear industrial/commercial loads on feeder and "
                "verify harmonic filter bank status."
            )
        elif risk_score >= WATCH_THRESHOLD:
            dominant = (
                "thermal_stress"
                if thermal_stress_index >= load_stress_score
                else "load_overload"
            )
            action = (
                "Increase SCADA monitoring cadence, track 15-minute load/oil "
                "trends, and pre-stage feeder load-transfer switching plan."
            )
        else:
            dominant = "nominal"
            action = "Continue standard automated SCADA monitoring; no operator action required."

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
                "load_utilization_ratio": load_util_ratio,
                "load_stress_score": load_stress_score,
                "thermal_stress_index": thermal_stress_index,
                "power_quality_penalty": pq_penalty,
                "risk_score": risk_score,
                "risk_level": risk_level,
                "risk_tier": _LEVEL_TO_TIER[risk_level],
                "dominant_driver": dominant,
                "triggered_reasons": reasons,
                "recommended_action": action,
                "avg_utilization_pct": round((avg_current / max_curr_rating) * 100.0, 2),
                "max_utilization_pct": round(load_util_ratio * 100.0, 2),
                "max_current_a": round(peak_current, 2),
                "max_oil_temp_c": round(max_oil, 2) if max_oil is not None else None,
                "max_voltage_dev_pu": round(max_v_dev, 4),
                "breaker_trips": trip_count,
                "computed_at": now,
            }
        )

    return snapshots


# --------------------------------------------------------------------------------------
# Active Incident Upsert (HIGH / CRITICAL -> grid_incidents)
# --------------------------------------------------------------------------------------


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
        {"status": {"$in": [IncidentStatus.OPEN.value, IncidentStatus.ACKNOWLEDGED.value]}},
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
            if existing is not None:
                incident_id = existing["incident_id"]
                opened_at = existing["opened_at"]
                status = existing["status"]
                acknowledged_by = existing.get("acknowledged_by")
            else:
                incident_id = f"INC-{asset_id}-{we.strftime('%Y%m%d')}"
                prior = inc_coll.find_one({"incident_id": incident_id}, {"_id": 0})
                opened_at = prior["opened_at"] if prior else we
                status = (
                    prior["status"]
                    if prior and prior.get("status") == IncidentStatus.ACKNOWLEDGED.value
                    else IncidentStatus.OPEN.value
                )
                acknowledged_by = prior.get("acknowledged_by") if prior else None

            reasons = list(snap.get("triggered_reasons") or [])
            action = str(snap.get("recommended_action", ""))
            summary = f"{level} risk ({snap['risk_score']:.1f}/100) on {snap['asset_name']}: " + "; ".join(reasons)

            doc = {
                "incident_id": incident_id,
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
                "risk_tier": _LEVEL_TO_TIER[level],
                "dominant_driver": driver,
                "triggered_reasons": reasons,
                "recommended_action": action,
                "summary": summary,
                "window_start": snap["window_start"],
                "window_end": we,
                "opened_at": opened_at,
                "updated_at": now,
                "resolved_at": None,
                "acknowledged_by": acknowledged_by,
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
                    "risk_tier": _LEVEL_TO_TIER.get(level, "LOW"),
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


# --------------------------------------------------------------------------------------
# Orchestrator
# --------------------------------------------------------------------------------------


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
    """Run the MongoDB risk assessment pipeline and upsert HIGH/CRITICAL grid_incidents."""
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
        list(get_telemetry_collection(db=db, settings=cfg).aggregate(pipeline, allowDiskUse=True))
        write_stats = None
    else:
        docs = _compute_snapshots_fallback(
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


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the MongoDB $setWindowFields + $merge grid risk assessment pipeline."
    )
    parser.add_argument("--window-minutes", type=int, default=90, help="Lookback window in minutes (default: 90).")
    parser.add_argument("--rolling-minutes", type=int, default=15, help="Rolling $setWindowFields window in minutes (default: 15).")
    parser.add_argument("--as-of", type=str, default="latest", help="Window end: 'latest', 'now', or ISO-8601 UTC.")
    parser.add_argument("--feeder-id", type=str, default=None, help="Optional feeder_id filter.")
    parser.add_argument("--substation-id", type=str, default=None, help="Optional substation_id filter.")
    parser.add_argument("--mode", choices=["auto", "merge", "python_fallback"], default="auto")
    parser.add_argument("--print-pipeline", action="store_true", help="Print the aggregation pipeline JSON and exit.")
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
        end_dt = (
            datetime.now(timezone.utc).replace(microsecond=0)
            if args.as_of in ("latest", "now")
            else datetime.fromisoformat(args.as_of.replace("Z", "+00:00")).astimezone(timezone.utc)
        )
        start_dt = end_dt - timedelta(minutes=args.window_minutes)
        pipeline = build_risk_pipeline(
            window_start=start_dt,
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
        print(json.dumps(summary, indent=2, default=str))
        return 0
    finally:
        if mock_client is not None:
            mock_client.close()
        else:
            close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
