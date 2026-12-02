"""Modular MongoDB Aggregation Pipeline stage builders for grid risk assessment.

Separates pure pipeline construction from database execution so individual
MongoDB stages (``$match``, ``$group``, ``$lookup``, ``$addFields``, ``$project``,
``$merge``) can be inspected, tested, and reasoned about independently.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from typing import Any

from src.config import GridSettings, get_settings
from src.logging_utils import configure_logging
from src.risk.scoring import (
    CRITICAL_THRESHOLD,
    HIGH_THRESHOLD,
    WATCH_THRESHOLD,
    WEIGHT_BREAKER,
    WEIGHT_FREQUENCY,
    WEIGHT_TEMPERATURE,
    WEIGHT_THERMAL,
    WEIGHT_VOLTAGE,
)

ALLOWED_METADATA_FIELDS = frozenset({"asset_id", "feeder_id", "substation_id", "zone_type"})


def _num_str(expr: Any, decimals: int = 1) -> dict[str, Any]:
    return {"$toString": {"$round": [expr, decimals]}}


def _build_match_stage(
    window_start: datetime,
    window_end: datetime,
    zone_type: str | None = None,
) -> dict[str, Any]:
    match_filter: dict[str, Any] = {"timestamp": {"$gte": window_start, "$lt": window_end}}
    if zone_type:
        match_filter["metadata.zone_type"] = zone_type
    return {"$match": match_filter}


def _build_group_stage(nominal_hz: float) -> dict[str, Any]:
    return {
        "$group": {
            "_id": "$metadata.asset_id",
            "feeder_id": {"$first": "$metadata.feeder_id"},
            "substation_id": {"$first": "$metadata.substation_id"},
            "zone_type": {"$first": "$metadata.zone_type"},
            "sample_count": {"$sum": 1},
            "avg_utilization_pct": {"$avg": "$utilization_pct"},
            "max_utilization_pct": {"$max": "$utilization_pct"},
            "max_current_a": {"$max": "$current_a"},
            "min_voltage_pu": {"$min": "$voltage_pu"},
            "max_voltage_pu": {"$max": "$voltage_pu"},
            "max_voltage_dev_pu": {"$max": {"$abs": {"$subtract": ["$voltage_pu", 1.0]}}},
            "max_freq_dev_hz": {
                "$max": {"$abs": {"$subtract": ["$frequency_hz", nominal_hz]}}
            },
            "max_oil_temp_c": {"$max": "$oil_temp_c"},
            "breaker_trips": {
                "$sum": {"$cond": [{"$eq": ["$breaker_status", "TRIPPED"]}, 1, 0]}
            },
        }
    }


def _build_topology_lookup_stages(topology_collection: str) -> list[dict[str, Any]]:
    return [
        {
            "$lookup": {
                "from": topology_collection,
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
                "max_oil_temp_limit_c": {"$ifNull": ["$topology.max_oil_temp_c", 95.0]},
                "criticality_weight": {"$ifNull": ["$topology.criticality_weight", 1.0]},
                "effective_util": {
                    "$add": [
                        {"$multiply": [0.75, "$max_utilization_pct"]},
                        {"$multiply": [0.25, "$avg_utilization_pct"]},
                    ]
                },
            }
        },
    ]


def _piecewise_score(
    field_expr: Any,
    safe_cutoff: float | dict[str, Any],
    warn_cutoff: float | dict[str, Any],
    warn_span: float,
    warn_weight: float,
    crit_span: float,
    crit_weight: float,
) -> dict[str, Any]:
    """Build a clamped, 2-decimal rounded two-segment piecewise MongoDB score expression."""
    return {
        "$round": [
            {
                "$min": [
                    100.0,
                    {
                        "$max": [
                            0.0,
                            {
                                "$cond": [
                                    {"$lte": [field_expr, safe_cutoff]},
                                    0.0,
                                    {
                                        "$cond": [
                                            {"$lte": [field_expr, warn_cutoff]},
                                            {
                                                "$multiply": [
                                                    {
                                                        "$divide": [
                                                            {"$subtract": [field_expr, safe_cutoff]},
                                                            warn_span,
                                                        ]
                                                    },
                                                    warn_weight,
                                                ]
                                            },
                                            {
                                                "$add": [
                                                    warn_weight,
                                                    {
                                                        "$multiply": [
                                                            {
                                                                "$divide": [
                                                                    {"$subtract": [field_expr, warn_cutoff]},
                                                                    crit_span,
                                                                ]
                                                            },
                                                            crit_weight,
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
                ]
            },
            2,
        ]
    }


def _build_factor_score_stage() -> dict[str, Any]:
    oil_safe_floor = {"$subtract": ["$max_oil_temp_limit_c", 25.0]}
    return {
        "$addFields": {
            "thermal_score": _piecewise_score(
                "$effective_util", 70.0, 95.0, 25.0, 60.0, 20.0, 40.0
            ),
            "voltage_score": _piecewise_score(
                "$max_voltage_dev_pu", 0.02, 0.06, 0.04, 60.0, 0.06, 40.0
            ),
            "frequency_score": _piecewise_score(
                "$max_freq_dev_hz", 0.05, 0.25, 0.20, 60.0, 0.25, 40.0
            ),
            "temperature_score": _piecewise_score(
                "$max_oil_temp_c",
                oil_safe_floor,
                "$max_oil_temp_limit_c",
                25.0,
                70.0,
                15.0,
                30.0,
            ),
            "breaker_trip_score": {
                "$cond": [
                    {"$lte": ["$breaker_trips", 0]},
                    0.0,
                    {"$cond": [{"$eq": ["$breaker_trips", 1]}, 85.0, 100.0]},
                ]
            },
        }
    }


def _build_composite_risk_stages(cfg: GridSettings) -> list[dict[str, Any]]:
    return [
        {
            "$addFields": {
                "weighted_score": {
                    "$add": [
                        {"$multiply": [WEIGHT_THERMAL, "$thermal_score"]},
                        {"$multiply": [WEIGHT_VOLTAGE, "$voltage_score"]},
                        {"$multiply": [WEIGHT_FREQUENCY, "$frequency_score"]},
                        {"$multiply": [WEIGHT_TEMPERATURE, "$temperature_score"]},
                        {"$multiply": [WEIGHT_BREAKER, "$breaker_trip_score"]},
                    ]
                },
                "peak_score": {
                    "$max": [
                        "$thermal_score",
                        "$voltage_score",
                        "$frequency_score",
                        "$temperature_score",
                        "$breaker_trip_score",
                    ]
                },
                "crit_multiplier": {
                    "$add": [
                        1.0,
                        {"$multiply": [0.25, {"$subtract": ["$criticality_weight", 1.0]}]},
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
                                                        {"$multiply": [0.82, "$peak_score"]},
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
                },
            }
        },
        {
            "$addFields": {
                "risk_tier": {
                    "$switch": {
                        "branches": [
                            {
                                "case": {"$gte": ["$risk_score", cfg.critical_risk_threshold]},
                                "then": "CRITICAL",
                            },
                            {
                                "case": {"$gte": ["$risk_score", cfg.high_risk_threshold]},
                                "then": "HIGH",
                            },
                            {
                                "case": {"$gte": ["$risk_score", cfg.moderate_risk_threshold]},
                                "then": "MODERATE",
                            },
                        ],
                        "default": "LOW",
                    }
                },
                "dominant_driver": {
                    "$cond": [
                        {"$lt": ["$peak_score", 20.0]},
                        "nominal",
                        {
                            "$switch": {
                                "branches": [
                                    {
                                        "case": {"$eq": ["$peak_score", "$breaker_trip_score"]},
                                        "then": "breaker_trip",
                                    },
                                    {
                                        "case": {"$eq": ["$peak_score", "$thermal_score"]},
                                        "then": "thermal_overload",
                                    },
                                    {
                                        "case": {"$eq": ["$peak_score", "$temperature_score"]},
                                        "then": "thermal_overtemperature",
                                    },
                                    {
                                        "case": {"$eq": ["$peak_score", "$voltage_score"]},
                                        "then": "voltage_instability",
                                    },
                                    {
                                        "case": {"$eq": ["$peak_score", "$frequency_score"]},
                                        "then": "frequency_excursion",
                                    },
                                ],
                                "default": "nominal",
                            }
                        },
                    ]
                },
            }
        },
    ]


def _build_project_stage(window_start: datetime, window_end: datetime) -> dict[str, Any]:
    return {
        "$project": {
            "_id": 0,
            "asset_id": 1,
            "asset_name": 1,
            "asset_type": 1,
            "feeder_id": 1,
            "substation_id": 1,
            "zone_type": 1,
            "window_start": {"$literal": window_start},
            "window_end": {"$literal": window_end},
            "sample_count": 1,
            "avg_utilization_pct": {"$round": ["$avg_utilization_pct", 2]},
            "max_utilization_pct": {"$round": ["$max_utilization_pct", 2]},
            "max_current_a": {"$round": ["$max_current_a", 2]},
            "min_voltage_pu": {"$round": ["$min_voltage_pu", 4]},
            "max_voltage_pu": {"$round": ["$max_voltage_pu", 4]},
            "max_voltage_dev_pu": {"$round": ["$max_voltage_dev_pu", 4]},
            "max_freq_dev_hz": {"$round": ["$max_freq_dev_hz", 4]},
            "max_oil_temp_c": {"$round": ["$max_oil_temp_c", 2]},
            "breaker_trips": 1,
            "criticality_weight": 1,
            "factors": {
                "thermal_score": "$thermal_score",
                "voltage_score": "$voltage_score",
                "frequency_score": "$frequency_score",
                "temperature_score": "$temperature_score",
                "breaker_trip_score": "$breaker_trip_score",
            },
            "risk_score": 1,
            "risk_tier": 1,
            "dominant_driver": 1,
            "computed_at": "$$NOW",
        }
    }


def _build_merge_stage(risk_collection: str) -> dict[str, Any]:
    return {
        "$merge": {
            "into": risk_collection,
            "on": ["asset_id", "window_start", "window_end"],
            "whenMatched": "replace",
            "whenNotMatched": "insert",
        }
    }


def build_risk_aggregation_pipeline(
    window_start: datetime,
    window_end: datetime,
    settings: GridSettings | None = None,
    zone_type: str | None = None,
    include_merge: bool = True,
) -> list[dict[str, Any]]:
    """Construct the native MongoDB Aggregation Pipeline (ending in idempotent $merge)."""
    cfg = settings or get_settings()
    ws = window_start.astimezone(timezone.utc)
    we = window_end.astimezone(timezone.utc)

    pipeline: list[dict[str, Any]] = [
        _build_match_stage(ws, we, zone_type=zone_type),
        _build_group_stage(cfg.nominal_frequency_hz),
        *_build_topology_lookup_stages(cfg.topology_collection),
        _build_factor_score_stage(),
        *_build_composite_risk_stages(cfg),
        _build_project_stage(ws, we),
    ]
    if include_merge:
        pipeline.append(_build_merge_stage(cfg.risk_collection))
    return pipeline


def _build_window_fields_stages(rolling_window_minutes: int) -> list[dict[str, Any]]:
    win = {"range": [-rolling_window_minutes, "current"], "unit": "minute"}
    return [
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
                # MongoDB $derivative requires numeric input; feeders (oil_temp_c=None) coalesce to 0.0
                # and are masked out downstream via has_oil_sensor = (max_oil_temp_c != None).
                "_oil_temp_num": {"$ifNull": ["$oil_temp_c", 0.0]},
                "_event_flag": {
                    "$ifNull": [
                        "$event_flag",
                        {"$cond": [{"$eq": ["$breaker_status", "TRIPPED"]}, "BREAKER_TRIP", "NONE"]},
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
                    "rolling_avg_power_kw": {"$avg": "$_active_power_kw", "window": win},
                    "rolling_avg_current_a": {"$avg": "$_current_a", "window": win},
                    "rolling_avg_oil_temp_c": {"$avg": "$oil_temp_c", "window": win},
                    "power_slope_kw_per_hr": {
                        "$derivative": {"input": "$_active_power_kw", "unit": "hour"},
                        "window": win,
                    },
                    "current_slope_a_per_hr": {
                        "$derivative": {"input": "$_current_a", "unit": "hour"},
                        "window": win,
                    },
                    "oil_temp_slope_c_per_hr": {
                        "$derivative": {"input": "$_oil_temp_num", "unit": "hour"},
                        "window": win,
                    },
                    "prev_power_kw": {"$shift": {"output": "$_active_power_kw", "by": -1, "default": None}},
                    "prev_current_a": {"$shift": {"output": "$_current_a", "by": -1, "default": None}},
                    "prev_oil_temp_c": {"$shift": {"output": "$oil_temp_c", "by": -1, "default": None}},
                },
            }
        },
        {
            "$addFields": {
                "power_delta_kw": {
                    "$cond": [{"$ne": ["$prev_power_kw", None]}, {"$subtract": ["$_active_power_kw", "$prev_power_kw"]}, 0.0]
                },
                "current_delta_a": {
                    "$cond": [{"$ne": ["$prev_current_a", None]}, {"$subtract": ["$_current_a", "$prev_current_a"]}, 0.0]
                },
                "oil_temp_delta_c": {
                    "$cond": [
                        {"$and": [{"$ne": ["$oil_temp_c", None]}, {"$ne": ["$prev_oil_temp_c", None]}]},
                        {"$subtract": ["$oil_temp_c", "$prev_oil_temp_c"]},
                        None,
                    ]
                },
                "apparent_power_kva": {
                    "$sqrt": {"$add": [{"$pow": ["$_active_power_kw", 2]}, {"$pow": ["$_reactive_power_kvar", 2]}]}
                },
            }
        },
    ]


def _build_windowed_group_and_lookup_stages(topology_collection: str) -> list[dict[str, Any]]:
    return [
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
                "voltage_sag_count": {"$sum": {"$cond": [{"$eq": ["$_event_flag", "VOLTAGE_SAG"]}, 1, 0]}},
                "harmonic_spike_count": {"$sum": {"$cond": [{"$eq": ["$_event_flag", "HARMONIC_SPIKE"]}, 1, 0]}},
                "breaker_trip_count": {
                    "$sum": {
                        "$cond": [
                            {"$or": [{"$eq": ["$_event_flag", "BREAKER_TRIP"]}, {"$eq": ["$breaker_status", "TRIPPED"]}]},
                            1,
                            0,
                        ]
                    }
                },
            }
        },
        {
            "$lookup": {
                "from": topology_collection,
                "localField": "_id",
                "foreignField": "asset_id",
                "as": "topology",
            }
        },
        {"$unwind": {"path": "$topology", "preserveNullAndEmptyArrays": True}},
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
    ]


def _build_windowed_scoring_stages() -> list[dict[str, Any]]:
    max_util_expr = {"$max": ["$apparent_util_ratio", "$current_util_ratio"]}
    load_base = _piecewise_score(max_util_expr, 0.65, 1.0, 0.35, 60.0, 0.30, 40.0)
    oil_base = _piecewise_score("$oil_temp_ratio", 0.65, 0.95, 0.30, 65.0, 0.20, 35.0)
    return [
        {
            "$addFields": {
                "apparent_util_ratio": {"$divide": ["$peak_apparent_kva", "$rated_kva"]},
                "current_util_ratio": {"$divide": ["$peak_current_a", "$max_current_a_rating"]},
                "oil_temp_ratio": {"$cond": ["$has_oil_sensor", {"$divide": ["$max_oil_temp_c", "$max_oil_temp_c_limit"]}, 0.0]},
                "current_ramp_ratio_per_hr": {"$max": [0.0, {"$divide": ["$safe_current_slope", "$max_current_a_rating"]}]},
            }
        },
        {
            "$addFields": {
                "load_utilization_ratio": {"$round": [max_util_expr, 4]},
                "load_stress_score": {
                    "$round": [
                        {
                            "$min": [
                                100.0,
                                {
                                    "$add": [
                                        load_base,
                                        {"$min": [12.0, {"$multiply": [{"$max": [0.0, {"$subtract": ["$current_ramp_ratio_per_hr", 0.20]}]}, 15.0]}]},
                                    ]
                                },
                            ]
                        },
                        2,
                    ]
                },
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
                                                oil_base,
                                                {"$min": [25.0, {"$multiply": [{"$max": [0.0, {"$subtract": ["$safe_oil_slope", 3.0]}]}, 2.0]}]},
                                            ]
                                        },
                                    ]
                                },
                            ]
                        },
                        2,
                    ]
                },
                "power_quality_penalty": {
                    "$round": [
                        {
                            "$min": [
                                100.0,
                                {
                                    "$add": [
                                        {"$min": [35.0, {"$multiply": [{"$divide": [{"$max": [0.0, {"$subtract": ["$max_voltage_dev_pu", 0.03]}]}, 0.09]}, 35.0]}]},
                                        {"$min": [20.0, {"$multiply": [{"$divide": [{"$max": [0.0, {"$subtract": [0.92, "$safe_min_pf"]}]}, 0.14]}, 20.0]}]},
                                        {"$min": [30.0, {"$multiply": ["$voltage_sag_count", 10.0]}]},
                                        {"$min": [25.0, {"$multiply": ["$harmonic_spike_count", 12.0]}]},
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
                "peak_sub_score": {"$max": ["$load_stress_score", "$thermal_stress_index", "$power_quality_penalty"]},
                "crit_multiplier": {"$add": [1.0, {"$multiply": [0.15, {"$subtract": ["$criticality_weight", 1.0]}]}]},
            }
        },
        {
            "$addFields": {
                "risk_score": {
                    "$round": [
                        {
                            "$min": [
                                100.0,
                                {"$max": [0.0, {"$multiply": [{"$max": ["$weighted_score", {"$multiply": [0.85, "$peak_sub_score"]}]}, "$crit_multiplier"]}]},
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
                            {"$cond": [{"$gt": ["$breaker_trip_count", 0]}, {"$concat": ["Breaker trip event(s) detected (", {"$toString": "$breaker_trip_count"}, " trips in window)"]}, None]},
                            {"$cond": [{"$gte": ["$load_utilization_ratio", 0.85]}, {"$concat": ["Elevated load utilization at ", _num_str({"$multiply": ["$load_utilization_ratio", 100.0]}, 1), "% of rated capacity"]}, None]},
                            {"$cond": [{"$gte": ["$current_ramp_ratio_per_hr", 0.25]}, {"$concat": ["Rapid load ramp detected (+", _num_str("$safe_current_slope", 1), " A/hr)"]}, None]},
                            {"$cond": [{"$and": ["$has_oil_sensor", {"$gte": ["$oil_temp_ratio", 0.85]}]}, {"$concat": ["Oil temperature reached ", _num_str("$max_oil_temp_c", 1), "C (", _num_str({"$multiply": ["$oil_temp_ratio", 100.0]}, 1), "% of ", _num_str("$max_oil_temp_c_limit", 1), "C limit)"]}, None]},
                            {"$cond": [{"$and": ["$has_oil_sensor", {"$gte": ["$safe_oil_slope", 5.0]}]}, {"$concat": ["Rapid oil temperature rise (+", _num_str("$safe_oil_slope", 1), " C/hr)"]}, None]},
                            {"$cond": [{"$or": [{"$gt": ["$voltage_sag_count", 0]}, {"$gte": ["$max_voltage_dev_pu", 0.06]}]}, {"$concat": ["Voltage sag/deviation observed (max ", _num_str("$max_voltage_dev_pu", 3), " pu, ", {"$toString": "$voltage_sag_count"}, " sag events)"]}, None]},
                            {"$cond": [{"$gt": ["$harmonic_spike_count", 0]}, {"$concat": ["Harmonic distortion spike(s) recorded (", {"$toString": "$harmonic_spike_count"}, " events)"]}, None]},
                            {"$cond": [{"$lt": ["$safe_min_pf", 0.88]}, {"$concat": ["Low power factor observed (min PF ", _num_str("$safe_min_pf", 3), ")"]}, None]},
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
                            {"case": {"$and": [{"$gte": ["$thermal_stress_index", "$load_stress_score"]}, {"$gte": ["$thermal_stress_index", "$power_quality_penalty"]}, {"$gte": ["$thermal_stress_index", 25.0]}]}, "then": "thermal_stress"},
                            {"case": {"$and": [{"$gte": ["$load_stress_score", "$power_quality_penalty"]}, {"$gte": ["$load_stress_score", 25.0]}]}, "then": "load_overload"},
                            {"case": {"$gte": ["$power_quality_penalty", 25.0]}, "then": "power_quality"},
                        ],
                        "default": "nominal",
                    }
                },
                "recommended_action": {
                    "$switch": {
                        "branches": [
                            {"case": {"$gt": ["$breaker_trip_count", 0]}, "then": "Dispatch field crew for fault patrol, inspect relay trip logs, and execute feeder reconfiguration via adjacent tie switches."},
                            {"case": {"$and": ["$has_oil_sensor", {"$gte": ["$thermal_stress_index", 65.0]}]}, "then": "Shift downstream load to adjacent feeder, inspect transformer cooling fans/radiators, and schedule oil DGA inspection."},
                            {"case": {"$gte": ["$load_utilization_ratio", 1.0]}, "then": "Initiate immediate load shifting via tie-switch reconfiguration or demand-response curtailment to relieve overloaded asset."},
                            {"case": {"$or": [{"$gt": ["$voltage_sag_count", 0]}, {"$lt": ["$safe_min_pf", 0.88]}]}, "then": "Switch in feeder capacitor banks, verify substation OLTC tap range, and inspect upstream feeder for voltage drop sources."},
                            {"case": {"$gt": ["$harmonic_spike_count", 0]}, "then": "Inspect nonlinear industrial/commercial loads on feeder and verify harmonic filter bank status."},
                            {"case": {"$gte": ["$risk_score", WATCH_THRESHOLD]}, "then": "Increase SCADA monitoring cadence, track 15-minute load/oil trends, and pre-stage feeder load-transfer switching plan."},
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
    ]


def _build_windowed_project_stage(window_start: datetime, window_end: datetime) -> dict[str, Any]:
    return {
        "$project": {
            "_id": 0,
            "asset_id": 1,
            "asset_name": 1,
            "asset_type": 1,
            "feeder_id": 1,
            "substation_id": 1,
            "upstream_feeder_id": 1,
            "zone_type": 1,
            "window_start": {"$literal": window_start},
            "window_end": {"$literal": window_end},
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
                "rolling_avg_oil_temp_c": {"$cond": [{"$ne": ["$rolling_avg_oil_temp_c", None]}, {"$round": ["$rolling_avg_oil_temp_c", 2]}, None]},
                "max_power_slope_kw_per_hr": {"$round": ["$safe_power_slope", 2]},
                "max_current_slope_a_per_hr": {"$round": ["$safe_current_slope", 2]},
                "max_oil_temp_slope_c_per_hr": {"$cond": ["$has_oil_sensor", {"$round": ["$safe_oil_slope", 2]}, None]},
                "latest_power_delta_kw": {"$round": ["$latest_power_delta_kw", 2]},
                "latest_current_delta_a": {"$round": ["$latest_current_delta_a", 2]},
                "latest_oil_temp_delta_c": {"$cond": [{"$ne": ["$latest_oil_temp_delta_c", None]}, {"$round": ["$latest_oil_temp_delta_c", 2]}, None]},
                "max_oil_temp_c": {"$cond": ["$has_oil_sensor", {"$round": ["$max_oil_temp_c", 2]}, None]},
                "avg_ambient_temp_c": {"$round": ["$avg_ambient_temp_c", 2]},
                "max_voltage_dev_pu": {"$round": ["$max_voltage_dev_pu", 4]},
                "min_power_factor": {"$cond": [{"$ne": ["$min_power_factor", None]}, {"$round": ["$min_power_factor", 3]}, None]},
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
            "avg_utilization_pct": {"$round": [{"$multiply": [{"$divide": ["$avg_current_a", "$max_current_a_rating"]}, 100.0]}, 2]},
            "max_utilization_pct": {"$round": [{"$multiply": ["$load_utilization_ratio", 100.0]}, 2]},
            "max_current_a": {"$round": ["$peak_current_a", 2]},
            "max_oil_temp_c": {"$cond": ["$has_oil_sensor", {"$round": ["$max_oil_temp_c", 2]}, None]},
            "max_voltage_dev_pu": {"$round": ["$max_voltage_dev_pu", 4]},
            "breaker_trips": "$breaker_trip_count",
            "computed_at": "$$NOW",
        }
    }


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
    """Build the native MongoDB ``$setWindowFields`` + ``$lookup`` + ``$merge`` risk pipeline."""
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
        *_build_window_fields_stages(rolling_window_minutes),
        *_build_windowed_group_and_lookup_stages(cfg.topology_collection),
        *_build_windowed_scoring_stages(),
        _build_windowed_project_stage(ws, we),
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


def build_distinct_metadata_pipeline(
    field: str,
    *,
    filters: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Build a ``$group`` pipeline over Time Series ``metaField`` instead of ``distinct()``.

    MongoDB Time Series collections cannot leverage covered ``distinct()`` plans
    efficiently; grouping on an indexed ``metadata.<field>`` uses the secondary
    metaField index directly.
    """
    if field not in ALLOWED_METADATA_FIELDS:
        raise ValueError(
            f"Unsupported metadata field {field!r}; expected one of {sorted(ALLOWED_METADATA_FIELDS)}."
        )
    pipeline: list[dict[str, Any]] = []
    if filters:
        pipeline.append({"$match": dict(filters)})
    pipeline.extend(
        [
            {"$group": {"_id": f"$metadata.{field}"}},
            {"$match": {"_id": {"$ne": None}}},
            {"$sort": {"_id": 1}},
        ]
    )
    return pipeline


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Inspect and print MongoDB Grid Risk Engine aggregation pipeline stages."
    )
    parser.add_argument("--window-minutes", type=int, default=30, help="Lookback window in minutes.")
    parser.add_argument(
        "--zone-type",
        choices=["residential", "commercial", "industrial"],
        default=None,
        help="Optional zone filter.",
    )
    parser.add_argument(
        "--no-merge",
        action="store_true",
        help="Omit the trailing $merge stage.",
    )
    parser.add_argument(
        "--distinct-meta",
        choices=sorted(ALLOWED_METADATA_FIELDS),
        default=None,
        help="Print a $group distinct-metadata pipeline for the given metaField key.",
    )
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)

    if args.distinct_meta:
        pipeline = build_distinct_metadata_pipeline(args.distinct_meta)
    else:
        we = datetime.now(timezone.utc).replace(microsecond=0)
        ws = we - timedelta(minutes=args.window_minutes)
        pipeline = build_risk_aggregation_pipeline(
            window_start=ws,
            window_end=we,
            settings=settings,
            zone_type=args.zone_type,
            include_merge=not args.no_merge,
        )
    print(json.dumps(pipeline, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
