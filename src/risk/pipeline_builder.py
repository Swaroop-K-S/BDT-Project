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
    WEIGHT_BREAKER,
    WEIGHT_FREQUENCY,
    WEIGHT_TEMPERATURE,
    WEIGHT_THERMAL,
    WEIGHT_VOLTAGE,
)

ALLOWED_METADATA_FIELDS = frozenset({"asset_id", "feeder_id", "substation_id", "zone_type"})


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
