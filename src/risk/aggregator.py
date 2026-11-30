"""MongoDB Aggregation Pipeline risk engine with idempotent $merge and ReplaceOne upserts."""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any, Literal

from pymongo import ReplaceOne
from pymongo.database import Database

from src.config import GridSettings, get_settings
from src.db.connection import (
    close_mongo_client,
    execute_idempotent_replace_bulk,
    get_database,
    get_risk_snapshots_collection,
    get_telemetry_collection,
    get_topology_collection,
)
from src.logging_utils import configure_logging, get_logger
from src.models import RiskSnapshot
from src.risk.scoring import (
    WEIGHT_BREAKER,
    WEIGHT_FREQUENCY,
    WEIGHT_TEMPERATURE,
    WEIGHT_THERMAL,
    WEIGHT_VOLTAGE,
    evaluate_asset_risk,
)

logger = get_logger(__name__)

AggregationMode = Literal["auto", "merge", "bulk_upsert"]


def _is_mongomock_db(db: Database[dict[str, Any]]) -> bool:
    return type(db).__module__.startswith("mongomock")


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
    nominal_hz = cfg.nominal_frequency_hz

    match_filter: dict[str, Any] = {"timestamp": {"$gte": ws, "$lt": we}}
    if zone_type:
        match_filter["metadata.zone_type"] = zone_type

    pipeline: list[dict[str, Any]] = [
        {"$match": match_filter},
        {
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
        {
            "$addFields": {
                "thermal_score": {
                    "$round": [
                        {
                            "$min": [
                                100.0,
                                {
                                    "$max": [
                                        0.0,
                                        {
                                            "$cond": [
                                                {"$lte": ["$effective_util", 70.0]},
                                                0.0,
                                                {
                                                    "$cond": [
                                                        {"$lte": ["$effective_util", 95.0]},
                                                        {
                                                            "$multiply": [
                                                                {
                                                                    "$divide": [
                                                                        {
                                                                            "$subtract": [
                                                                                "$effective_util",
                                                                                70.0,
                                                                            ]
                                                                        },
                                                                        25.0,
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
                                                                                        "$effective_util",
                                                                                        95.0,
                                                                                    ]
                                                                                },
                                                                                20.0,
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
                                    ]
                                },
                            ]
                        },
                        2,
                    ]
                },
                "voltage_score": {
                    "$round": [
                        {
                            "$min": [
                                100.0,
                                {
                                    "$max": [
                                        0.0,
                                        {
                                            "$cond": [
                                                {"$lte": ["$max_voltage_dev_pu", 0.02]},
                                                0.0,
                                                {
                                                    "$cond": [
                                                        {"$lte": ["$max_voltage_dev_pu", 0.06]},
                                                        {
                                                            "$multiply": [
                                                                {
                                                                    "$divide": [
                                                                        {
                                                                            "$subtract": [
                                                                                "$max_voltage_dev_pu",
                                                                                0.02,
                                                                            ]
                                                                        },
                                                                        0.04,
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
                                                                                        "$max_voltage_dev_pu",
                                                                                        0.06,
                                                                                    ]
                                                                                },
                                                                                0.06,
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
                                    ]
                                },
                            ]
                        },
                        2,
                    ]
                },
                "frequency_score": {
                    "$round": [
                        {
                            "$min": [
                                100.0,
                                {
                                    "$max": [
                                        0.0,
                                        {
                                            "$cond": [
                                                {"$lte": ["$max_freq_dev_hz", 0.05]},
                                                0.0,
                                                {
                                                    "$cond": [
                                                        {"$lte": ["$max_freq_dev_hz", 0.25]},
                                                        {
                                                            "$multiply": [
                                                                {
                                                                    "$divide": [
                                                                        {
                                                                            "$subtract": [
                                                                                "$max_freq_dev_hz",
                                                                                0.05,
                                                                            ]
                                                                        },
                                                                        0.20,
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
                                                                                        "$max_freq_dev_hz",
                                                                                        0.25,
                                                                                    ]
                                                                                },
                                                                                0.25,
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
                                    ]
                                },
                            ]
                        },
                        2,
                    ]
                },
                "temperature_score": {
                    "$round": [
                        {
                            "$min": [
                                100.0,
                                {
                                    "$max": [
                                        0.0,
                                        {
                                            "$cond": [
                                                {
                                                    "$lte": [
                                                        "$max_oil_temp_c",
                                                        {"$subtract": ["$max_oil_temp_limit_c", 25.0]},
                                                    ]
                                                },
                                                0.0,
                                                {
                                                    "$cond": [
                                                        {
                                                            "$lte": [
                                                                "$max_oil_temp_c",
                                                                "$max_oil_temp_limit_c",
                                                            ]
                                                        },
                                                        {
                                                            "$multiply": [
                                                                {
                                                                    "$divide": [
                                                                        {
                                                                            "$subtract": [
                                                                                "$max_oil_temp_c",
                                                                                {
                                                                                    "$subtract": [
                                                                                        "$max_oil_temp_limit_c",
                                                                                        25.0,
                                                                                    ]
                                                                                },
                                                                            ]
                                                                        },
                                                                        25.0,
                                                                    ]
                                                                },
                                                                70.0,
                                                            ]
                                                        },
                                                        {
                                                            "$add": [
                                                                70.0,
                                                                {
                                                                    "$multiply": [
                                                                        {
                                                                            "$divide": [
                                                                                {
                                                                                    "$subtract": [
                                                                                        "$max_oil_temp_c",
                                                                                        "$max_oil_temp_limit_c",
                                                                                    ]
                                                                                },
                                                                                15.0,
                                                                            ]
                                                                        },
                                                                        30.0,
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
                },
                "breaker_trip_score": {
                    "$cond": [
                        {"$lte": ["$breaker_trips", 0]},
                        0.0,
                        {"$cond": [{"$eq": ["$breaker_trips", 1]}, 85.0, 100.0]},
                    ]
                },
            }
        },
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
        {
            "$project": {
                "_id": 0,
                "asset_id": 1,
                "asset_name": 1,
                "asset_type": 1,
                "feeder_id": 1,
                "substation_id": 1,
                "zone_type": 1,
                "window_start": {"$literal": ws},
                "window_end": {"$literal": we},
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
        },
    ]

    if include_merge:
        pipeline.append(
            {
                "$merge": {
                    "into": cfg.risk_collection,
                    "on": ["asset_id", "window_start", "window_end"],
                    "whenMatched": "replace",
                    "whenNotMatched": "insert",
                }
            }
        )

    return pipeline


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
        # Feeders carry no oil temperature and de-energized samples carry no frequency (None).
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
            # No oil measurement -> contributes zero temperature stress.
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
        summary = run_risk_aggregation(
            db=db,
            window_start=window_start,
            window_end=window_end,
            settings=settings,
            zone_type=args.zone_type,
            mode=args.mode,
        )
        print(json.dumps(summary, indent=2))
        return 0
    finally:
        close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
