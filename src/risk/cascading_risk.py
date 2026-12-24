"""Hierarchical cascading risk propagation (transformer -> 11kV feeder -> 33kV feeder -> substation).

Models how localized downstream thermal overloads, oil-temperature excursions,
or breaker trips propagate upstream stress along the radial distribution
hierarchy (``upstream_feeder_id`` / ``feeder_id`` / ``substation_id``), while
preserving each asset's standalone local ``risk_score``.
"""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any

from pymongo import DESCENDING, ReplaceOne
from pymongo.database import Database

from src.config import GridSettings, get_settings
from src.db.connection import (
    close_mongo_client,
    execute_idempotent_replace_bulk,
    get_database,
    get_risk_snapshots_collection,
    get_topology_collection,
)
from src.logging_utils import configure_logging, get_logger
from src.risk.scoring import classify_risk_tier

logger = get_logger(__name__)

# Attenuation factor applied per upstream hop (transformer -> feeder -> substation)
DEFAULT_ATTENUATION = 0.72
DEFAULT_COINCIDENT_BONUS = 6.0


def build_cascading_graph_pipeline(
    settings: GridSettings | None = None,
    *,
    zone_type: str | None = None,
) -> list[dict[str, Any]]:
    """Build a MongoDB ``$graphLookup`` pipeline mapping downstream descendants per asset."""
    cfg = settings or get_settings()
    pipeline: list[dict[str, Any]] = []
    if zone_type:
        pipeline.append({"$match": {"zone_type": zone_type}})
    pipeline.extend(
        [
            {
                "$graphLookup": {
                    "from": cfg.topology_collection,
                    "startWith": "$asset_id",
                    "connectFromField": "asset_id",
                    "connectToField": "upstream_feeder_id",
                    "as": "downstream_assets",
                    "maxDepth": 3,
                    "depthField": "hop_depth",
                }
            },
            {
                "$project": {
                    "_id": 0,
                    "asset_id": 1,
                    "asset_type": 1,
                    "substation_id": 1,
                    "feeder_id": 1,
                    "zone_type": 1,
                    "downstream_count": {"$size": "$downstream_assets"},
                    "downstream_ids": "$downstream_assets.asset_id",
                }
            },
        ]
    )
    return pipeline


def _resolve_parent_id(asset: dict[str, Any], asset_index: dict[str, dict[str, Any]]) -> str | None:
    """Resolve the direct upstream parent asset_id in the radial grid tree."""
    asset_id = str(asset["asset_id"])
    asset_type = str(asset.get("asset_type", ""))

    upstream = asset.get("upstream_feeder_id")
    if upstream and str(upstream) != asset_id and str(upstream) in asset_index:
        return str(upstream)

    feeder_id = asset.get("feeder_id")
    if asset_type == "transformer" and feeder_id and str(feeder_id) != asset_id and str(feeder_id) in asset_index:
        return str(feeder_id)

    sub_id = asset.get("substation_id")
    if asset_type != "substation" and sub_id and str(sub_id) != asset_id and str(sub_id) in asset_index:
        return str(sub_id)

    return None


def compute_cascading_risk(
    topology_docs: list[dict[str, Any]],
    snapshot_docs: list[dict[str, Any]],
    *,
    attenuation: float = DEFAULT_ATTENUATION,
    coincident_bonus: float = DEFAULT_COINCIDENT_BONUS,
    settings: GridSettings | None = None,
) -> list[dict[str, Any]]:
    """Propagate downstream risk scores upward along transformer -> feeder -> substation edges.

    Returns enriched snapshot copies containing:
    - ``local_risk_score``: original asset-level risk score.
    - ``cascading_risk_score``: upstream-propagated composite score (``0..100``).
    - ``cascading_risk_tier``: risk tier mapped from ``cascading_risk_score``.
    - ``cascading_delta``: ``cascading_risk_score - local_risk_score`` (>= 0).
    - ``cascading_contributors``: sorted list of downstream stressed child asset_ids.
    """
    cfg = settings or get_settings()
    topo_by_id = {str(doc["asset_id"]): doc for doc in topology_docs if doc.get("asset_id")}
    snap_by_id = {str(doc["asset_id"]): dict(doc) for doc in snapshot_docs if doc.get("asset_id")}

    children_by_parent: dict[str, list[str]] = defaultdict(list)
    for asset_id, topo in topo_by_id.items():
        parent_id = _resolve_parent_id(topo, topo_by_id)
        if parent_id:
            children_by_parent[parent_id].append(asset_id)

    # Bottom-up evaluation order: transformers (0) -> 11kV/33kV feeders (1..2) -> substations (3)
    def _rank(aid: str) -> int:
        topo = topo_by_id.get(aid, {})
        atype = str(topo.get("asset_type", ""))
        if atype == "transformer":
            return 0
        if atype == "feeder":
            return 1 if float(topo.get("nominal_voltage_kv", 11.0)) <= 15.0 else 2
        if atype == "substation":
            return 3
        return 1

    all_ids = sorted(set(topo_by_id) | set(snap_by_id), key=lambda aid: (_rank(aid), aid))
    propagated_score: dict[str, float] = {}
    contributors_map: dict[str, list[dict[str, Any]]] = {}

    for aid in all_ids:
        local_score = float(snap_by_id.get(aid, {}).get("risk_score", 0.0))
        child_ids = children_by_parent.get(aid, [])
        stressed_children: list[tuple[str, float]] = []
        for cid in child_ids:
            c_score = propagated_score.get(cid, float(snap_by_id.get(cid, {}).get("risk_score", 0.0)))
            if c_score >= cfg.moderate_risk_threshold:
                stressed_children.append((cid, c_score))

        if stressed_children:
            stressed_children.sort(key=lambda item: (-item[1], item[0]))
            peak_child = stressed_children[0][1]
            # Coincident stress across multiple downstream branches adds systemic contagion
            coincident = min(18.0, max(0, len(stressed_children) - 1) * coincident_bonus)
            propagated_from_children = min(100.0, peak_child * attenuation + coincident)
            effective = round(max(local_score, propagated_from_children), 2)
            contributors_map[aid] = [
                {"asset_id": cid, "propagated_score": round(score, 2)}
                for cid, score in stressed_children[:5]
            ]
        else:
            effective = round(local_score, 2)
            contributors_map[aid] = []

        propagated_score[aid] = effective

    enriched: list[dict[str, Any]] = []
    for aid, base in sorted(snap_by_id.items()):
        local_score = round(float(base.get("risk_score", 0.0)), 2)
        casc_score = propagated_score.get(aid, local_score)
        casc_tier = classify_risk_tier(casc_score, settings=cfg).value
        doc = dict(base)
        doc["local_risk_score"] = local_score
        doc["cascading_risk_score"] = casc_score
        doc["cascading_risk_tier"] = casc_tier
        doc["cascading_delta"] = round(max(0.0, casc_score - local_score), 2)
        doc["cascading_contributors"] = contributors_map.get(aid, [])
        enriched.append(doc)

    return enriched


def propagate_cascading_risk(
    db: Database[dict[str, Any]],
    *,
    window_end: datetime | None = None,
    zone_type: str | None = None,
    persist: bool = True,
    attenuation: float = DEFAULT_ATTENUATION,
    settings: GridSettings | None = None,
) -> dict[str, Any]:
    """Load latest ``risk_snapshots`` + ``grid_topology``, compute cascading risk, and upsert."""
    cfg = settings or get_settings()
    risk_coll = get_risk_snapshots_collection(db=db, settings=cfg)
    topo_coll = get_topology_collection(db=db, settings=cfg)

    query: dict[str, Any] = {}
    if zone_type:
        query["zone_type"] = zone_type
    if window_end is not None:
        query["window_end"] = window_end.astimezone(timezone.utc)
        raw_snaps = list(
            risk_coll.find(query, {"_id": 0}).sort([("window_end", DESCENDING), ("asset_id", 1)])
        )
    else:
        latest_doc = risk_coll.find_one(query, {"window_end": 1, "_id": 0}, sort=[("window_end", DESCENDING)])
        if latest_doc and latest_doc.get("window_end") is not None:
            raw_snaps = list(
                risk_coll.find({**query, "window_end": latest_doc["window_end"]}, {"_id": 0}).sort("asset_id", 1)
            )
        else:
            raw_snaps = []
    latest_by_asset: dict[str, dict[str, Any]] = {}
    for doc in raw_snaps:
        aid = str(doc["asset_id"])
        if aid not in latest_by_asset:
            latest_by_asset[aid] = doc

    if not latest_by_asset:
        return {"evaluated_assets": 0, "elevated_upstream_assets": 0, "persisted": False}

    topo_query = {"zone_type": zone_type} if zone_type else {}
    topology_docs = list(topo_coll.find(topo_query, {"_id": 0}))
    enriched = compute_cascading_risk(
        topology_docs,
        list(latest_by_asset.values()),
        attenuation=attenuation,
        settings=cfg,
    )

    write_stats: dict[str, int] = {"total": 0, "upserted": 0, "modified": 0, "matched": 0}
    if persist and enriched:
        ops: list[ReplaceOne[dict[str, Any]]] = []
        for doc in enriched:
            key: dict[str, Any] = {"asset_id": doc["asset_id"], "window_end": doc["window_end"]}
            if "window_start" in doc:
                key["window_start"] = doc["window_start"]
            ops.append(ReplaceOne(key, doc, upsert=True))
        write_stats = execute_idempotent_replace_bulk(risk_coll, ops)

    elevated = [d for d in enriched if d["cascading_delta"] > 0]
    elevated.sort(key=lambda d: (-d["cascading_risk_score"], d["asset_id"]))
    summary = {
        "evaluated_assets": len(enriched),
        "elevated_upstream_assets": len(elevated),
        "persisted": persist,
        "write_stats": write_stats,
        "top_elevated": [
            {
                "asset_id": d["asset_id"],
                "asset_type": d.get("asset_type"),
                "local_risk_score": d["local_risk_score"],
                "cascading_risk_score": d["cascading_risk_score"],
                "cascading_delta": d["cascading_delta"],
                "contributors": d["cascading_contributors"],
            }
            for d in elevated[:5]
        ],
    }
    logger.info("Cascading risk propagation completed", extra=summary)
    return summary


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Propagate downstream transformer/feeder risk upstream to parent feeders & substations."
    )
    parser.add_argument(
        "--zone-type",
        choices=["residential", "commercial", "industrial"],
        default=None,
        help="Optional zone filter.",
    )
    parser.add_argument(
        "--attenuation",
        type=float,
        default=DEFAULT_ATTENUATION,
        help="Per-hop upstream propagation attenuation factor (default: 0.72).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Compute cascading risk without writing back to MongoDB.",
    )
    parser.add_argument(
        "--print-graph-pipeline",
        action="store_true",
        help="Print the MongoDB $graphLookup topology pipeline JSON and exit.",
    )
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)

    if args.print_graph_pipeline:
        pipeline = build_cascading_graph_pipeline(settings=settings, zone_type=args.zone_type)
        print(json.dumps(pipeline, indent=2))
        return 0

    try:
        db = get_database(settings)
        summary = propagate_cascading_risk(
            db=db,
            zone_type=args.zone_type,
            persist=not args.dry_run,
            attenuation=args.attenuation,
            settings=settings,
        )
        print(json.dumps(summary, indent=2, default=str))
        return 0
    finally:
        close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
