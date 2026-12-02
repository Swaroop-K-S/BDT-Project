"""Declarative MongoDB index management for Grid Risk Engine collections."""

from __future__ import annotations

import argparse
import json
from typing import Any

from pymongo import ASCENDING, DESCENDING, GEOSPHERE
from pymongo.database import Database
from pymongo.errors import OperationFailure

from src.config import GridSettings, get_settings
from src.db.connection import close_mongo_client, get_database
from src.logging_utils import configure_logging, get_logger

logger = get_logger(__name__)


def get_index_definitions(settings: GridSettings | None = None) -> dict[str, list[dict[str, Any]]]:
    """Return declarative compound & unique index sets for all managed collections."""
    cfg = settings or get_settings()
    return {
        cfg.topology_collection: [
            {
                "name": "uq_topology_asset_id",
                "keys": [("asset_id", ASCENDING)],
                "unique": True,
                "purpose": "Unique asset lookup & idempotent topology upserts",
            },
            {
                "name": "idx_topology_substation_feeder",
                "keys": [("substation_id", ASCENDING), ("feeder_id", ASCENDING)],
                "unique": False,
                "purpose": "Substation/feeder hierarchy filtering",
            },
            {
                "name": "idx_topology_zone_type",
                "keys": [("zone_type", ASCENDING), ("asset_type", ASCENDING)],
                "unique": False,
                "purpose": "Zone-level asset queries",
            },
            {
                "name": "idx_topology_upstream_feeder",
                "keys": [("upstream_feeder_id", ASCENDING)],
                "unique": False,
                "purpose": "Downstream cascade traversal",
            },
            {
                "name": "idx_topology_location_2dsphere",
                "keys": [("location", GEOSPHERE)],
                "unique": False,
                "purpose": "Geospatial control-room queries",
            },
        ],
        cfg.telemetry_collection: [
            {
                "name": "idx_telemetry_asset_ts",
                "keys": [("metadata.asset_id", ASCENDING), ("timestamp", DESCENDING)],
                "unique": False,
                "purpose": "Per-asset time-series range lookups & drilldowns",
            },
            {
                "name": "idx_telemetry_feeder_ts",
                "keys": [("metadata.feeder_id", ASCENDING), ("timestamp", DESCENDING)],
                "unique": False,
                "purpose": "24h feeder telemetry range lookups & feeder aggregations",
            },
            {
                "name": "idx_telemetry_substation_ts",
                "keys": [("metadata.substation_id", ASCENDING), ("timestamp", DESCENDING)],
                "unique": False,
                "purpose": "24h substation telemetry range lookups",
            },
            {
                "name": "idx_telemetry_zone_ts",
                "keys": [("metadata.zone_type", ASCENDING), ("timestamp", DESCENDING)],
                "unique": False,
                "purpose": "Zone-wide telemetry rollups",
            },
        ],
        cfg.risk_collection: [
            {
                "name": "uq_risk_asset_window_end",
                "keys": [("asset_id", ASCENDING), ("window_end", ASCENDING)],
                "unique": True,
                "purpose": "Idempotent $merge join key on {asset_id, window_end}",
            },
            {
                "name": "uq_risk_asset_window",
                "keys": [
                    ("asset_id", ASCENDING),
                    ("window_start", ASCENDING),
                    ("window_end", ASCENDING),
                ],
                "unique": True,
                "purpose": "Unique window key for legacy aggregator compatibility",
            },
            {
                "name": "idx_risk_level_window_score",
                "keys": [
                    ("risk_level", ASCENDING),
                    ("window_end", DESCENDING),
                    ("risk_score", DESCENDING),
                ],
                "unique": False,
                "purpose": "CRITICAL/HIGH snapshot queries over recent windows sorted by risk_score",
            },
            {
                "name": "idx_risk_window_score",
                "keys": [("window_end", DESCENDING), ("risk_score", DESCENDING)],
                "unique": False,
                "purpose": "Control-room risk leaderboard sorted by risk_score",
            },
            {
                "name": "idx_risk_feeder_window",
                "keys": [("feeder_id", ASCENDING), ("window_end", DESCENDING)],
                "unique": False,
                "purpose": "Feeder-level risk distribution & trend aggregations",
            },
            {
                "name": "idx_risk_substation_window",
                "keys": [("substation_id", ASCENDING), ("window_end", DESCENDING)],
                "unique": False,
                "purpose": "Substation-level risk rollups",
            },
            {
                "name": "idx_risk_zone_tier_window",
                "keys": [
                    ("zone_type", ASCENDING),
                    ("risk_tier", ASCENDING),
                    ("window_end", DESCENDING),
                ],
                "unique": False,
                "purpose": "Zone and risk-tier filtering",
            },
        ],
        cfg.incidents_collection: [
            {
                "name": "uq_incidents_incident_id",
                "keys": [("incident_id", ASCENDING)],
                "unique": True,
                "purpose": "Idempotent incident upserts",
            },
            {
                "name": "idx_incidents_level_window_score",
                "keys": [
                    ("risk_level", ASCENDING),
                    ("window_end", DESCENDING),
                    ("risk_score", DESCENDING),
                ],
                "unique": False,
                "purpose": "Recent CRITICAL/HIGH incidents sorted by risk_score",
            },
            {
                "name": "idx_incidents_status_severity",
                "keys": [
                    ("status", ASCENDING),
                    ("severity", ASCENDING),
                    ("updated_at", DESCENDING),
                ],
                "unique": False,
                "purpose": "Active incident queue ordering",
            },
            {
                "name": "idx_incidents_asset_status",
                "keys": [("asset_id", ASCENDING), ("status", ASCENDING)],
                "unique": False,
                "purpose": "Per-asset active incident lookups",
            },
            {
                "name": "idx_incidents_feeder_status",
                "keys": [("feeder_id", ASCENDING), ("status", ASCENDING)],
                "unique": False,
                "purpose": "Feeder-level incident correlation",
            },
            {
                "name": "idx_incidents_short_id",
                "keys": [("short_id", ASCENDING)],
                "unique": False,
                "purpose": "Telegram compact <64B callback short_id lookups",
            },
        ],
        cfg.oncall_collection: [
            {
                "name": "uq_oncall_contact_id",
                "keys": [("contact_id", ASCENDING)],
                "unique": True,
                "purpose": "Idempotent on-call contact upserts",
            },
            {
                "name": "idx_oncall_substation_tier",
                "keys": [("substation_id", ASCENDING), ("tier", ASCENDING)],
                "unique": False,
                "purpose": "Primary substation + escalation tier alert routing",
            },
            {
                "name": "idx_oncall_zone_tier",
                "keys": [("zone_type", ASCENDING), ("tier", ASCENDING)],
                "unique": False,
                "purpose": "Fallback zone + escalation tier alert routing",
            },
        ],
        cfg.control_state_collection: [
            {
                "name": "uq_control_state_id",
                "keys": [("state_id", ASCENDING)],
                "unique": True,
                "purpose": "Single live_sim control state document",
            },
        ],
    }


def create_indexes(
    db: Database[dict[str, Any]],
    settings: GridSettings | None = None,
    *,
    collections: list[str] | None = None,
) -> dict[str, list[str]]:
    """Idempotently create defined indexes on target collections."""
    cfg = settings or get_settings()
    defs = get_index_definitions(cfg)
    targets = collections or list(defs.keys())
    ensured: dict[str, list[str]] = {}

    for coll_name in targets:
        specs = defs.get(coll_name, [])
        coll = db[coll_name]
        names: list[str] = []
        for spec in specs:
            try:
                idx_name = coll.create_index(
                    spec["keys"],
                    name=spec["name"],
                    unique=bool(spec.get("unique", False)),
                )
                names.append(idx_name)
            except (OperationFailure, NotImplementedError, TypeError) as exc:
                logger.warning(
                    "Could not create index on current backend",
                    extra={"collection": coll_name, "index": spec["name"], "reason": str(exc)},
                )
        ensured[coll_name] = names

    logger.info("Created/ensured MongoDB indexes", extra={"indexes": ensured})
    return ensured


def drop_custom_indexes(
    db: Database[dict[str, Any]],
    settings: GridSettings | None = None,
    *,
    collections: list[str] | None = None,
    include_unique: bool = True,
) -> dict[str, list[str]]:
    """Drop non-system indexes on target collections (for before-index benchmark baselines).

    Never drops ``_id_``. On Time Series collections, skips any protected system index
    if MongoDB disallows dropping it.
    """
    cfg = settings or get_settings()
    defs = get_index_definitions(cfg)
    targets = collections or [cfg.telemetry_collection, cfg.risk_collection, cfg.incidents_collection]
    existing_colls = set(db.list_collection_names())
    dropped: dict[str, list[str]] = {}

    for coll_name in targets:
        if coll_name not in existing_colls:
            dropped[coll_name] = []
            continue
        coll = db[coll_name]
        idx_info = coll.index_information()
        removed: list[str] = []
        for idx_name, meta in list(idx_info.items()):
            if idx_name == "_id_":
                continue
            if not include_unique and meta.get("unique"):
                continue
            try:
                coll.drop_index(idx_name)
                removed.append(idx_name)
            except (OperationFailure, NotImplementedError) as exc:
                logger.debug(
                    "Preserving index that could not be dropped",
                    extra={"collection": coll_name, "index": idx_name, "reason": str(exc)},
                )
        dropped[coll_name] = sorted(removed)

    logger.info("Dropped custom indexes for baseline measurement", extra={"dropped": dropped})
    return dropped


def list_indexes(
    db: Database[dict[str, Any]],
    settings: GridSettings | None = None,
    *,
    collections: list[str] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """List current indexes across managed collections."""
    cfg = settings or get_settings()
    defs = get_index_definitions(cfg)
    targets = collections or list(defs.keys())
    existing_colls = set(db.list_collection_names())
    result: dict[str, list[dict[str, Any]]] = {}

    for coll_name in targets:
        if coll_name not in existing_colls:
            result[coll_name] = []
            continue
        info = db[coll_name].index_information()
        result[coll_name] = [
            {
                "name": name,
                "keys": list(meta.get("key", [])),
                "unique": bool(meta.get("unique", False)),
            }
            for name, meta in sorted(info.items())
        ]
    return result


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Create, drop, or list MongoDB query optimization indexes for Grid Risk Engine."
    )
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--create", action="store_true", help="Create all defined indexes idempotently.")
    action.add_argument("--drop", action="store_true", help="Drop custom indexes (for unindexed baseline).")
    action.add_argument("--list", action="store_true", help="List existing indexes on managed collections.")
    parser.add_argument(
        "--collections",
        type=str,
        default=None,
        help="Comma-separated collection names (default: all managed collections).",
    )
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

    colls = [c.strip() for c in args.collections.split(",") if c.strip()] if args.collections else None
    mock_client: Any = None
    try:
        if args.in_memory:
            import mongomock

            mock_client = mongomock.MongoClient(tz_aware=True)
            db = mock_client[settings.mongodb_db]
        else:
            db = get_database(settings)

        if args.create:
            out: Any = {"created": create_indexes(db, settings, collections=colls)}
        elif args.drop:
            out = {"dropped": drop_custom_indexes(db, settings, collections=colls)}
        else:
            out = {"indexes": list_indexes(db, settings, collections=colls)}
        print(json.dumps(out, indent=2, default=str))
        return 0
    finally:
        if mock_client is not None:
            mock_client.close()
        else:
            close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
