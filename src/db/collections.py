"""Idempotent MongoDB collection and index initialization for Grid Risk Engine."""

from __future__ import annotations

import argparse
import json
from typing import Any

from pymongo import ASCENDING, DESCENDING, GEOSPHERE
from pymongo.database import Database
from pymongo.errors import CollectionInvalid, OperationFailure

from src.config import GridSettings, get_settings
from src.db.connection import close_mongo_client, get_database
from src.logging_utils import configure_logging, get_logger

logger = get_logger(__name__)


def build_collection_specs(settings: GridSettings | None = None) -> dict[str, Any]:
    """Return declarative MongoDB collection & index specifications."""
    cfg = settings or get_settings()
    return {
        "database": cfg.mongodb_db,
        "collections": {
            cfg.topology_collection: {
                "type": "standard",
                "options": {},
                "indexes": [
                    {
                        "name": "uq_topology_asset_id",
                        "keys": [("asset_id", ASCENDING)],
                        "unique": True,
                    },
                    {
                        "name": "idx_topology_substation_feeder",
                        "keys": [("substation_id", ASCENDING), ("feeder_id", ASCENDING)],
                        "unique": False,
                    },
                    {
                        "name": "idx_topology_zone_type",
                        "keys": [("zone_type", ASCENDING), ("asset_type", ASCENDING)],
                        "unique": False,
                    },
                    {
                        "name": "idx_topology_upstream_feeder",
                        "keys": [("upstream_feeder_id", ASCENDING)],
                        "unique": False,
                    },
                    {
                        "name": "idx_topology_location_2dsphere",
                        "keys": [("location", GEOSPHERE)],
                        "unique": False,
                    },
                ],
            },
            cfg.telemetry_collection: {
                "type": "timeseries",
                "options": {
                    "timeseries": {
                        "timeField": "timestamp",
                        "metaField": "metadata",
                        "granularity": "minutes",
                    },
                    "expireAfterSeconds": cfg.telemetry_ttl_seconds,
                },
                "indexes": [
                    {
                        "name": "idx_telemetry_asset_ts",
                        "keys": [("metadata.asset_id", ASCENDING), ("timestamp", DESCENDING)],
                        "unique": False,
                    },
                    {
                        "name": "idx_telemetry_feeder_ts",
                        "keys": [("metadata.feeder_id", ASCENDING), ("timestamp", DESCENDING)],
                        "unique": False,
                    },
                    {
                        "name": "idx_telemetry_substation_ts",
                        "keys": [("metadata.substation_id", ASCENDING), ("timestamp", DESCENDING)],
                        "unique": False,
                    },
                    {
                        "name": "idx_telemetry_zone_ts",
                        "keys": [("metadata.zone_type", ASCENDING), ("timestamp", DESCENDING)],
                        "unique": False,
                    },
                ],
            },
            cfg.risk_collection: {
                "type": "standard",
                "options": {},
                "indexes": [
                    {
                        "name": "uq_risk_asset_window_end",
                        "keys": [
                            ("asset_id", ASCENDING),
                            ("window_end", ASCENDING),
                        ],
                        "unique": True,
                    },
                    {
                        "name": "uq_risk_asset_window",
                        "keys": [
                            ("asset_id", ASCENDING),
                            ("window_start", ASCENDING),
                            ("window_end", ASCENDING),
                        ],
                        "unique": True,
                    },
                    {
                        "name": "idx_risk_level_window_score",
                        "keys": [
                            ("risk_level", ASCENDING),
                            ("window_end", DESCENDING),
                            ("risk_score", DESCENDING),
                        ],
                        "unique": False,
                    },
                    {
                        "name": "idx_risk_window_score",
                        "keys": [("window_end", DESCENDING), ("risk_score", DESCENDING)],
                        "unique": False,
                    },
                    {
                        "name": "idx_risk_feeder_window",
                        "keys": [("feeder_id", ASCENDING), ("window_end", DESCENDING)],
                        "unique": False,
                    },
                    {
                        "name": "idx_risk_substation_window",
                        "keys": [("substation_id", ASCENDING), ("window_end", DESCENDING)],
                        "unique": False,
                    },
                    {
                        "name": "idx_risk_zone_tier_window",
                        "keys": [
                            ("zone_type", ASCENDING),
                            ("risk_tier", ASCENDING),
                            ("window_end", DESCENDING),
                        ],
                        "unique": False,
                    },
                ],
            },
            cfg.incidents_collection: {
                "type": "standard",
                "options": {},
                "indexes": [
                    {
                        "name": "uq_incidents_incident_id",
                        "keys": [("incident_id", ASCENDING)],
                        "unique": True,
                    },
                    {
                        "name": "idx_incidents_level_window_score",
                        "keys": [
                            ("risk_level", ASCENDING),
                            ("window_end", DESCENDING),
                            ("risk_score", DESCENDING),
                        ],
                        "unique": False,
                    },
                    {
                        "name": "idx_incidents_status_severity",
                        "keys": [
                            ("status", ASCENDING),
                            ("severity", ASCENDING),
                            ("updated_at", DESCENDING),
                        ],
                        "unique": False,
                    },
                    {
                        "name": "idx_incidents_asset_status",
                        "keys": [("asset_id", ASCENDING), ("status", ASCENDING)],
                        "unique": False,
                    },
                    {
                        "name": "idx_incidents_feeder_status",
                        "keys": [("feeder_id", ASCENDING), ("status", ASCENDING)],
                        "unique": False,
                    },
                    {
                        "name": "idx_incidents_short_id",
                        "keys": [("short_id", ASCENDING)],
                        "unique": False,
                    },
                ],
            },
            cfg.oncall_collection: {
                "type": "standard",
                "options": {},
                "indexes": [
                    {
                        "name": "uq_oncall_contact_id",
                        "keys": [("contact_id", ASCENDING)],
                        "unique": True,
                    },
                    {
                        "name": "idx_oncall_substation_tier",
                        "keys": [("substation_id", ASCENDING), ("tier", ASCENDING)],
                        "unique": False,
                    },
                    {
                        "name": "idx_oncall_zone_tier",
                        "keys": [("zone_type", ASCENDING), ("tier", ASCENDING)],
                        "unique": False,
                    },
                ],
            },
            cfg.control_state_collection: {
                "type": "standard",
                "options": {},
                "indexes": [
                    {
                        "name": "uq_control_state_id",
                        "keys": [("state_id", ASCENDING)],
                        "unique": True,
                    },
                ],
            },
            cfg.external_feeds_collection: {
                "type": "standard",
                "options": {},
                "indexes": [
                    {
                        "name": "idx_external_feeds_source_ts",
                        "keys": [("source", ASCENDING), ("timestamp", DESCENDING)],
                        "unique": False,
                    },
                    {
                        "name": "idx_external_feeds_ts",
                        "keys": [("timestamp", DESCENDING)],
                        "unique": False,
                    },
                ],
            },
        },
    }


def initialize_collections(
    db: Database[dict[str, Any]] | None = None,
    settings: GridSettings | None = None,
) -> dict[str, Any]:
    """Idempotently initialize grid_topology, grid_telemetry (Time Series), risk_snapshots, and grid_incidents."""
    cfg = settings or get_settings()
    target_db = db if db is not None else get_database(cfg)
    plan = build_collection_specs(cfg)
    existing = set(target_db.list_collection_names())

    report: dict[str, Any] = {
        "database": cfg.mongodb_db,
        "created_collections": [],
        "existing_collections": [],
        "timeseries_native": True,
        "indexes_ensured": {},
    }

    for coll_name, spec in plan["collections"].items():
        if coll_name in existing:
            report["existing_collections"].append(coll_name)
        else:
            options = spec.get("options", {})
            try:
                target_db.create_collection(coll_name, **options)
                report["created_collections"].append(coll_name)
                logger.info(
                    "Created MongoDB collection",
                    extra={"collection": coll_name, "type": spec["type"]},
                )
            except CollectionInvalid:
                report["existing_collections"].append(coll_name)
            except (TypeError, NotImplementedError) as exc:
                if spec["type"] == "timeseries":
                    report["timeseries_native"] = False
                    logger.warning(
                        "Time Series collection options unsupported by backend; creating standard fallback",
                        extra={"collection": coll_name, "reason": str(exc)},
                    )
                    target_db.create_collection(coll_name)
                    report["created_collections"].append(coll_name)
                else:
                    raise

        ensured_names: list[str] = []
        coll = target_db[coll_name]
        for idx in spec["indexes"]:
            try:
                idx_name = coll.create_index(
                    idx["keys"],
                    name=idx["name"],
                    unique=idx.get("unique", False),
                )
                ensured_names.append(idx_name)
            except (OperationFailure, NotImplementedError, TypeError) as exc:
                logger.warning(
                    "Skipping unsupported index on current backend",
                    extra={"collection": coll_name, "index": idx["name"], "reason": str(exc)},
                )
        report["indexes_ensured"][coll_name] = ensured_names

    logger.info("MongoDB collections and indexes initialized", extra=report)
    return report


def list_collections_and_indexes(
    db: Database[dict[str, Any]] | None = None,
    settings: GridSettings | None = None,
) -> dict[str, Any]:
    """Inspect all managed collections, Time Series metadata (when available), and indexes."""
    cfg = settings or get_settings()
    target_db = db if db is not None else get_database(cfg)
    managed = [
        cfg.topology_collection,
        cfg.telemetry_collection,
        cfg.risk_collection,
        cfg.incidents_collection,
        cfg.oncall_collection,
        cfg.control_state_collection,
        cfg.external_feeds_collection,
    ]

    metadata_by_name: dict[str, dict[str, Any]] = {}
    try:
        for info in target_db.list_collections():
            metadata_by_name[info["name"]] = {
                "type": info.get("type", "collection"),
                "options": info.get("options", {}),
            }
    except Exception:
        for name in target_db.list_collection_names():
            metadata_by_name[name] = {"type": "collection", "options": {}}

    inspection: dict[str, Any] = {"database": cfg.mongodb_db, "collections": {}}
    for coll_name in managed:
        if coll_name not in metadata_by_name:
            inspection["collections"][coll_name] = {"exists": False, "indexes": []}
            continue
        coll = target_db[coll_name]
        idx_info = coll.index_information()
        indexes = [
            {
                "name": name,
                "keys": list(meta.get("key", [])),
                "unique": bool(meta.get("unique", False)),
            }
            for name, meta in sorted(idx_info.items())
        ]
        inspection["collections"][coll_name] = {
            "exists": True,
            "type": metadata_by_name[coll_name]["type"],
            "options": metadata_by_name[coll_name]["options"],
            "document_count": coll.count_documents({}),
            "indexes": indexes,
        }
    return inspection


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Idempotently initialize and inspect MongoDB collections & indexes."
    )
    parser.add_argument(
        "--init",
        action="store_true",
        help="Create missing collections (including grid_telemetry Time Series) and indexes.",
    )
    parser.add_argument(
        "--list-indexes",
        action="store_true",
        help="Inspect and print collections, Time Series options, and index definitions.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print declarative collection/index specs without connecting to MongoDB.",
    )
    parser.add_argument(
        "--in-memory",
        action="store_true",
        help="Execute against an in-memory mongomock database instead of live MongoDB.",
    )
    parser.add_argument(
        "--log-format",
        choices=["json", "text"],
        default=None,
        help="Override log output format.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(
        level=settings.log_level,
        log_format=args.log_format or settings.log_format,
    )

    if args.dry_run:
        spec = build_collection_specs(settings)
        print(json.dumps(spec, indent=2, default=str))
        return 0

    run_init = args.init or (not args.list_indexes)
    run_list = args.list_indexes or run_init

    mock_client: Any = None
    try:
        if args.in_memory:
            import mongomock

            mock_client = mongomock.MongoClient(tz_aware=True)
            db = mock_client[settings.mongodb_db]
        else:
            db = get_database(settings)

        output: dict[str, Any] = {}
        if run_init:
            output["initialization"] = initialize_collections(db, settings)
        if run_list:
            output["inspection"] = list_collections_and_indexes(db, settings)
        print(json.dumps(output, indent=2, default=str))
        return 0
    finally:
        if mock_client is not None:
            mock_client.close()
        else:
            close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
