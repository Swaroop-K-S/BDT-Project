"""Singleton MongoDB client helper, health check, and typed collection getters."""

from __future__ import annotations

import argparse
import json
import threading
from typing import Any

from pymongo import MongoClient, ReplaceOne
from pymongo.collection import Collection
from pymongo.database import Database

from src.config import GridSettings, get_settings
from src.logging_utils import configure_logging, get_logger

logger = get_logger(__name__)

_CLIENT_LOCK = threading.Lock()
_CACHED_CLIENT: MongoClient[dict[str, Any]] | None = None
_CACHED_CLIENT_KEY: tuple[Any, ...] | None = None


def _settings_cache_key(cfg: GridSettings) -> tuple[Any, ...]:
    uri_val = cfg.mongodb_uri.get_secret_value().strip() if cfg.mongodb_uri else None
    return (
        uri_val,
        cfg.mongodb_host,
        cfg.mongodb_port,
        cfg.mongodb_replica_set,
        cfg.mongodb_timeout_ms,
    )


def get_mongo_client(
    settings: GridSettings | None = None,
    *,
    force_new: bool = False,
) -> MongoClient[dict[str, Any]]:
    """Return a cached singleton PyMongo MongoClient configured from environment/.env."""
    global _CACHED_CLIENT, _CACHED_CLIENT_KEY

    cfg = settings or get_settings()
    key = _settings_cache_key(cfg)

    with _CLIENT_LOCK:
        if force_new or _CACHED_CLIENT is None or _CACHED_CLIENT_KEY != key:
            if _CACHED_CLIENT is not None:
                try:
                    _CACHED_CLIENT.close()
                except Exception:
                    pass
            kwargs = cfg.get_mongo_client_kwargs()
            logger.debug(
                "Initializing cached MongoDB client",
                extra={
                    "connection_mode": "uri_env" if cfg.mongodb_uri else "host_port",
                    "database": cfg.mongodb_db,
                    "timeout_ms": cfg.mongodb_timeout_ms,
                },
            )
            _CACHED_CLIENT = MongoClient(**kwargs)
            _CACHED_CLIENT_KEY = key
        return _CACHED_CLIENT


def close_mongo_client() -> None:
    """Close and clear the cached singleton MongoClient."""
    global _CACHED_CLIENT, _CACHED_CLIENT_KEY
    with _CLIENT_LOCK:
        if _CACHED_CLIENT is not None:
            _CACHED_CLIENT.close()
            _CACHED_CLIENT = None
            _CACHED_CLIENT_KEY = None


def get_database(
    settings: GridSettings | None = None,
    client: MongoClient[dict[str, Any]] | None = None,
) -> Database[dict[str, Any]]:
    """Return the configured MongoDB Database using the cached MongoClient (or explicit client)."""
    cfg = settings or get_settings()
    mongo_client = client or get_mongo_client(cfg)
    return mongo_client[cfg.mongodb_db]


def get_topology_collection(
    db: Database[dict[str, Any]] | None = None,
    settings: GridSettings | None = None,
) -> Collection[dict[str, Any]]:
    """Return the grid_topology collection."""
    cfg = settings or get_settings()
    target_db = db if db is not None else get_database(cfg)
    return target_db[cfg.topology_collection]


def get_telemetry_collection(
    db: Database[dict[str, Any]] | None = None,
    settings: GridSettings | None = None,
) -> Collection[dict[str, Any]]:
    """Return the grid_telemetry Time Series collection."""
    cfg = settings or get_settings()
    target_db = db if db is not None else get_database(cfg)
    return target_db[cfg.telemetry_collection]


def get_risk_snapshots_collection(
    db: Database[dict[str, Any]] | None = None,
    settings: GridSettings | None = None,
) -> Collection[dict[str, Any]]:
    """Return the risk_snapshots collection."""
    cfg = settings or get_settings()
    target_db = db if db is not None else get_database(cfg)
    return target_db[cfg.risk_collection]


def get_incidents_collection(
    db: Database[dict[str, Any]] | None = None,
    settings: GridSettings | None = None,
) -> Collection[dict[str, Any]]:
    """Return the grid_incidents collection."""
    cfg = settings or get_settings()
    target_db = db if db is not None else get_database(cfg)
    return target_db[cfg.incidents_collection]


def get_oncall_contacts_collection(
    db: Database[dict[str, Any]] | None = None,
    settings: GridSettings | None = None,
) -> Collection[dict[str, Any]]:
    """Return the oncall_contacts collection for role-based alert routing."""
    cfg = settings or get_settings()
    target_db = db if db is not None else get_database(cfg)
    return target_db[cfg.oncall_collection]


def get_control_state_collection(
    db: Database[dict[str, Any]] | None = None,
    settings: GridSettings | None = None,
) -> Collection[dict[str, Any]]:
    """Return the grid_control_state collection for live dashboard-to-runner commands."""
    cfg = settings or get_settings()
    target_db = db if db is not None else get_database(cfg)
    return target_db[cfg.control_state_collection]


def get_external_feeds_collection(
    db: Database[dict[str, Any]] | None = None,
    settings: GridSettings | None = None,
) -> Collection[dict[str, Any]]:
    """Return the external_grid_feeds collection caching live KPTCL SLDC & Open-Meteo snapshots."""
    cfg = settings or get_settings()
    target_db = db if db is not None else get_database(cfg)
    return target_db[cfg.external_feeds_collection]


def check_connection(
    settings: GridSettings | None = None,
    client: MongoClient[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Ping MongoDB and inspect server version, replica set status, and collection counts."""
    cfg = settings or get_settings()
    mongo_client = client or get_mongo_client(cfg)
    db = mongo_client[cfg.mongodb_db]

    ping_res = mongo_client.admin.command("ping")
    try:
        server_info = mongo_client.server_info()
        version = server_info.get("version", "unknown")
    except Exception:
        version = "unknown"

    replica_set: str | None = None
    is_writable_primary: bool | None = None
    try:
        hello = mongo_client.admin.command("hello")
        replica_set = hello.get("setName")
        is_writable_primary = bool(hello.get("isWritablePrimary", False))
    except Exception:
        pass

    collections = sorted(db.list_collection_names())
    counts = {name: db[name].count_documents({}) for name in collections}
    status = {
        "ok": bool(ping_res.get("ok")),
        "database": cfg.mongodb_db,
        "server_version": version,
        "replica_set": replica_set,
        "is_writable_primary": is_writable_primary,
        "change_streams_ready": bool(replica_set),
        "collections": counts,
    }
    logger.info("MongoDB health check succeeded", extra=status)
    return status


def execute_idempotent_replace_bulk(
    collection: Collection[dict[str, Any]],
    operations: list[ReplaceOne[dict[str, Any]]],
) -> dict[str, int]:
    """Execute idempotent ReplaceOne(..., upsert=True) operations via bulk_write.

    Falls back to per-document replace_one when running on mongomock with PyMongo 4.20+.
    """
    if not operations:
        return {"total": 0, "upserted": 0, "modified": 0, "matched": 0}

    try:
        result = collection.bulk_write(operations, ordered=False)
        return {
            "total": len(operations),
            "upserted": int(result.upserted_count),
            "modified": int(result.modified_count),
            "matched": int(result.matched_count),
        }
    except TypeError as exc:
        if not type(collection).__module__.startswith("mongomock"):
            raise
        logger.debug(
            "Falling back from bulk_write to replace_one on mongomock backend",
            extra={"reason": str(exc), "count": len(operations)},
        )
        upserted = 0
        modified = 0
        matched = 0
        for op in operations:
            res = collection.replace_one(op._filter, op._doc, upsert=bool(op._upsert))
            if res.upserted_id is not None:
                upserted += 1
            modified += int(res.modified_count)
            matched += int(res.matched_count)
        return {
            "total": len(operations),
            "upserted": upserted,
            "modified": modified,
            "matched": matched,
        }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Inspect MongoDB connection configuration and run health checks."
    )
    parser.add_argument(
        "--ping",
        action="store_true",
        help="Ping MongoDB and print server version, replica set status, and collection counts.",
    )
    parser.add_argument(
        "--list-collections",
        action="store_true",
        help="List existing collections in the configured database.",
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
    try:
        if args.ping:
            status = check_connection(settings)
            print(json.dumps(status, indent=2))
            return 0 if status["ok"] else 1

        if args.list_collections:
            db = get_database(settings)
            colls = sorted(db.list_collection_names())
            print(json.dumps({"database": settings.mongodb_db, "collections": colls}, indent=2))
            return 0

        summary = settings.redacted_summary()
        logger.info("MongoDB connection settings resolved (use --ping to test live connectivity)")
        print(json.dumps(summary, indent=2))
        return 0
    finally:
        close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
