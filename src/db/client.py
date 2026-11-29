"""Compatibility re-exports delegating to src.db.connection."""

from __future__ import annotations

from src.db.connection import (
    check_connection,
    close_mongo_client,
    execute_idempotent_replace_bulk,
    get_database,
    get_incidents_collection,
    get_mongo_client,
    get_risk_snapshots_collection,
    get_telemetry_collection,
    get_topology_collection,
    main,
)

create_mongo_client = get_mongo_client

__all__ = [
    "check_connection",
    "close_mongo_client",
    "create_mongo_client",
    "execute_idempotent_replace_bulk",
    "get_database",
    "get_incidents_collection",
    "get_mongo_client",
    "get_risk_snapshots_collection",
    "get_telemetry_collection",
    "get_topology_collection",
    "main",
]

if __name__ == "__main__":
    raise SystemExit(main())
