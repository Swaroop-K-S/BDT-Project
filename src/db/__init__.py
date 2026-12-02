"""MongoDB connection, collection initialization, and index management package."""

from __future__ import annotations

from typing import Any

__all__ = [
    "build_collection_specs",
    "check_connection",
    "close_mongo_client",
    "execute_idempotent_replace_bulk",
    "get_control_state_collection",
    "get_database",
    "get_external_feeds_collection",
    "get_incidents_collection",
    "get_mongo_client",
    "get_oncall_contacts_collection",
    "get_risk_snapshots_collection",
    "get_telemetry_collection",
    "get_topology_collection",
    "initialize_collections",
    "list_collections_and_indexes",
]

_CONNECTION_EXPORTS = frozenset(
    {
        "check_connection",
        "close_mongo_client",
        "execute_idempotent_replace_bulk",
        "get_control_state_collection",
        "get_database",
        "get_external_feeds_collection",
        "get_incidents_collection",
        "get_mongo_client",
        "get_oncall_contacts_collection",
        "get_risk_snapshots_collection",
        "get_telemetry_collection",
        "get_topology_collection",
    }
)
_COLLECTIONS_EXPORTS = frozenset(
    {
        "build_collection_specs",
        "initialize_collections",
        "list_collections_and_indexes",
    }
)


def __getattr__(name: str) -> Any:
    if name in _CONNECTION_EXPORTS:
        from src.db import connection

        return getattr(connection, name)
    if name in _COLLECTIONS_EXPORTS:
        from src.db import collections

        return getattr(collections, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
