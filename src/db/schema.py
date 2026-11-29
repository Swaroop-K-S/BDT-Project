"""Compatibility re-exports delegating to src.db.collections."""

from __future__ import annotations

from src.db.collections import (
    build_collection_specs as build_schema_plan,
    initialize_collections as ensure_collections_and_indexes,
    list_collections_and_indexes,
    main,
)

__all__ = [
    "build_schema_plan",
    "ensure_collections_and_indexes",
    "list_collections_and_indexes",
    "main",
]

if __name__ == "__main__":
    raise SystemExit(main())
