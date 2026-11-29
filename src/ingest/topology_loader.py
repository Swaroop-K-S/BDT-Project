"""Topology loader delegating to hierarchical substation/feeder/transformer generator."""

from __future__ import annotations

from scripts.seed_topology import (
    generate_hierarchical_topology as generate_grid_topology,
    main,
    seed_topology as upsert_topology,
)

__all__ = ["generate_grid_topology", "upsert_topology", "main"]

if __name__ == "__main__":
    raise SystemExit(main())
