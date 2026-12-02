"""MongoDB 8.0+ Sharding setup and dry-run planner for Grid Risk Engine.

Configures ``grid_telemetry`` sharding on ``metaField`` (never deprecated
``timeField``) and ``risk_snapshots`` sharding aligned with idempotent
``$merge`` keys. Safe to inspect on non-sharded clusters via ``--dry-run``.
"""

from __future__ import annotations

import argparse
import json
from typing import Any, Literal

from pymongo.errors import OperationFailure

from src.config import GridSettings, get_settings
from src.db.connection import close_mongo_client, get_mongo_client
from src.logging_utils import configure_logging, get_logger

logger = get_logger(__name__)

ShardStrategy = Literal["compound_meta", "hashed_asset"]


def build_sharding_plan(
    settings: GridSettings | None = None,
    *,
    strategy: ShardStrategy = "compound_meta",
) -> dict[str, Any]:
    """Build deterministic MongoDB 8.0+ sharding commands using metaField shard keys."""
    cfg = settings or get_settings()
    db_name = cfg.mongodb_db

    if strategy == "compound_meta":
        telemetry_key: dict[str, Any] = {
            "metadata.substation_id": 1,
            "metadata.asset_id": 1,
        }
        telemetry_index_name = "idx_shard_telemetry_substation_asset"
        rationale = (
            "Shards Time Series buckets by metaField (substation_id + asset_id) for "
            "MongoDB 8.0+ compliance, balanced writes, and single-shard substation queries."
        )
    elif strategy == "hashed_asset":
        telemetry_key = {"metadata.asset_id": "hashed"}
        telemetry_index_name = "idx_shard_telemetry_asset_hashed"
        rationale = (
            "Hashes metadata.asset_id across shards for uniform write distribution "
            "when substation asset counts are skewed (avoids deprecated timeField sharding)."
        )
    else:
        raise ValueError(f"Unsupported shard strategy: {strategy!r}")

    # Align risk_snapshots shard key with unique $merge key {asset_id, window_end}
    risk_key: dict[str, Any] = {"asset_id": 1, "window_end": 1}

    return {
        "database": db_name,
        "strategy": strategy,
        "mongodb_8_compliant": True,
        "uses_deprecated_timefield_shard_key": False,
        "rationale": rationale,
        "commands": [
            {
                "step": "enable_sharding",
                "target": "admin",
                "command": {"enableSharding": db_name},
            },
            {
                "step": "ensure_telemetry_shard_index",
                "target": f"{db_name}.{cfg.telemetry_collection}",
                "index": {"keys": list(telemetry_key.items()), "name": telemetry_index_name},
            },
            {
                "step": "shard_grid_telemetry",
                "target": "admin",
                "command": {
                    "shardCollection": f"{db_name}.{cfg.telemetry_collection}",
                    "key": telemetry_key,
                    "timeseries": {
                        "timeField": "timestamp",
                        "metaField": "metadata",
                        "granularity": "minutes",
                    },
                },
            },
            {
                "step": "shard_risk_snapshots",
                "target": "admin",
                "command": {
                    "shardCollection": f"{db_name}.{cfg.risk_collection}",
                    "key": risk_key,
                },
            },
        ],
        "unsharded_collections": [cfg.topology_collection, cfg.incidents_collection],
    }


def apply_sharding_plan(
    client: Any,
    settings: GridSettings | None = None,
    *,
    strategy: ShardStrategy = "compound_meta",
) -> dict[str, Any]:
    """Execute the sharding plan against a ``mongos`` router (idempotent)."""
    cfg = settings or get_settings()
    plan = build_sharding_plan(cfg, strategy=strategy)
    admin_db = client.admin
    hello = admin_db.command("hello")
    if hello.get("msg") != "isdbgrid":
        raise RuntimeError(
            "Target MongoDB server is not a mongos sharded router. "
            "Run with --dry-run to inspect the sharding plan locally."
        )

    applied: list[dict[str, Any]] = []
    db = client[cfg.mongodb_db]
    for step in plan["commands"]:
        if step["step"] == "ensure_telemetry_shard_index":
            idx = step["index"]
            db[cfg.telemetry_collection].create_index(idx["keys"], name=idx["name"])
            applied.append({"step": step["step"], "status": "ensured"})
        else:
            try:
                admin_db.command(step["command"])
                applied.append({"step": step["step"], "status": "applied"})
            except OperationFailure as exc:
                if exc.code in {20, 23}:  # AlreadyInitialized / AlreadySharded
                    applied.append({"step": step["step"], "status": "already_configured"})
                else:
                    raise
    logger.info("Applied MongoDB sharding plan", extra={"strategy": strategy, "steps": len(applied)})
    return {"plan": plan, "applied": applied}


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Plan or apply MongoDB 8.0+ metaField sharding for Grid Risk Engine."
    )
    parser.add_argument(
        "--strategy",
        choices=["compound_meta", "hashed_asset"],
        default="compound_meta",
        help="metaField sharding strategy (default: compound_meta).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the MongoDB sharding plan JSON without connecting to mongos.",
    )
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)

    if args.dry_run:
        plan = build_sharding_plan(settings, strategy=args.strategy)
        print(json.dumps(plan, indent=2))
        return 0

    try:
        client = get_mongo_client(settings)
        result = apply_sharding_plan(client, settings, strategy=args.strategy)
        print(json.dumps(result, indent=2, default=str))
        return 0
    except RuntimeError as exc:
        logger.error("Sharding setup requires mongos", extra={"reason": str(exc)})
        print(f"ERROR: {exc}")
        return 2
    finally:
        close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
