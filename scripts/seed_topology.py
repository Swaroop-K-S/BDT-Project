"""Seed realistic substations, 33kV/11kV feeders, and distribution transformers into grid_topology."""

from __future__ import annotations

import argparse
import json
import math
import random
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pymongo import ReplaceOne
from pymongo.database import Database

from src.config import GridSettings, get_settings
from src.db.collections import initialize_collections
from src.db.connection import (
    close_mongo_client,
    execute_idempotent_replace_bulk,
    get_database,
    get_oncall_contacts_collection,
    get_topology_collection,
)
from src.logging_utils import configure_logging, get_logger
from src.models import AssetType, GeoPoint, GridAsset, OnCallContact, ZoneType

logger = get_logger(__name__)

# Zone engineering profiles: Bengaluru metro substation clusters (NW Peenya, E/SE CBD-Koramangala, S Jayanagar)
_ZONE_PROFILES: dict[ZoneType, dict[str, Any]] = {
    ZoneType.INDUSTRIAL: {
        "code": "IND",
        "label": "Peenya Industrial Corridor",
        "base_lon": 77.5190,
        "base_lat": 13.0285,
        "substation_kva": 40_000.0,
        "feeder_33kv_kva": 18_000.0,
        "feeder_11kv_kva": 6_000.0,
        "transformer_kva_choices": [1000.0, 1600.0, 2500.0],
        "max_oil_temp_c": 98.0,
        "criticality_sub": 1.50,
        "criticality_feeder": 1.35,
        "criticality_tx": 1.25,
    },
    ZoneType.COMMERCIAL: {
        "code": "COM",
        "label": "CBD–Koramangala Business District",
        "base_lon": 77.6380,
        "base_lat": 12.9560,
        "substation_kva": 30_000.0,
        "feeder_33kv_kva": 14_000.0,
        "feeder_11kv_kva": 4_500.0,
        "transformer_kva_choices": [500.0, 750.0, 1000.0],
        "max_oil_temp_c": 94.0,
        "criticality_sub": 1.40,
        "criticality_feeder": 1.25,
        "criticality_tx": 1.15,
    },
    ZoneType.RESIDENTIAL: {
        "code": "RES",
        "label": "Jayanagar Residential Metro Sector",
        "base_lon": 77.5830,
        "base_lat": 12.9120,
        "substation_kva": 20_000.0,
        "feeder_33kv_kva": 10_000.0,
        "feeder_11kv_kva": 3_200.0,
        "transformer_kva_choices": [250.0, 315.0, 500.0],
        "max_oil_temp_c": 90.0,
        "criticality_sub": 1.25,
        "criticality_feeder": 1.10,
        "criticality_tx": 1.00,
    },
}


def _rated_three_phase_current_a(rated_kva: float, line_voltage_kv: float) -> float:
    """Compute rated 3-phase line current I = S / (sqrt(3) * V_LL)."""
    return round(rated_kva / (math.sqrt(3.0) * line_voltage_kv), 1)


def generate_hierarchical_topology(
    *,
    substations_per_zone: int = 1,
    feeders_33kv_per_sub: int = 2,
    feeders_11kv_per_33kv: int = 2,
    transformers_per_11kv: int = 3,
    seed: int = 42,
    as_of: datetime | None = None,
) -> list[GridAsset]:
    """Generate realistic substations, 33kV/11kV feeders, and distribution transformers across all 3 zones."""
    if min(substations_per_zone, feeders_33kv_per_sub, feeders_11kv_per_33kv, transformers_per_11kv) < 1:
        raise ValueError("All topology hierarchy counts must be >= 1.")

    rng = random.Random(seed)
    now = (as_of or datetime.now(timezone.utc)).astimezone(timezone.utc)
    assets: list[GridAsset] = []

    for zone_type in (ZoneType.INDUSTRIAL, ZoneType.COMMERCIAL, ZoneType.RESIDENTIAL):
        prof = _ZONE_PROFILES[zone_type]
        code = prof["code"]
        base_lon = prof["base_lon"]
        base_lat = prof["base_lat"]

        for s_idx in range(1, substations_per_zone + 1):
            sub_id = f"SUB-{code}-{s_idx:02d}"
            sub_bus_feeder = f"BUS-{code}-{s_idx:02d}"
            sub_lon = round(base_lon + rng.uniform(-0.014, 0.014), 5)
            sub_lat = round(base_lat + rng.uniform(-0.014, 0.014), 5)
            sub_kva = prof["substation_kva"]

            assets.append(
                GridAsset(
                    asset_id=sub_id,
                    name=f"{prof['label']} 33/11kV Substation #{s_idx}",
                    asset_type=AssetType.SUBSTATION,
                    feeder_id=sub_bus_feeder,
                    substation_id=sub_id,
                    zone_type=zone_type,
                    voltage_kv=33.0,
                    rated_kva=sub_kva,
                    max_current_a=_rated_three_phase_current_a(sub_kva, 33.0),
                    max_oil_temp_c=prof["max_oil_temp_c"],
                    upstream_feeder_id=None,
                    criticality_weight=prof["criticality_sub"],
                    location=GeoPoint(coordinates=(sub_lon, sub_lat)),
                    updated_at=now,
                )
            )

            for f33_idx in range(1, feeders_33kv_per_sub + 1):
                f33_id = f"FDR33-{code}-{s_idx:02d}-{f33_idx:02d}"
                f33_kva = prof["feeder_33kv_kva"]
                f33_lon = round(sub_lon + rng.uniform(-0.018, 0.018), 5)
                f33_lat = round(sub_lat + rng.uniform(-0.018, 0.018), 5)

                assets.append(
                    GridAsset(
                        asset_id=f33_id,
                        name=f"{prof['label']} 33kV Primary Feeder {s_idx}.{f33_idx}",
                        asset_type=AssetType.FEEDER,
                        feeder_id=f33_id,
                        substation_id=sub_id,
                        zone_type=zone_type,
                        voltage_kv=33.0,
                        rated_kva=f33_kva,
                        max_current_a=_rated_three_phase_current_a(f33_kva, 33.0),
                        max_oil_temp_c=85.0,
                        upstream_feeder_id=sub_bus_feeder,
                        criticality_weight=prof["criticality_feeder"],
                        location=GeoPoint(coordinates=(f33_lon, f33_lat)),
                        updated_at=now,
                    )
                )

                for f11_idx in range(1, feeders_11kv_per_33kv + 1):
                    f11_id = f"FDR11-{code}-{s_idx:02d}-{f33_idx:02d}-{f11_idx:02d}"
                    f11_kva = prof["feeder_11kv_kva"]
                    f11_lon = round(f33_lon + rng.uniform(-0.014, 0.014), 5)
                    f11_lat = round(f33_lat + rng.uniform(-0.014, 0.014), 5)

                    assets.append(
                        GridAsset(
                            asset_id=f11_id,
                            name=f"{prof['label']} 11kV Distribution Feeder {s_idx}.{f33_idx}.{f11_idx}",
                            asset_type=AssetType.FEEDER,
                            feeder_id=f11_id,
                            substation_id=sub_id,
                            zone_type=zone_type,
                            voltage_kv=11.0,
                            rated_kva=f11_kva,
                            max_current_a=_rated_three_phase_current_a(f11_kva, 11.0),
                            max_oil_temp_c=85.0,
                            upstream_feeder_id=f33_id,
                            criticality_weight=round(prof["criticality_feeder"] - 0.05, 2),
                            location=GeoPoint(coordinates=(f11_lon, f11_lat)),
                            updated_at=now,
                        )
                    )

                    for tx_idx in range(1, transformers_per_11kv + 1):
                        tx_id = f"TX-{code}-{s_idx:02d}-{f33_idx:02d}{f11_idx:02d}-{tx_idx:02d}"
                        tx_kva = float(rng.choice(prof["transformer_kva_choices"]))
                        tx_lon = round(f11_lon + rng.uniform(-0.010, 0.010), 5)
                        tx_lat = round(f11_lat + rng.uniform(-0.010, 0.010), 5)
                        # LV side (0.415 kV) rated current for distribution transformers
                        tx_max_current = _rated_three_phase_current_a(tx_kva, 0.415)

                        assets.append(
                            GridAsset(
                                asset_id=tx_id,
                                name=f"{prof['label']} {int(tx_kva)}kVA Distribution Transformer #{tx_idx}",
                                asset_type=AssetType.TRANSFORMER,
                                feeder_id=f11_id,
                                substation_id=sub_id,
                                zone_type=zone_type,
                                voltage_kv=11.0,
                                rated_kva=tx_kva,
                                max_current_a=tx_max_current,
                                max_oil_temp_c=prof["max_oil_temp_c"],
                                upstream_feeder_id=f11_id,
                                criticality_weight=prof["criticality_tx"],
                                location=GeoPoint(coordinates=(tx_lon, tx_lat)),
                                updated_at=now,
                            )
                        )

    return assets


def seed_topology(
    db: Database[dict[str, Any]],
    assets: list[GridAsset],
    settings: GridSettings | None = None,
) -> dict[str, Any]:
    """Idempotently upsert grid topology documents via ReplaceOne(..., upsert=True)."""
    cfg = settings or get_settings()
    collection = get_topology_collection(db=db, settings=cfg)
    ops = [
        ReplaceOne({"asset_id": asset.asset_id}, asset.to_mongo_doc(), upsert=True)
        for asset in assets
    ]
    write_stats = execute_idempotent_replace_bulk(collection, ops)

    by_type: dict[str, int] = {}
    by_zone: dict[str, int] = {}
    for asset in assets:
        by_type[asset.asset_type.value] = by_type.get(asset.asset_type.value, 0) + 1
        by_zone[asset.zone_type.value] = by_zone.get(asset.zone_type.value, 0) + 1

    summary = {
        "collection": cfg.topology_collection,
        "total_assets": len(assets),
        "by_asset_type": by_type,
        "by_zone_type": by_zone,
        "write_stats": write_stats,
    }
    logger.info("Seeded power grid topology", extra=summary)
    return summary


_TIER1_ENGINEER_NAMES: dict[ZoneType, str] = {
    ZoneType.INDUSTRIAL: "Aarav Kulkarni",
    ZoneType.COMMERCIAL: "Meera Deshmukh",
    ZoneType.RESIDENTIAL: "Rohan Nair",
}
_TIER2_MANAGER_NAMES: dict[ZoneType, str] = {
    ZoneType.INDUSTRIAL: "Vikram Rao",
    ZoneType.COMMERCIAL: "Priya Menon",
    ZoneType.RESIDENTIAL: "Ananya Iyer",
}


def generate_oncall_contacts(
    assets: list[GridAsset],
    settings: GridSettings | None = None,
    as_of: datetime | None = None,
) -> list[OnCallContact]:
    """Generate Tier 1 (Field Engineer) and Tier 2 (Control Room Manager) on-call routing records."""
    cfg = settings or get_settings()
    now = (as_of or datetime.now(timezone.utc)).astimezone(timezone.utc)
    auth_ids = cfg.parsed_authorized_user_ids()
    tier1_chat = cfg.telegram_tier1_chat_id
    tier2_chat = cfg.telegram_tier2_chat_id
    tier1_topic = cfg.ntfy_tier1_topic
    tier2_topic = cfg.ntfy_tier2_topic
    tier1_email = cfg.oncall_tier1_email
    tier2_email = cfg.oncall_tier2_email

    contacts: list[OnCallContact] = []
    substations = sorted(
        (a for a in assets if a.asset_type == AssetType.SUBSTATION),
        key=lambda a: a.asset_id,
    )
    for sub in substations:
        zone = sub.zone_type
        contacts.append(
            OnCallContact(
                contact_id=f"ONCALL-T1-{sub.asset_id}",
                substation_id=sub.asset_id,
                zone_type=zone,
                tier=1,
                name=_TIER1_ENGINEER_NAMES.get(zone, f"{zone.value.title()} Field Engineer"),
                role="Field Engineer",
                ntfy_topic=tier1_topic,
                email=tier1_email,
                telegram_chat_id=tier1_chat,
                authorized_user_ids=auth_ids,
                active=True,
                updated_at=now,
            )
        )
        contacts.append(
            OnCallContact(
                contact_id=f"ONCALL-T2-{sub.asset_id}",
                substation_id=sub.asset_id,
                zone_type=zone,
                tier=2,
                name=_TIER2_MANAGER_NAMES.get(zone, f"{zone.value.title()} Control Room Manager"),
                role="Control Room Manager",
                ntfy_topic=tier2_topic,
                email=tier2_email,
                telegram_chat_id=tier2_chat,
                authorized_user_ids=auth_ids,
                active=True,
                updated_at=now,
            )
        )

    # Global Control Room fallback contacts (substation_id=None, zone_type=None)
    contacts.append(
        OnCallContact(
            contact_id="ONCALL-T1-DEFAULT",
            substation_id=None,
            zone_type=None,
            tier=1,
            name="Grid Field Duty Desk",
            role="Field Engineer",
            ntfy_topic=tier1_topic,
            email=tier1_email,
            telegram_chat_id=tier1_chat,
            authorized_user_ids=auth_ids,
            active=True,
            updated_at=now,
        )
    )
    contacts.append(
        OnCallContact(
            contact_id="ONCALL-T2-DEFAULT",
            substation_id=None,
            zone_type=None,
            tier=2,
            name="Chief Grid Dispatcher",
            role="Control Room Manager",
            ntfy_topic=tier2_topic,
            email=tier2_email,
            telegram_chat_id=tier2_chat,
            authorized_user_ids=auth_ids,
            active=True,
            updated_at=now,
        )
    )
    return contacts


def seed_oncall_contacts(
    db: Database[dict[str, Any]],
    contacts: list[OnCallContact],
    settings: GridSettings | None = None,
) -> dict[str, Any]:
    """Idempotently upsert oncall_contacts documents via ReplaceOne(..., upsert=True)."""
    cfg = settings or get_settings()
    collection = get_oncall_contacts_collection(db=db, settings=cfg)
    ops = [
        ReplaceOne({"contact_id": c.contact_id}, c.to_mongo_doc(), upsert=True)
        for c in contacts
    ]
    write_stats = execute_idempotent_replace_bulk(collection, ops)
    summary = {
        "collection": cfg.oncall_collection,
        "total_contacts": len(contacts),
        "tier1_count": sum(1 for c in contacts if c.tier == 1),
        "tier2_count": sum(1 for c in contacts if c.tier == 2),
        "write_stats": write_stats,
    }
    logger.info("Seeded on-call routing contacts", extra=summary)
    return summary


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Seed realistic substations, 33kV/11kV feeders, and distribution transformers into MongoDB."
    )
    parser.add_argument("--substations-per-zone", type=int, default=1, help="Substations per zone (x3 zones).")
    parser.add_argument("--feeders-33kv", type=int, default=2, help="33kV primary feeders per substation.")
    parser.add_argument("--feeders-11kv", type=int, default=2, help="11kV distribution feeders per 33kV feeder.")
    parser.add_argument("--transformers-per-feeder", type=int, default=3, help="Distribution transformers per 11kV feeder.")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed.")
    parser.add_argument(
        "--real-osm",
        action="store_true",
        help="Seed real Bengaluru KPTCL/BESCOM substations from OpenStreetMap Overpass (with local cache fallback).",
    )
    parser.add_argument(
        "--osm-cache-path",
        type=Path,
        default=None,
        help="Optional path to cached Bengaluru OSM substations JSON.",
    )
    parser.add_argument(
        "--max-substations",
        type=int,
        default=6,
        help="Maximum real OSM substations to anchor when --real-osm is set (default: 6).",
    )
    parser.add_argument(
        "--offline-only",
        action="store_true",
        help="When --real-osm is set, use cached OSM JSON without querying Overpass online.",
    )
    parser.add_argument(
        "--init-collections",
        action="store_true",
        help="Ensure MongoDB collections and indexes exist before seeding.",
    )
    parser.add_argument(
        "--verify-idempotency",
        action="store_true",
        help="Run a second upsert pass to verify zero duplicate documents are created.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Generate and validate topology models without writing to MongoDB.",
    )
    parser.add_argument(
        "--in-memory",
        action="store_true",
        help="Run against an in-memory mongomock database.",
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

    osm_source = "synthetic_bengaluru"
    if args.real_osm:
        from src.ingest.osm_topology import (
            DEFAULT_OSM_CACHE_PATH,
            build_osm_hierarchical_topology,
            fetch_osm_bengaluru_substations,
        )

        cache_path = args.osm_cache_path or DEFAULT_OSM_CACHE_PATH
        subs, osm_source = fetch_osm_bengaluru_substations(
            cache_path=cache_path,
            offline_only=args.offline_only,
        )
        assets = build_osm_hierarchical_topology(
            subs,
            max_substations=args.max_substations,
            feeders_33kv_per_sub=max(1, min(args.feeders_33kv, 2)),
            feeders_11kv_per_33kv=args.feeders_11kv,
            transformers_per_11kv=args.transformers_per_feeder,
            seed=args.seed,
            topology_source="osm_bengaluru",
        )
    else:
        assets = generate_hierarchical_topology(
            substations_per_zone=args.substations_per_zone,
            feeders_33kv_per_sub=args.feeders_33kv,
            feeders_11kv_per_33kv=args.feeders_11kv,
            transformers_per_11kv=args.transformers_per_feeder,
            seed=args.seed,
        )

    if args.dry_run:
        summary = {
            "dry_run": True,
            "total_assets": len(assets),
            "zones": sorted({a.zone_type.value for a in assets}),
            "asset_types": {
                t.value: sum(1 for a in assets if a.asset_type == t) for t in AssetType
            },
            "sample_transformer": next(
                a.model_dump(mode="json") for a in assets if a.asset_type == AssetType.TRANSFORMER
            ),
        }
        print(json.dumps(summary, indent=2))
        return 0

    mock_client: Any = None
    try:
        if args.in_memory:
            import mongomock

            mock_client = mongomock.MongoClient(tz_aware=True)
            db = mock_client[settings.mongodb_db]
        else:
            db = get_database(settings)

        output: dict[str, Any] = {"topology_source": osm_source}
        if args.init_collections:
            output["collections"] = initialize_collections(db, settings)
        output["seed"] = seed_topology(db, assets, settings)
        contacts = generate_oncall_contacts(assets, settings)
        output["oncall_contacts"] = seed_oncall_contacts(db, contacts, settings)

        if args.verify_idempotency:
            count_before = get_topology_collection(db, settings).count_documents({})
            second = seed_topology(db, assets, settings)
            count_after = get_topology_collection(db, settings).count_documents({})
            oncall_before = get_oncall_contacts_collection(db, settings).count_documents({})
            second_oncall = seed_oncall_contacts(db, contacts, settings)
            oncall_after = get_oncall_contacts_collection(db, settings).count_documents({})
            output["idempotency_check"] = {
                "count_before": count_before,
                "count_after": count_after,
                "second_pass_upserted": second["write_stats"]["upserted"],
                "oncall_before": oncall_before,
                "oncall_after": oncall_after,
                "passed": (
                    count_before == count_after
                    and second["write_stats"]["upserted"] == 0
                    and oncall_before == oncall_after
                    and second_oncall["write_stats"]["upserted"] == 0
                ),
            }

        print(json.dumps(output, indent=2, default=str))
        if args.verify_idempotency and not output["idempotency_check"]["passed"]:
            return 1
        return 0
    finally:
        if mock_client is not None:
            mock_client.close()
        else:
            close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
