"""Tests for connection helpers, Time Series collection initialization, indexes, and topology seeding."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

from scripts.seed_topology import generate_hierarchical_topology, seed_topology
from src.config import GridSettings
from src.db.collections import (
    build_collection_specs,
    initialize_collections,
    list_collections_and_indexes,
)
from src.db.connection import (
    close_mongo_client,
    get_incidents_collection,
    get_mongo_client,
    get_risk_snapshots_collection,
    get_telemetry_collection,
    get_topology_collection,
)
from src.models import AssetType, ZoneType


def test_singleton_client_and_collection_getters(mock_db: Any, settings: GridSettings) -> None:
    try:
        c1 = get_mongo_client(settings)
        c2 = get_mongo_client(settings)
        assert c1 is c2
    finally:
        close_mongo_client()

    assert get_topology_collection(mock_db, settings).name == "grid_topology"
    assert get_telemetry_collection(mock_db, settings).name == "grid_telemetry"
    assert get_risk_snapshots_collection(mock_db, settings).name == "risk_snapshots"
    assert get_incidents_collection(mock_db, settings).name == "grid_incidents"


def test_collection_specs_declare_timeseries_metadata_and_unique_indexes(
    settings: GridSettings,
) -> None:
    plan = build_collection_specs(settings)
    telem_spec = plan["collections"]["grid_telemetry"]
    assert telem_spec["type"] == "timeseries"
    assert telem_spec["options"]["timeseries"]["timeField"] == "timestamp"
    assert telem_spec["options"]["timeseries"]["metaField"] == "metadata"
    assert telem_spec["options"]["timeseries"]["granularity"] == "minutes"
    assert telem_spec["options"]["expireAfterSeconds"] == settings.telemetry_ttl_seconds

    risk_indexes = plan["collections"]["risk_snapshots"]["indexes"]
    uq_window = next(i for i in risk_indexes if i["name"] == "uq_risk_asset_window")
    assert uq_window["unique"] is True
    assert [k for k, _ in uq_window["keys"]] == ["asset_id", "window_start", "window_end"]

    inc_indexes = plan["collections"]["grid_incidents"]["indexes"]
    uq_inc = next(i for i in inc_indexes if i["name"] == "uq_incidents_incident_id")
    assert uq_inc["unique"] is True


def test_initialize_collections_invokes_native_timeseries_create(settings: GridSettings) -> None:
    fake_db = MagicMock()
    fake_db.list_collection_names.return_value = []
    fake_coll = MagicMock()
    fake_coll.create_index.side_effect = lambda keys, name, unique=False: name
    fake_db.__getitem__.return_value = fake_coll

    report = initialize_collections(fake_db, settings)
    assert report["timeseries_native"] is True
    assert "grid_telemetry" in report["created_collections"]

    fake_db.create_collection.assert_any_call(
        "grid_telemetry",
        timeseries={"timeField": "timestamp", "metaField": "metadata", "granularity": "minutes"},
        expireAfterSeconds=settings.telemetry_ttl_seconds,
    )


def test_initialize_and_list_collections_indexes_idempotent(
    mock_db: Any, settings: GridSettings
) -> None:
    first = initialize_collections(mock_db, settings)
    assert len(first["created_collections"]) == 7

    second = initialize_collections(mock_db, settings)
    assert second["created_collections"] == []
    assert set(second["existing_collections"]) == {
        "grid_topology",
        "grid_telemetry",
        "risk_snapshots",
        "grid_incidents",
        "oncall_contacts",
        "grid_control_state",
        "external_grid_feeds",
    }

    inspected = list_collections_and_indexes(mock_db, settings)
    for coll_name in ("grid_topology", "grid_telemetry", "risk_snapshots", "grid_incidents"):
        assert inspected["collections"][coll_name]["exists"] is True
        idx_names = {idx["name"] for idx in inspected["collections"][coll_name]["indexes"]}
        assert "_id_" in idx_names
        assert len(idx_names) >= 3
    for coll_name in ("oncall_contacts", "grid_control_state", "external_grid_feeds"):
        assert inspected["collections"][coll_name]["exists"] is True


def test_seed_topology_hierarchy_zones_and_idempotency(
    mock_db: Any, settings: GridSettings
) -> None:
    initialize_collections(mock_db, settings)
    assets_a = generate_hierarchical_topology(
        substations_per_zone=1,
        feeders_33kv_per_sub=2,
        feeders_11kv_per_33kv=2,
        transformers_per_11kv=3,
        seed=101,
    )
    assets_b = generate_hierarchical_topology(
        substations_per_zone=1,
        feeders_33kv_per_sub=2,
        feeders_11kv_per_33kv=2,
        transformers_per_11kv=3,
        seed=101,
    )
    # Per zone: 1 sub + 2 (33kV) + 4 (11kV) + 12 (transformers) = 19 assets * 3 zones = 57
    assert len(assets_a) == 57
    assert [a.asset_id for a in assets_a] == [b.asset_id for b in assets_b]

    zones = {a.zone_type for a in assets_a}
    assert zones == {ZoneType.INDUSTRIAL, ZoneType.COMMERCIAL, ZoneType.RESIDENTIAL}

    # Verify required schema fields and upstream lineage
    feeder_ids = {a.feeder_id for a in assets_a}
    for asset in assets_a:
        assert asset.rated_kva > 0
        assert asset.max_current_a > 0
        assert asset.max_oil_temp_c >= 85.0
        if asset.asset_type == AssetType.TRANSFORMER:
            assert asset.upstream_feeder_id in feeder_ids

    res1 = seed_topology(mock_db, assets_a, settings)
    assert res1["write_stats"]["upserted"] == 57
    assert get_topology_collection(mock_db, settings).count_documents({}) == 57

    # Second pass must be 100% idempotent
    res2 = seed_topology(mock_db, assets_a, settings)
    assert res2["write_stats"]["upserted"] == 0
    assert get_topology_collection(mock_db, settings).count_documents({}) == 57
