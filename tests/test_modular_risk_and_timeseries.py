"""Tests for modular risk package, cascading risk, Time Series best practices, and sharding."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from scripts.seed_topology import generate_hierarchical_topology, seed_topology
from scripts.setup_sharding import build_sharding_plan, main as sharding_main
from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.connection import get_risk_snapshots_collection
from src.ingest.simulator import (
    BulkTelemetryLoader,
    canonicalize_telemetry_doc,
    generate_telemetry_readings,
    group_batch_by_metafield,
    ingest_telemetry_batches,
)
from src.risk.cascading_risk import (
    build_cascading_graph_pipeline,
    compute_cascading_risk,
    propagate_cascading_risk,
)
from src.risk.pipeline_builder import (
    build_distinct_metadata_pipeline,
    build_risk_aggregation_pipeline,
)
from src.risk.risk_runner import fetch_distinct_metadata_values, run_risk_aggregation


def test_cascading_risk_propagates_transformer_to_feeder_to_substation(
    settings: GridSettings,
) -> None:
    topology = [
        {
            "asset_id": "SUB-IND-01",
            "asset_type": "substation",
            "substation_id": "SUB-IND-01",
            "feeder_id": "SUB-IND-01",
            "upstream_feeder_id": None,
            "nominal_voltage_kv": 132.0,
            "zone_type": "industrial",
        },
        {
            "asset_id": "FDR33-IND-01-01",
            "asset_type": "feeder",
            "substation_id": "SUB-IND-01",
            "feeder_id": "FDR33-IND-01-01",
            "upstream_feeder_id": "SUB-IND-01",
            "nominal_voltage_kv": 33.0,
            "zone_type": "industrial",
        },
        {
            "asset_id": "FDR11-IND-01-01-01",
            "asset_type": "feeder",
            "substation_id": "SUB-IND-01",
            "feeder_id": "FDR11-IND-01-01-01",
            "upstream_feeder_id": "FDR33-IND-01-01",
            "nominal_voltage_kv": 11.0,
            "zone_type": "industrial",
        },
        {
            "asset_id": "TX-IND-01-0101-01",
            "asset_type": "transformer",
            "substation_id": "SUB-IND-01",
            "feeder_id": "FDR11-IND-01-01-01",
            "upstream_feeder_id": "FDR11-IND-01-01-01",
            "nominal_voltage_kv": 11.0,
            "zone_type": "industrial",
        },
        {
            "asset_id": "TX-IND-01-0101-02",
            "asset_type": "transformer",
            "substation_id": "SUB-IND-01",
            "feeder_id": "FDR11-IND-01-01-01",
            "upstream_feeder_id": "FDR11-IND-01-01-01",
            "nominal_voltage_kv": 11.0,
            "zone_type": "industrial",
        },
    ]
    snapshots = [
        {"asset_id": "SUB-IND-01", "asset_type": "substation", "risk_score": 10.0},
        {"asset_id": "FDR33-IND-01-01", "asset_type": "feeder", "risk_score": 15.0},
        {"asset_id": "FDR11-IND-01-01-01", "asset_type": "feeder", "risk_score": 20.0},
        {"asset_id": "TX-IND-01-0101-01", "asset_type": "transformer", "risk_score": 96.0},
        {"asset_id": "TX-IND-01-0101-02", "asset_type": "transformer", "risk_score": 82.0},
    ]

    enriched = {d["asset_id"]: d for d in compute_cascading_risk(topology, snapshots, settings=settings)}

    # Both transformers are stressed -> 11kV feeder gets peak*0.72 + coincident bonus (6.0)
    f11 = enriched["FDR11-IND-01-01-01"]
    assert f11["local_risk_score"] == 20.0
    assert f11["cascading_risk_score"] == pytest.approx(96.0 * 0.72 + 6.0, abs=0.05)
    assert f11["cascading_delta"] > 50.0
    assert [c["asset_id"] for c in f11["cascading_contributors"]] == [
        "TX-IND-01-0101-01",
        "TX-IND-01-0101-02",
    ]

    # Stress continues propagating up to 33kV feeder and substation with attenuation
    f33 = enriched["FDR33-IND-01-01"]
    sub = enriched["SUB-IND-01"]
    assert f33["cascading_risk_score"] > f33["local_risk_score"]
    assert sub["cascading_risk_score"] > sub["local_risk_score"]
    assert f11["cascading_risk_score"] > f33["cascading_risk_score"] > sub["cascading_risk_score"]


def test_cascading_risk_persist_and_graph_pipeline(mock_db: Any, settings: GridSettings) -> None:
    initialize_collections(mock_db, settings)
    end = datetime(2026, 7, 1, 16, 0, tzinfo=timezone.utc)
    start = end - timedelta(minutes=15)
    assets = generate_hierarchical_topology(substations_per_zone=1, seed=42, as_of=end)
    seed_topology(mock_db, assets, settings)
    readings = generate_telemetry_readings(
        assets=assets,
        duration_minutes=15,
        interval_seconds=60,
        end_time=end,
        fault_profile="extreme_storm",
        nominal_frequency_hz=settings.nominal_frequency_hz,
        seed=42,
    )
    ingest_telemetry_batches(mock_db, readings, batch_size=250, settings=settings)
    run_risk_aggregation(mock_db, start, end, settings=settings, mode="bulk_upsert")

    summary = propagate_cascading_risk(mock_db, window_end=end, persist=True, settings=settings)
    assert summary["evaluated_assets"] == len(assets)
    assert summary["persisted"] is True
    assert get_risk_snapshots_collection(mock_db, settings).count_documents({}) == len(assets)

    graph_pipe = build_cascading_graph_pipeline(settings=settings, zone_type="industrial")
    assert any("$graphLookup" in stage for stage in graph_pipe)


def test_metafield_batch_grouping_in_simulators() -> None:
    t0 = datetime(2026, 7, 1, 12, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(minutes=1)
    unsorted = [
        {"timestamp": t1, "metadata": {"substation_id": "SUB-2", "feeder_id": "F2", "asset_id": "B"}},
        {"timestamp": t0, "metadata": {"substation_id": "SUB-1", "feeder_id": "F1", "asset_id": "A"}},
        {"timestamp": t0, "metadata": {"substation_id": "SUB-2", "feeder_id": "F2", "asset_id": "B"}},
        {"timestamp": t1, "metadata": {"substation_id": "SUB-1", "feeder_id": "F1", "asset_id": "A"}},
    ]
    grouped = group_batch_by_metafield(unsorted)
    assert [(d["metadata"]["asset_id"], d["timestamp"]) for d in grouped] == [
        ("A", t0),
        ("A", t1),
        ("B", t0),
        ("B", t1),
    ]

    # Verify canonicalize_telemetry_doc enforces consistent metaField & top-level key order
    scrambled_1 = {
        "voltage_pu": 1.0,
        "metadata": {"zone_type": "industrial", "asset_id": "A", "substation_id": "SUB-1", "feeder_id": "F1"},
        "current_a": 120.0,
        "timestamp": t0,
    }
    scrambled_2 = {
        "timestamp": t0,
        "current_a": 120.0,
        "metadata": {"feeder_id": "F1", "substation_id": "SUB-1", "asset_id": "A", "zone_type": "industrial"},
        "voltage_pu": 1.0,
    }
    c1 = canonicalize_telemetry_doc(scrambled_1)
    c2 = canonicalize_telemetry_doc(scrambled_2)
    assert list(c1.keys()) == list(c2.keys()) == ["timestamp", "metadata", "current_a", "voltage_pu"]
    assert list(c1["metadata"].keys()) == list(c2["metadata"].keys()) == [
        "asset_id",
        "feeder_id",
        "substation_id",
        "zone_type",
    ]

    captured_order: list[str] = []

    class _RecordingCollection:
        def bulk_write(self, ops: list[Any], ordered: bool = False) -> Any:
            assert ordered is False
            for op in ops:
                captured_order.append(op._doc["metadata"]["asset_id"])
            return type("_Res", (), {"inserted_count": len(ops)})()

    loader = BulkTelemetryLoader(_RecordingCollection(), batch_size=10, group_by_meta=True)  # type: ignore[arg-type]
    inserted, failed = loader.write_batch(unsorted)
    assert inserted == 4 and failed == 0
    assert captured_order == ["A", "A", "B", "B"]


def test_distinct_metadata_uses_group_and_no_distinct_calls_in_source(
    mock_db: Any, settings: GridSettings
) -> None:
    # 1. Static guardrail: no .distinct( calls anywhere in src/ or scripts/
    repo_root = Path(__file__).resolve().parents[1]
    offenders: list[str] = []
    for folder in ("src", "scripts"):
        for py_file in (repo_root / folder).rglob("*.py"):
            if ".distinct(" in py_file.read_text(encoding="utf-8"):
                offenders.append(str(py_file.relative_to(repo_root)))
    assert offenders == [], f"Avoid .distinct() on MongoDB Time Series collections: {offenders}"

    # 2. Verify $group-backed metadata query helper works on grid_telemetry
    pipe = build_distinct_metadata_pipeline("substation_id")
    assert any("$group" in s for s in pipe)
    with pytest.raises(ValueError):
        build_distinct_metadata_pipeline("invalid_field")

    initialize_collections(mock_db, settings)
    end = datetime(2026, 7, 1, 16, 0, tzinfo=timezone.utc)
    assets = generate_hierarchical_topology(substations_per_zone=1, seed=7, as_of=end)
    readings = generate_telemetry_readings(
        assets=assets,
        duration_minutes=2,
        interval_seconds=60,
        end_time=end,
        fault_profile="normal",
        seed=7,
    )
    ingest_telemetry_batches(mock_db, readings, batch_size=200, settings=settings)
    subs = fetch_distinct_metadata_values(mock_db, "substation_id", settings=settings)
    assert sorted(subs) == ["SUB-COM-01", "SUB-IND-01", "SUB-RES-01"]


def test_sharding_plan_uses_metafield_never_deprecated_timefield(
    settings: GridSettings, capsys: pytest.CaptureFixture[str]
) -> None:
    for strategy in ("compound_meta", "hashed_asset"):
        plan = build_sharding_plan(settings, strategy=strategy)  # type: ignore[arg-type]
        assert plan["mongodb_8_compliant"] is True
        assert plan["uses_deprecated_timefield_shard_key"] is False
        shard_step = next(c for c in plan["commands"] if c["step"] == "shard_grid_telemetry")
        shard_key = shard_step["command"]["key"]
        assert "timestamp" not in shard_key
        assert all(k.startswith("metadata.") for k in shard_key)

    assert sharding_main(["--strategy", "compound_meta", "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "metadata.substation_id" in out
    assert "shardCollection" in out

    # Confirm modular pipeline builder matches expected stage order
    now = datetime(2026, 7, 1, 16, 0, tzinfo=timezone.utc)
    stages = [next(iter(s)) for s in build_risk_aggregation_pipeline(now - timedelta(minutes=15), now, settings)]
    assert stages[0] == "$match"
    assert "$group" in stages
    assert "$lookup" in stages
    assert stages[-1] == "$merge"
