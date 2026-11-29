"""Tests for telemetry simulation, risk scoring, and idempotent MongoDB aggregation."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from scripts.seed_topology import generate_hierarchical_topology, seed_topology
from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.connection import get_risk_snapshots_collection
from src.ingest.telemetry_simulator import generate_telemetry_readings, ingest_telemetry_batches
from src.models import RiskTier
from src.risk.aggregator import build_risk_aggregation_pipeline, run_risk_aggregation
from src.risk.scoring import evaluate_asset_risk


def test_risk_scoring_profiles(settings: GridSettings) -> None:
    nominal = evaluate_asset_risk(
        avg_utilization_pct=58.0,
        max_utilization_pct=66.0,
        max_voltage_dev_pu=0.012,
        max_freq_dev_hz=0.02,
        max_temperature_c=64.0,
        breaker_trips=0,
        settings=settings,
    )
    assert nominal.risk_tier == RiskTier.LOW
    assert nominal.risk_score < 20.0
    assert nominal.dominant_driver == "nominal"

    overload = evaluate_asset_risk(
        avg_utilization_pct=102.0,
        max_utilization_pct=116.0,
        max_voltage_dev_pu=0.03,
        max_freq_dev_hz=0.04,
        max_temperature_c=104.0,
        breaker_trips=0,
        criticality_weight=1.4,
        settings=settings,
    )
    assert overload.risk_tier == RiskTier.CRITICAL
    assert overload.risk_score >= settings.critical_risk_threshold
    assert overload.dominant_driver == "thermal_overload"

    voltage_sag = evaluate_asset_risk(
        avg_utilization_pct=65.0,
        max_utilization_pct=72.0,
        max_voltage_dev_pu=0.115,
        max_freq_dev_hz=0.03,
        max_temperature_c=70.0,
        breaker_trips=0,
        settings=settings,
    )
    assert voltage_sag.risk_tier in {RiskTier.HIGH, RiskTier.CRITICAL}
    assert voltage_sag.dominant_driver == "voltage_instability"

    trip = evaluate_asset_risk(
        avg_utilization_pct=60.0,
        max_utilization_pct=65.0,
        max_voltage_dev_pu=0.01,
        max_freq_dev_hz=0.02,
        max_temperature_c=65.0,
        breaker_trips=2,
        criticality_weight=1.3,
        settings=settings,
    )
    assert trip.risk_tier == RiskTier.CRITICAL
    assert trip.dominant_driver == "breaker_trip"


def test_aggregation_pipeline_contains_idempotent_merge(settings: GridSettings) -> None:
    end = datetime(2026, 6, 1, 15, 0, tzinfo=timezone.utc)
    start = end - timedelta(minutes=30)
    pipeline = build_risk_aggregation_pipeline(start, end, settings=settings, include_merge=True)

    stage_names = [next(iter(stage.keys())) for stage in pipeline]
    assert stage_names[0] == "$match"
    assert "$group" in stage_names
    assert "$lookup" in stage_names
    assert stage_names[-1] == "$merge"
    assert pipeline[1]["$group"]["_id"] == "$metadata.asset_id"

    merge_spec = pipeline[-1]["$merge"]
    assert merge_spec["into"] == "risk_snapshots"
    assert merge_spec["on"] == ["asset_id", "window_start", "window_end"]
    assert merge_spec["whenMatched"] == "replace"
    assert merge_spec["whenNotMatched"] == "insert"


def test_telemetry_ingest_and_idempotent_risk_aggregation(
    mock_db: Any, settings: GridSettings
) -> None:
    initialize_collections(mock_db, settings)
    end = datetime(2026, 6, 1, 15, 0, tzinfo=timezone.utc)
    start = end - timedelta(minutes=20)

    assets = generate_hierarchical_topology(
        substations_per_zone=1,
        feeders_33kv_per_sub=1,
        feeders_11kv_per_33kv=1,
        transformers_per_11kv=2,
        seed=7,
        as_of=end,
    )
    # 5 assets/zone * 3 zones = 15 assets
    assert len(assets) == 15
    seed_topology(mock_db, assets, settings)

    readings = generate_telemetry_readings(
        assets=assets,
        duration_minutes=20,
        interval_seconds=120,
        end_time=end,
        fault_profile="mixed_stress",
        nominal_frequency_hz=settings.nominal_frequency_hz,
        seed=7,
    )
    ingest_stats = ingest_telemetry_batches(mock_db, readings, batch_size=50, settings=settings)
    assert ingest_stats["inserted_docs"] == 15 * 10

    run1 = run_risk_aggregation(mock_db, start, end, settings=settings, mode="auto")
    assert run1["snapshots_written"] == 15
    assert run1["high_or_critical_count"] >= 3

    risk_coll = get_risk_snapshots_collection(mock_db, settings)
    snapshots_before = {
        doc["asset_id"]: doc["risk_score"]
        for doc in risk_coll.find({}, {"_id": 0})
    }

    run2 = run_risk_aggregation(mock_db, start, end, settings=settings, mode="auto")
    assert run2["snapshots_written"] == 15
    assert risk_coll.count_documents({}) == 15

    snapshots_after = {
        doc["asset_id"]: doc["risk_score"]
        for doc in risk_coll.find({}, {"_id": 0})
    }
    assert snapshots_before == snapshots_after
