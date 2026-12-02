"""Tests for idempotent incident lifecycle and CLI --help / dry-run interfaces."""

from __future__ import annotations

import importlib
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from scripts.seed_topology import generate_hierarchical_topology, seed_topology
from src.alerts.incident_manager import acknowledge_incident, evaluate_incidents
from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.connection import get_incidents_collection
from src.ingest.telemetry_simulator import generate_telemetry_readings, ingest_telemetry_batches
from src.risk.aggregator import run_risk_aggregation


def test_incident_lifecycle_idempotent_ack_and_auto_resolve(
    mock_db: Any, settings: GridSettings
) -> None:
    initialize_collections(mock_db, settings)
    end_t1 = datetime(2026, 6, 1, 15, 0, tzinfo=timezone.utc)
    start_t1 = end_t1 - timedelta(minutes=20)

    assets = generate_hierarchical_topology(
        substations_per_zone=1,
        feeders_33kv_per_sub=1,
        feeders_11kv_per_33kv=1,
        transformers_per_11kv=2,
        seed=11,
        as_of=end_t1,
    )
    seed_topology(mock_db, assets, settings)

    readings_1 = generate_telemetry_readings(
        assets=assets,
        duration_minutes=20,
        interval_seconds=120,
        end_time=end_t1,
        fault_profile="mixed_stress",
        nominal_frequency_hz=settings.nominal_frequency_hz,
        seed=11,
    )
    ingest_telemetry_batches(mock_db, readings_1, batch_size=100, settings=settings)
    run_risk_aggregation(mock_db, start_t1, end_t1, settings=settings, mode="bulk_upsert")

    inc_coll = get_incidents_collection(mock_db, settings)
    eval_1 = evaluate_incidents(mock_db, settings=settings, window_end=end_t1)
    assert eval_1["opened_or_updated"] >= 3
    count_after_1 = inc_coll.count_documents({})
    assert count_after_1 == eval_1["opened_or_updated"]

    eval_2 = evaluate_incidents(mock_db, settings=settings, window_end=end_t1)
    assert inc_coll.count_documents({}) == count_after_1
    assert eval_2["opened_or_updated"] == count_after_1

    first_inc = inc_coll.find_one({}, {"_id": 0})
    assert first_inc is not None
    assert acknowledge_incident(mock_db, first_inc["incident_id"], "operator-alice", settings) is True

    evaluate_incidents(mock_db, settings=settings, window_end=end_t1)
    reloaded = inc_coll.find_one({"incident_id": first_inc["incident_id"]}, {"_id": 0})
    assert reloaded is not None
    assert reloaded["status"] == "ACKNOWLEDGED"
    assert reloaded["acknowledged_by"] == "operator-alice"

    end_t2 = end_t1 + timedelta(minutes=20)
    readings_2 = generate_telemetry_readings(
        assets=assets,
        duration_minutes=20,
        interval_seconds=120,
        end_time=end_t2,
        fault_profile="normal",
        nominal_frequency_hz=settings.nominal_frequency_hz,
        seed=12,
    )
    ingest_telemetry_batches(mock_db, readings_2, batch_size=100, settings=settings)
    run_risk_aggregation(mock_db, end_t1, end_t2, settings=settings, mode="bulk_upsert")

    eval_3 = evaluate_incidents(mock_db, settings=settings, window_end=end_t2)
    assert eval_3["resolved"] == count_after_1
    assert inc_coll.count_documents({"status": "RESOLVED"}) == count_after_1


CLI_MODULES = [
    "src.logging_utils",
    "src.config",
    "src.models",
    "src.db.connection",
    "src.db.collections",
    "src.db.indexes",
    "src.ingest.telemetry_simulator",
    "src.ingest.simulator",
    "src.risk.scoring",
    "src.risk.pipeline_builder",
    "src.risk.risk_runner",
    "src.risk.cascading_risk",
    "src.risk.aggregator",
    "src.risk.pipeline",
    "src.alerts.incident_manager",
    "src.alerts.watcher",
    "src.ui.dashboard",
    "src.ui.app",
    "scripts.seed_topology",
    "scripts.setup_sharding",
    "scripts.run_pipeline",
    "scripts.run_risk_assessment",
    "scripts.benchmark_ingest",
    "scripts.benchmark_queries",
    "scripts.benchmarks.benchmark_ingest_agg",
]


@pytest.mark.parametrize("module_name", CLI_MODULES)
def test_all_modules_support_cli_help(module_name: str, capsys: pytest.CaptureFixture[str]) -> None:
    mod = importlib.import_module(module_name)
    with pytest.raises(SystemExit) as exc:
        mod.main(["--help"])
    assert exc.value.code == 0
    captured = capsys.readouterr()
    assert "usage:" in captured.out.lower()


def test_dry_run_and_inspect_clis(capsys: pytest.CaptureFixture[str]) -> None:
    from scripts import seed_topology as seed_cli
    from src.db import collections as coll_cli
    from src.ingest import telemetry_simulator
    from src.risk import aggregator, scoring
    from src.ui import dashboard

    assert coll_cli.main(["--dry-run"]) == 0
    assert coll_cli.main(["--init", "--list-indexes", "--in-memory"]) == 0
    assert seed_cli.main(["--dry-run"]) == 0
    assert seed_cli.main(["--init-collections", "--verify-idempotency", "--in-memory"]) == 0
    assert telemetry_simulator.main(["--dry-run", "--duration-minutes", "5", "--interval-seconds", "60"]) == 0
    assert scoring.main(["--max-util", "105", "--max-temp", "98"]) == 0
    assert aggregator.main(["--print-pipeline", "--window-minutes", "15"]) == 0
    assert dashboard.main(["--check"]) == 0
    out = capsys.readouterr().out
    assert "grid_telemetry" in out
    assert "$merge" in out
    assert "assets_loaded" in out
