"""Tests for the $setWindowFields + $lookup + $merge grid risk assessment pipeline."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from scripts.seed_topology import generate_hierarchical_topology, seed_topology
from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.connection import get_incidents_collection, get_risk_snapshots_collection
from src.ingest.simulator import run_simulation_ingest
from src.risk.pipeline_builder import build_risk_pipeline
from src.risk.risk_runner import run_risk_pipeline

EVENING_END = datetime(2026, 11, 28, 16, 0, tzinfo=timezone.utc)


def test_build_risk_pipeline_has_required_mongodb_stages(settings: GridSettings) -> None:
    end = EVENING_END
    start = end - timedelta(minutes=90)
    pipeline = build_risk_pipeline(
        window_start=start,
        window_end=end,
        settings=settings,
        feeder_id="FDR11-RES-01-01-01",
        substation_id="SUB-RES-01",
        rolling_window_minutes=15,
        include_merge=True,
    )

    stage_names = [next(iter(s.keys())) for s in pipeline]
    assert stage_names[0] == "$match"
    assert "$setWindowFields" in stage_names
    assert "$group" in stage_names
    assert "$lookup" in stage_names
    assert stage_names[-1] == "$merge"

    # Verify $match filters
    match = pipeline[0]["$match"]
    assert match["metadata.feeder_id"] == "FDR11-RES-01-01-01"
    assert match["metadata.substation_id"] == "SUB-RES-01"

    # Verify $setWindowFields rolling averages & rate-of-change outputs
    wf = next(s["$setWindowFields"] for s in pipeline if "$setWindowFields" in s)
    assert wf["partitionBy"] == "$metadata.asset_id"
    assert wf["sortBy"] == {"timestamp": 1}
    output = wf["output"]
    for key in (
        "rolling_avg_power_kw",
        "rolling_avg_current_a",
        "rolling_avg_oil_temp_c",
        "power_slope_kw_per_hr",
        "current_slope_a_per_hr",
        "oil_temp_slope_c_per_hr",
        "prev_power_kw",
        "prev_current_a",
        "prev_oil_temp_c",
    ):
        assert key in output

    # Verify $lookup against grid_topology
    lookup = next(s["$lookup"] for s in pipeline if "$lookup" in s)
    assert lookup["from"] == "grid_topology"

    # Verify idempotent $merge keyed on {asset_id, window_end}
    merge = pipeline[-1]["$merge"]
    assert merge["into"] == "risk_snapshots"
    assert merge["on"] == ["asset_id", "window_end"]
    assert merge["whenMatched"] == "replace"
    assert merge["whenNotMatched"] == "insert"


def test_risk_pipeline_scores_heatwave_idempotently_and_upserts_incidents(
    mock_db: Any, settings: GridSettings
) -> None:
    initialize_collections(mock_db, settings)
    assets = generate_hierarchical_topology(seed=42, as_of=EVENING_END)
    seed_topology(mock_db, assets, settings)

    run_simulation_ingest(
        mock_db,
        settings,
        assets,
        records=57 * 90,
        interval_sec=60,
        batch_size=1000,
        scenario="evening_peak_heatwave",
        end_time=EVENING_END,
        seed=42,
    )

    summary_1 = run_risk_pipeline(
        mock_db,
        window_minutes=90,
        as_of="latest",
        rolling_window_minutes=15,
        mode="auto",
        settings=settings,
    )
    assert summary_1["snapshots_written"] == 57
    counts = summary_1["risk_level_counts"]
    assert counts["CRITICAL"] + counts["HIGH"] >= 2
    assert summary_1["incidents"]["upserted_active"] == counts["CRITICAL"] + counts["HIGH"]

    risk_coll = get_risk_snapshots_collection(mock_db, settings)
    inc_coll = get_incidents_collection(mock_db, settings)

    # Validate snapshot schema fields on highest-risk snapshot
    top = risk_coll.find_one({}, {"_id": 0}, sort=[("risk_score", -1)])
    assert top is not None
    for field in (
        "asset_id",
        "window_end",
        "load_utilization_ratio",
        "thermal_stress_index",
        "power_quality_penalty",
        "risk_score",
        "risk_level",
        "triggered_reasons",
        "recommended_action",
        "window_metrics",
    ):
        assert field in top
    assert 0.0 <= top["risk_score"] <= 100.0
    assert top["risk_level"] in {"NORMAL", "WATCH", "HIGH", "CRITICAL"}
    assert isinstance(top["triggered_reasons"], list) and len(top["triggered_reasons"]) >= 1
    assert isinstance(top["recommended_action"], str) and len(top["recommended_action"]) > 10

    # Verify feeder/substation filter works cleanly
    filtered = run_risk_pipeline(
        mock_db,
        window_minutes=90,
        as_of=datetime.fromisoformat(summary_1["window_end"]),
        feeder_id="FDR11-RES-01-01-01",
        mode="auto",
        settings=settings,
    )
    assert filtered["snapshots_written"] == 4  # 1 feeder + 3 transformers

    # Verify idempotent re-run produces zero duplicate snapshots or incidents
    snaps_before = risk_coll.count_documents({})
    incs_before = inc_coll.count_documents({})
    run_risk_pipeline(
        mock_db,
        window_minutes=90,
        as_of=datetime.fromisoformat(summary_1["window_end"]),
        mode="auto",
        settings=settings,
    )
    assert risk_coll.count_documents({}) == snaps_before
    assert inc_coll.count_documents({}) == incs_before


def test_run_pipeline_assess_only_cli_print_pipeline_and_in_memory(
    capsys: pytest.CaptureFixture[str],
) -> None:
    from scripts import run_pipeline

    assert run_pipeline.main(["--print-pipeline", "--window-minutes", "60"]) == 0
    out = capsys.readouterr().out
    parsed = json.loads(out)
    assert any("$setWindowFields" in stage for stage in parsed)
    assert parsed[-1]["$merge"]["on"] == ["asset_id", "window_end"]

    assert (
        run_pipeline.main(
            [
                "--mode",
                "assess-only",
                "--window-minutes",
                "30",
                "--verify-idempotency",
                "--in-memory",
                "--json",
            ]
        )
        == 0
    )
    out2 = capsys.readouterr().out
    payload = json.loads(out2[out2.index("{\n") :])
    assert payload["summary"]["snapshots_written"] == 57
    assert payload["idempotency"]["passed"] is True
