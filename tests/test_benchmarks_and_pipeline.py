"""Tests for end-to-end pipeline orchestrator and Big Data benchmark runner."""

from __future__ import annotations

from typing import Any

from scripts.benchmarks.benchmark_ingest_agg import run_benchmark
from scripts.run_pipeline import run_end_to_end_pipeline
from src.config import GridSettings


def test_end_to_end_pipeline_with_idempotency_verification(
    mock_db: Any, settings: GridSettings
) -> None:
    report = run_end_to_end_pipeline(
        db=mock_db,
        settings=settings,
        substations_per_zone=1,
        duration_minutes=10,
        interval_seconds=60,
        batch_size=100,
        fault_profile="extreme_storm",
        agg_mode="auto",
        seed=99,
        verify_idempotency=True,
    )
    assert report["topology"]["total_assets"] == 57
    assert report["ingestion"]["inserted_docs"] == 57 * 10
    assert report["risk_aggregation"]["snapshots_written"] == 57
    assert report["incidents"]["opened_or_updated"] >= 6
    assert report["idempotency_check"]["passed"] is True


def test_benchmark_runner_metrics(mock_db: Any, settings: GridSettings) -> None:
    report = run_benchmark(
        db=mock_db,
        settings=settings,
        substations_per_zone=1,
        duration_minutes=5,
        interval_seconds=60,
        batch_sizes=[50, 200],
        seed=5,
    )
    assert report["total_assets"] == 57
    assert report["total_telemetry_docs"] == 57 * 5
    assert len(report["ingestion_by_batch_size"]) == 2
    assert report["peak_ingest_docs_per_second"] > 0
    assert report["risk_aggregation"]["snapshots_written"] == 57
    assert report["risk_aggregation"]["idempotent_count_match"] is True
