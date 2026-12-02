"""Tests for end-to-end pipeline orchestrator and Big Data benchmark runner."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from scripts.benchmarks.benchmark_ingest_agg import (
    benchmark_before_after_indexes,
    render_benchmark_markdown_report,
    run_benchmark,
    write_benchmark_reports,
)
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


def test_benchmark_scale_tiers_and_report_writers(
    mock_db: Any, settings: GridSettings, tmp_path: Path
) -> None:
    report = run_benchmark(
        db=mock_db,
        settings=settings,
        substations_per_zone=1,
        duration_minutes=5,
        interval_seconds=60,
        batch_sizes=[200],
        record_counts=[570, 1140],
        seed=7,
    )
    assert len(report["scale_tiers"]) == 2
    assert report["scale_tiers"][0]["inserted_docs"] == 570
    assert report["scale_tiers"][1]["inserted_docs"] == 1140
    assert report["total_telemetry_docs"] == 1140

    md_file = tmp_path / "reports" / "benchmark_report.md"
    json_file = tmp_path / "reports" / "benchmark_report.json"
    written = write_benchmark_reports(report, md_path=md_file, json_path=json_file)
    assert Path(written["markdown"]).exists()
    assert Path(written["json"]).exists()

    md_text = md_file.read_text(encoding="utf-8")
    assert "# Grid Risk Engine — Big Data Performance Benchmark Report" in md_text
    assert "## 1. Ingestion Throughput & Storage Footprint Across Record Scales" in md_text
    assert "## 2. Batch-Size Ingestion Throughput Sweep" in md_text
    assert "## 3. Query & Aggregation Benchmarks: Before vs. After Secondary/Compound Indexes" in md_text
    assert "## 4. Risk Aggregation & Idempotent `$merge` Performance" in md_text
    assert "1,140" in md_text

    parsed_json = json.loads(json_file.read_text(encoding="utf-8"))
    assert parsed_json["total_telemetry_docs"] == 1140


def test_before_after_index_benchmark_and_markdown_rendering(settings: GridSettings) -> None:
    """Verify before/after explain('executionStats') capture and Markdown comparison table."""

    class _FakeExplainCollection:
        def __init__(self, name: str) -> None:
            self.name = name
            self.indexes: dict[str, dict[str, Any]] = {"_id_": {"key": [("_id", 1)]}}

        def index_information(self) -> dict[str, dict[str, Any]]:
            return dict(self.indexes)

        def create_index(self, keys: list[tuple[str, Any]], name: str, unique: bool = False) -> str:
            self.indexes[name] = {"key": keys, "unique": unique}
            return name

        def drop_index(self, name: str) -> None:
            self.indexes.pop(name, None)

    class _FakeExplainDB:
        name = "grid_risk_engine_bench"

        def __init__(self) -> None:
            self._colls = {
                "grid_topology": _FakeExplainCollection("grid_topology"),
                "grid_telemetry": _FakeExplainCollection("grid_telemetry"),
                "risk_snapshots": _FakeExplainCollection("risk_snapshots"),
                "grid_incidents": _FakeExplainCollection("grid_incidents"),
                "oncall_contacts": _FakeExplainCollection("oncall_contacts"),
                "grid_control_state": _FakeExplainCollection("grid_control_state"),
            }

        def list_collection_names(self) -> list[str]:
            return list(self._colls.keys())

        def __getitem__(self, key: str) -> _FakeExplainCollection:
            return self._colls.setdefault(key, _FakeExplainCollection(key))

        def command(self, payload: dict[str, Any]) -> dict[str, Any]:
            explain_cmd = payload["explain"]
            coll_name = explain_cmd.get("find") or explain_cmd.get("aggregate")
            has_secondary = len(self._colls[coll_name].indexes) > 1
            if has_secondary:
                return {
                    "executionStats": {
                        "executionTimeMillis": 2,
                        "totalDocsExamined": 25,
                        "totalKeysExamined": 25,
                        "nReturned": 25,
                        "executionStages": {
                            "stage": "FETCH",
                            "inputStage": {"stage": "IXSCAN", "indexName": f"idx_{coll_name}_test"},
                        },
                    }
                }
            return {
                "executionStats": {
                    "executionTimeMillis": 30,
                    "totalDocsExamined": 1000,
                    "totalKeysExamined": 0,
                    "nReturned": 25,
                    "executionStages": {"stage": "COLLSCAN"},
                }
            }

    fake_db = _FakeExplainDB()
    end = datetime(2026, 11, 28, 16, 0, tzinfo=timezone.utc)
    start = end - timedelta(hours=2)

    bench = benchmark_before_after_indexes(
        fake_db,
        settings,
        window_start=start,
        window_end=end,
        sample_asset_id="TX-RES-01-0101-01",
        sample_feeder_id="FDR11-RES-01-01-01",
        iterations=2,
    )
    assert bench["available"] is True
    assert len(bench["comparisons"]) == 5
    for comp in bench["comparisons"]:
        assert comp["before"]["scanType"] == "COLLSCAN"
        assert comp["after"]["scanType"] == "IXSCAN"
        assert comp["docs_examined_reduction_pct"] == 97.5

    # Verify Markdown renders all before/after explain metrics cleanly
    md = render_benchmark_markdown_report(
        {
            "generated_at": end.isoformat(),
            "backend": "mongodb",
            "database": "grid_risk_engine_bench",
            "total_assets": 57,
            "total_telemetry_docs": 100000,
            "window_start": start.isoformat(),
            "window_end": end.isoformat(),
            "ingestion_by_batch_size": [
                {"batch_size": 5000, "inserted_docs": 100000, "elapsed_seconds": 3.5, "docs_per_second": 28571.4}
            ],
            "best_batch_size": 5000,
            "scale_tiers": [],
            "risk_aggregation": {
                "mode": "merge",
                "snapshots_written": 57,
                "first_run_ms": 120.0,
                "idempotent_rerun_ms": 95.0,
                "idempotent_count_match": True,
            },
            "index_benchmarks": bench,
            "storage": {
                "db_stats": {
                    "available": True,
                    "db": "grid_risk_engine_bench",
                    "objects": 100057,
                    "dataSize": 5_000_000,
                    "storageSize": 1_500_000,
                    "indexSize": 800_000,
                    "totalSize": 2_300_000,
                },
                "grid_telemetry": {
                    "available": True,
                    "document_count": 100000,
                    "size": 4_800_000,
                    "storageSize": 1_400_000,
                    "totalIndexSize": 700_000,
                    "totalSize": 2_100_000,
                },
                "risk_snapshots": {
                    "available": True,
                    "document_count": 342,
                    "size": 200_000,
                    "storageSize": 100_000,
                    "totalIndexSize": 100_000,
                    "totalSize": 200_000,
                },
            },
        }
    )
    assert "COLLSCAN" in md and "IXSCAN" in md
    assert "97.5%" in md
    assert "dbStats" in md and "collStats" in md
