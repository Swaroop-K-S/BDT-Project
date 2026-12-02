"""Tests for src/db/indexes.py and unified scripts/benchmarks/benchmark_ingest_agg.py."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from scripts.benchmarks.benchmark_ingest_agg import (
    build_query_workloads,
    extract_explain_stats,
    render_benchmark_markdown_report,
    render_console_comparison_table,
)
from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.indexes import create_indexes, drop_custom_indexes, get_index_definitions, list_indexes


def test_index_lifecycle_create_list_drop_restore(mock_db: Any, settings: GridSettings) -> None:
    initialize_collections(mock_db, settings)
    defs = get_index_definitions(settings)
    assert "idx_telemetry_feeder_ts" in {i["name"] for i in defs["grid_telemetry"]}
    assert "idx_risk_level_window_score" in {i["name"] for i in defs["risk_snapshots"]}
    assert "idx_incidents_level_window_score" in {i["name"] for i in defs["grid_incidents"]}

    created = create_indexes(mock_db, settings)
    assert "idx_risk_level_window_score" in created["risk_snapshots"]

    listed = list_indexes(mock_db, settings)
    assert any(i["name"] == "idx_risk_level_window_score" for i in listed["risk_snapshots"])

    dropped = drop_custom_indexes(
        mock_db,
        settings,
        collections=["grid_telemetry", "risk_snapshots", "grid_incidents"],
    )
    assert "idx_risk_level_window_score" in dropped["risk_snapshots"]
    # _id_ must always remain intact
    remaining = list_indexes(mock_db, settings, collections=["risk_snapshots"])
    assert [i["name"] for i in remaining["risk_snapshots"]] == ["_id_"]

    # Re-create idempotently
    restored = create_indexes(mock_db, settings, collections=["risk_snapshots"])
    assert "idx_risk_level_window_score" in restored["risk_snapshots"]


def test_extract_explain_stats_handles_find_and_timeseries_aggregate() -> None:
    find_explain = {
        "executionStats": {
            "executionTimeMillis": 4,
            "totalDocsExamined": 12,
            "totalKeysExamined": 12,
            "nReturned": 12,
            "executionStages": {
                "stage": "FETCH",
                "inputStage": {
                    "stage": "IXSCAN",
                    "indexName": "idx_risk_level_window_score",
                },
            },
        }
    }
    res_find = extract_explain_stats(find_explain, wall_ms=5.2)
    assert res_find["scanType"] == "IXSCAN"
    assert res_find["indexNames"] == ["idx_risk_level_window_score"]
    assert res_find["totalDocsExamined"] == 12
    assert res_find["nReturned"] == 12

    ts_agg_explain = {
        "stages": [
            {
                "$cursor": {
                    "executionStats": {
                        "executionTimeMillis": 19,
                        "totalDocsExamined": 150,
                        "totalKeysExamined": 0,
                        "nReturned": 150,
                        "executionStages": {"stage": "COLLSCAN"},
                    }
                }
            },
            {"$_internalUnpackBucket": {}, "nReturned": 5000, "executionTimeMillisEstimate": 22},
            {"$group": {}, "nReturned": 4, "executionTimeMillisEstimate": 25},
        ]
    }
    res_agg = extract_explain_stats(ts_agg_explain, wall_ms=26.1)
    assert res_agg["scanType"] == "COLLSCAN"
    assert res_agg["totalDocsExamined"] == 150
    assert res_agg["nReturned"] == 4
    assert res_agg["executionTimeMillis"] == 25.0


def test_build_workloads_and_report_renderers(settings: GridSettings) -> None:
    anchor = datetime(2026, 11, 28, 16, 0, tzinfo=timezone.utc)
    workloads = build_query_workloads(
        settings,
        anchor_time=anchor,
        feeder_id="FDR11-RES-01-01-01",
        substation_id="SUB-RES-01",
    )
    assert len(workloads) == 6
    ids = {w["id"] for w in workloads}
    assert "W1_feeder_24h_lookup" in ids
    assert "W3_feeder_peak_load_agg" in ids
    assert "W5_critical_snapshots_2h" in ids

    comparisons = [
        {
            "id": "W5_critical_snapshots_2h",
            "title": "CRITICAL risk_snapshots in last 2h sorted by risk_score",
            "collection": "risk_snapshots",
            "kind": "find",
            "before": {
                "executionTimeMillis": 4.0,
                "wallTimeMillis": 5.0,
                "totalDocsExamined": 684,
                "totalKeysExamined": 0,
                "nReturned": 12,
                "scanType": "COLLSCAN",
                "stages": ["SORT", "COLLSCAN"],
                "indexNames": [],
            },
            "after": {
                "executionTimeMillis": 0.5,
                "wallTimeMillis": 1.0,
                "totalDocsExamined": 12,
                "totalKeysExamined": 12,
                "nReturned": 12,
                "scanType": "IXSCAN",
                "stages": ["FETCH", "IXSCAN"],
                "indexNames": ["idx_risk_level_window_score"],
            },
            "docs_examined_reduction_pct": 98.2,
            "wall_speedup_x": 5.0,
        }
    ]
    sample_report = {
        "generated_at": anchor.isoformat(),
        "backend": "mongodb",
        "database": settings.mongodb_db,
        "total_assets": 57,
        "total_telemetry_docs": 82080,
        "window_start": anchor.isoformat(),
        "window_end": anchor.isoformat(),
        "ingestion_by_batch_size": [],
        "best_batch_size": 5000,
        "scale_tiers": [],
        "risk_aggregation": {
            "mode": "merge",
            "snapshots_written": 57,
            "first_run_ms": 100.0,
            "idempotent_rerun_ms": 95.0,
            "idempotent_count_match": True,
        },
        "index_benchmarks": {"available": True, "iterations": 3, "comparisons": comparisons},
        "storage": {},
    }
    table = render_console_comparison_table(comparisons)
    md = render_benchmark_markdown_report(sample_report)
    assert "COLLSCAN" in table and "IXSCAN" in table
    assert "idx_risk_level_window_score" in md
    assert "98.2%" in md
