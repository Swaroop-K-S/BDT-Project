"""Tests for the high-volume telemetry simulator, fault-tolerant loader, and ingestion benchmark."""

from __future__ import annotations

import json
import math
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from pymongo.errors import AutoReconnect, BulkWriteError, OperationFailure

from scripts.seed_topology import generate_hierarchical_topology
from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.connection import get_telemetry_collection
from src.ingest.simulator import (
    BulkTelemetryLoader,
    GridTelemetrySimulator,
    IngestionAbortedError,
    RetryPolicy,
    resolve_simulation_window,
    run_simulation_ingest,
    validate_records,
)
from src.models import EventFlag, GridTelemetryRecord
from src.risk.aggregator import run_risk_aggregation

# 21:30 IST on 2026-11-28 -> a 2h window covers the heatwave evening peak.
EVENING_END = datetime(2026, 11, 28, 16, 0, tzinfo=timezone.utc)
REQUIRED_FIELDS = {
    "timestamp",
    "metadata",
    "voltage_v",
    "current_a",
    "active_power_kw",
    "reactive_power_kvar",
    "power_factor",
    "oil_temp_c",
    "ambient_temp_c",
    "tap_position",
    "event_flag",
}


@pytest.fixture(scope="module")
def assets() -> list[Any]:
    return generate_hierarchical_topology(seed=42)


def _generate(assets: list[Any], scenario: str, steps: int, end: datetime = EVENING_END, seed: int = 7) -> tuple[GridTelemetrySimulator, list[dict[str, Any]]]:
    sim = GridTelemetrySimulator(assets, scenario=scenario, interval_sec=60, seed=seed)
    start = end - timedelta(minutes=steps)
    return sim, list(sim.iter_records(start, steps))


# ---------------------------------------------------------------- window & generator


def test_resolve_window_records_and_days() -> None:
    end = datetime(2026, 11, 28, 16, 0, 30, tzinfo=timezone.utc)
    w = resolve_simulation_window(n_assets=57, records=5000, days=7, interval_sec=60, end_time=end)
    assert w.steps == math.ceil(5000 / 57) == 88
    assert w.records == 5000
    assert w.end == datetime(2026, 11, 28, 16, 0, tzinfo=timezone.utc)  # aligned to interval
    assert w.start == w.end - timedelta(minutes=88)

    w_days = resolve_simulation_window(n_assets=57, records=None, days=1, interval_sec=300, end_time=end)
    assert w_days.steps == 288
    assert w_days.records == 288 * 57

    with pytest.raises(ValueError):
        resolve_simulation_window(n_assets=57, records=0, days=1, interval_sec=60)


def test_generator_schema_physics_and_determinism(assets: list[Any]) -> None:
    sim = GridTelemetrySimulator(assets, scenario="baseline", seed=11)
    window = resolve_simulation_window(n_assets=sim.asset_count, records=1000, days=1, interval_sec=60, end_time=EVENING_END)
    docs = list(sim.iter_records(window.start, window.steps, max_records=window.records))
    assert len(docs) == 1000
    assert sim.records_emitted == 1000
    assert sum(sim.event_counts.values()) == 1000

    for doc in docs:
        assert REQUIRED_FIELDS <= doc.keys()
        GridTelemetryRecord.model_validate({k: v for k, v in doc.items() if k != "_id"})
        assert doc["event_flag"] in {e.value for e in EventFlag}
        if doc["breaker_status"] == "CLOSED":
            s_power = math.hypot(doc["active_power_kw"], doc["reactive_power_kvar"])
            s_vi = math.sqrt(3) * doc["voltage_v"] * doc["current_a"] / 1000.0
            assert s_vi == pytest.approx(s_power, rel=0.01)
            assert 0.70 <= doc["power_factor"] <= 0.99
            assert doc["power_factor"] == pytest.approx(doc["active_power_kw"] / s_power, abs=0.002)
        if doc["metadata"]["asset_id"].startswith("FDR"):
            assert doc["oil_temp_c"] is None and doc["tap_position"] is None
        else:
            assert doc["oil_temp_c"] is not None and doc["tap_position"] is not None

    # Same seed -> identical telemetry (ignoring generated ObjectIds).
    sim2 = GridTelemetrySimulator(assets, scenario="baseline", seed=11)
    docs2 = list(sim2.iter_records(window.start, window.steps, max_records=window.records))
    strip = lambda d: {k: v for k, v in d.items() if k != "_id"}  # noqa: E731
    assert [strip(d) for d in docs] == [strip(d) for d in docs2]


def test_feeder_rollup_exceeds_downstream_transformers(assets: list[Any]) -> None:
    _, docs = _generate(assets, "baseline", steps=3)
    last_ts = max(d["timestamp"] for d in docs)
    at_ts = [d for d in docs if d["timestamp"] == last_ts]
    tx_kw: dict[str, float] = defaultdict(float)
    for d in at_ts:
        if d["metadata"]["asset_id"].startswith("TX-"):
            tx_kw[d["metadata"]["feeder_id"]] += d["active_power_kw"]
    feeders = {d["metadata"]["asset_id"]: d for d in at_ts if d["metadata"]["asset_id"].startswith("FDR11")}
    assert tx_kw and feeders
    for feeder_id, kw in tx_kw.items():
        assert feeders[feeder_id]["active_power_kw"] > kw  # includes unmetered base load


def test_heatwave_scenario_causes_cascading_stress(assets: list[Any]) -> None:
    sim, docs = _generate(assets, "evening_peak_heatwave", steps=120)
    base_sim, base_docs = _generate(assets, "baseline", steps=120)

    stressed = sim.stressed_feeder_ids
    assert len(stressed) == 2
    assert all(fid.startswith("FDR11-RES") for fid in stressed)  # residential preferred

    trips = [d for d in docs if d["event_flag"] == "BREAKER_TRIP"]
    assert trips, "heatwave evening peak should trip overloaded transformers"
    assert all(d["metadata"]["feeder_id"] in stressed for d in trips)
    tripped_assets = {d["metadata"]["asset_id"] for d in trips}
    assert len(tripped_assets) >= 2  # load transfer cascades to sibling transformers

    assert base_sim.event_counts["BREAKER_TRIP"] == 0
    hottest = lambda rows: max(d["oil_temp_c"] for d in rows if d["oil_temp_c"] is not None)  # noqa: E731
    assert hottest(docs) > hottest(base_docs) + 10.0
    max_amb = max(d["ambient_temp_c"] for d in docs)
    assert max_amb > max(d["ambient_temp_c"] for d in base_docs) + 8.0
    freqs = [d["frequency_hz"] for d in docs if d["frequency_hz"] is not None]
    assert min(freqs) < 49.95  # evening peak frequency dip


def test_validate_records_rejects_invalid_documents() -> None:
    bad = {"timestamp": datetime.now(timezone.utc), "metadata": {}, "event_flag": "NOPE"}
    with pytest.raises(Exception):
        list(validate_records([bad], sample_size=1))


# ---------------------------------------------------------------- loader fault tolerance


class FakeCollection:
    """Collection double that replays a script of outcomes for successive bulk_write calls."""

    def __init__(self, script: list[Any]) -> None:
        self.script = list(script)
        self.calls: list[list[Any]] = []
        self.stored: dict[Any, dict[str, Any]] = {}

    def bulk_write(self, ops: list[Any], ordered: bool = True) -> Any:
        assert ordered is False
        docs = [op._doc for op in ops]
        self.calls.append([d["_id"] for d in docs])
        action = self.script.pop(0) if self.script else "ok"
        if action == "ok":
            for d in docs:
                self.stored[d["_id"]] = d
            return SimpleNamespace(inserted_count=len(docs))
        if callable(action):
            return action(docs, self)
        raise action


def _docs(n: int) -> list[dict[str, Any]]:
    from bson import ObjectId

    return [{"_id": ObjectId(), "value": i} for i in range(n)]


def _loader(coll: FakeCollection, **kw: Any) -> tuple[BulkTelemetryLoader, list[float]]:
    sleeps: list[float] = []
    kw.setdefault("retry_policy", RetryPolicy(max_retries=3, base_delay_s=0.01))
    return BulkTelemetryLoader(coll, sleep=sleeps.append, **kw), sleeps  # type: ignore[arg-type]


def test_loader_retries_transient_connection_error() -> None:
    coll = FakeCollection([AutoReconnect("connection reset"), "ok"])
    loader, sleeps = _loader(coll)
    docs = _docs(10)
    inserted, failed = loader.write_batch(docs)
    assert (inserted, failed) == (10, 0)
    assert len(sleeps) == 1
    assert coll.calls[0] == coll.calls[1]  # identical _ids resent
    assert loader.stats.ambiguous_retries == 1 and loader.stats.retried_batches == 1


def test_loader_partial_failure_retries_only_retryable(tmp_path: Path) -> None:
    def partial(docs: list[dict[str, Any]], coll: FakeCollection) -> Any:
        for i, d in enumerate(docs):
            if i not in (1, 3):
                coll.stored[d["_id"]] = d
        raise BulkWriteError(
            {
                "nInserted": len(docs) - 2,
                "writeErrors": [
                    {"index": 1, "code": 91, "errmsg": "shutdown in progress"},
                    {"index": 3, "code": 121, "errmsg": "document failed validation"},
                ],
                "writeConcernErrors": [],
            }
        )

    dead = tmp_path / "dead.jsonl"
    coll = FakeCollection([partial, "ok"])
    loader, _ = _loader(coll, dead_letter_path=dead)
    docs = _docs(6)
    inserted, failed = loader.write_batch(docs)
    loader.close()
    assert (inserted, failed) == (5, 1)
    assert coll.calls[1] == [docs[1]["_id"]]  # only the retryable doc was resent
    lines = dead.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 1 and json.loads(lines[0])["code"] == 121


def test_loader_duplicate_key_after_ambiguous_retry_counts_as_inserted() -> None:
    def dup_first(docs: list[dict[str, Any]], coll: FakeCollection) -> Any:
        raise BulkWriteError(
            {"nInserted": len(docs) - 1, "writeErrors": [{"index": 0, "code": 11000, "errmsg": "dup"}]}
        )

    coll = FakeCollection([AutoReconnect("lost ack"), dup_first])
    loader, _ = _loader(coll)
    inserted, failed = loader.write_batch(_docs(4))
    assert (inserted, failed) == (4, 0)
    assert loader.stats.duplicate_acknowledged == 1


def test_loader_non_retryable_and_exhausted_retries_do_not_raise() -> None:
    coll = FakeCollection([OperationFailure("not authorized", code=13)])
    loader, sleeps = _loader(coll)
    assert loader.write_batch(_docs(3)) == (0, 3)
    assert sleeps == []

    coll2 = FakeCollection([AutoReconnect("down")] * 10)
    loader2, sleeps2 = _loader(coll2, retry_policy=RetryPolicy(max_retries=2, base_delay_s=0.01))
    assert loader2.write_batch(_docs(3)) == (0, 3)
    assert len(sleeps2) == 2 and len(coll2.calls) == 3


def test_loader_aborts_after_consecutive_failed_batches() -> None:
    coll = FakeCollection([AutoReconnect("down")] * 100)
    loader, _ = _loader(coll, batch_size=2, max_consecutive_failed_batches=2, retry_policy=RetryPolicy(max_retries=0))
    with pytest.raises(IngestionAbortedError):
        loader.ingest(_docs(10))
    assert loader.stats.batches == 2


# ---------------------------------------------------------------- end-to-end (mongomock)


def test_run_simulation_ingest_and_risk_engine_compatibility(mock_db: Any, settings: GridSettings, assets: list[Any]) -> None:
    initialize_collections(mock_db, settings)
    run = run_simulation_ingest(
        mock_db,
        settings,
        assets,
        records=57 * 30,
        interval_sec=60,
        batch_size=400,
        scenario="evening_peak_heatwave",
        end_time=EVENING_END,
    )
    assert run.stats.inserted == 57 * 30 and run.stats.failed == 0
    assert run.stats.batches == math.ceil(57 * 30 / 400)
    assert get_telemetry_collection(mock_db, settings).count_documents({}) == 57 * 30

    summary = run_risk_aggregation(mock_db, run.window.start, run.window.end, settings=settings, mode="bulk_upsert")
    assert summary["snapshots_written"] == 57


def test_benchmark_cli_in_memory(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    from scripts.benchmarks import benchmark_ingest_agg

    md_path = tmp_path / "benchmark_report.md"
    code = benchmark_ingest_agg.main(
        [
            "--duration-minutes",
            "5",
            "--interval-seconds",
            "60",
            "--batch-sizes",
            "200",
            "--record-counts",
            "570",
            "--skip-index-benchmark",
            "--output-md",
            str(md_path),
            "--in-memory",
        ]
    )
    out = capsys.readouterr().out
    report = json.loads(out[out.index("{\n") :])
    assert code == 0
    assert report["total_telemetry_docs"] == 570
    assert report["peak_ingest_docs_per_second"] > 0
    assert md_path.exists()
