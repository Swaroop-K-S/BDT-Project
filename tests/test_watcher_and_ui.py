"""Tests for Change Stream alert watcher (src/alerts/watcher.py) and Streamlit UI (src/ui/app.py)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest
from bson import Binary
from pymongo.errors import AutoReconnect, OperationFailure

from src.alerts.watcher import (
    ChangeStreamUnsupportedError,
    GridAlertWatcher,
    ResumeTokenStore,
    WatcherBackoff,
    build_change_stream_pipeline,
)
from src.config import GridSettings
from src.db.connection import get_incidents_collection
from src.ui.app import (
    build_demo_control_room_db,
    build_feeder_rollup_df,
    compute_kpis,
    load_asset_timeseries,
    load_control_room_data,
)


class _FakeChangeStream:
    def __init__(self, events: list[dict[str, Any] | Exception], resume_token: dict[str, Any] | None = None) -> None:
        self._events = list(events)
        self.resume_token = resume_token

    def __enter__(self) -> "_FakeChangeStream":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None

    def try_next(self) -> dict[str, Any] | None:
        if not self._events:
            return None
        nxt = self._events.pop(0)
        if isinstance(nxt, Exception):
            raise nxt
        self.resume_token = nxt.get("_id")
        return nxt


class _FakeWatchableCollection:
    def __init__(self, streams: list[Any]) -> None:
        self._streams = list(streams)
        self.watch_calls: list[dict[str, Any]] = []

    def watch(self, pipeline: list[dict[str, Any]], **kwargs: Any) -> Any:
        self.watch_calls.append({"pipeline": pipeline, "kwargs": kwargs})
        nxt = self._streams.pop(0)
        if isinstance(nxt, Exception):
            raise nxt
        return nxt


def _sample_change(asset_id: str, level: str = "CRITICAL", token_hex: str = "aa11") -> dict[str, Any]:
    return {
        "_id": {"_data": Binary(bytes.fromhex(token_hex))},
        "operationType": "replace",
        "fullDocument": {
            "asset_id": asset_id,
            "asset_name": f"Transformer {asset_id}",
            "asset_type": "transformer",
            "feeder_id": "FDR11-RES-01-01-01",
            "substation_id": "SUB-RES-01",
            "zone_type": "residential",
            "risk_level": level,
            "risk_score": 92.4 if level == "CRITICAL" else 71.0,
            "dominant_driver": "breaker_trip",
            "triggered_reasons": ["Breaker trip detected (2 trips)"],
            "recommended_action": "Dispatch field crew for fault patrol.",
            "window_start": datetime(2026, 11, 28, 14, 30, tzinfo=timezone.utc),
            "window_end": datetime(2026, 11, 28, 16, 0, tzinfo=timezone.utc),
        },
    }


def test_change_stream_pipeline_filters_operations_and_risk_levels() -> None:
    pipeline = build_change_stream_pipeline()
    match = pipeline[0]["$match"]
    assert set(match["operationType"]["$in"]) >= {"insert", "update", "replace"}
    assert set(match["fullDocument.risk_level"]["$in"]) == {"HIGH", "CRITICAL"}


def test_resume_token_store_roundtrip_with_bson_binary(tmp_path: Path) -> None:
    store = ResumeTokenStore(tmp_path / "resume.json")
    assert store.load() is None

    # Modern MongoDB hex-string resume token
    hex_token = {"_data": "82674899AB000000012B022C0100296E5A1004"}
    store.save(hex_token, metadata={"collection": "risk_snapshots"})
    assert store.load() == hex_token

    # Legacy BSON Binary resume token (decodes to equivalent bytes via json_util)
    bin_token = {"_data": Binary(b"\x82\x01\x02\xff")}
    store.save(bin_token, metadata={"collection": "risk_snapshots"})
    loaded = store.load()
    assert loaded is not None and bytes(loaded["_data"]) == bytes(bin_token["_data"])

    store.clear()
    assert store.load() is None


def test_watcher_resumes_handles_backoff_and_syncs_incidents(
    mock_db: Any, settings: GridSettings, tmp_path: Path
) -> None:
    event_1 = _sample_change("TX-RES-01-0101-01", "CRITICAL", "0102")
    event_2 = _sample_change("TX-RES-01-0101-02", "HIGH", "0304")
    fake_coll = _FakeWatchableCollection(
        [
            _FakeChangeStream([event_1, AutoReconnect("transient drop")]),
            _FakeChangeStream([event_2]),
        ]
    )
    sleeps: list[float] = []
    alerts: list[dict[str, Any]] = []
    ckpt = tmp_path / "ckpt.json"
    alert_log = tmp_path / "alerts.jsonl"

    watcher = GridAlertWatcher(
        mock_db,
        settings=settings,
        checkpoint_path=ckpt,
        alert_log_path=alert_log,
        backoff=WatcherBackoff(base_delay_s=0.01, max_delay_s=0.1),
        sleep=sleeps.append,
        on_alert=alerts.append,
    )
    watcher._get_watched_collection = lambda: fake_coll  # type: ignore[method-assign]

    stats = watcher.watch(max_events=2)
    assert stats.events_processed == 2
    assert stats.critical_alerts == 1
    assert stats.high_alerts == 1
    assert stats.reconnects == 1
    assert len(sleeps) == 1
    assert len(alerts) == 2

    # Second watch() call must pass the saved resume token from event_1
    assert "resume_after" not in fake_coll.watch_calls[0]["kwargs"]
    assert bytes(fake_coll.watch_calls[1]["kwargs"]["resume_after"]["_data"]) == bytes(
        event_1["_id"]["_data"]
    )
    # Final checkpoint should be event_2's token
    saved_final = ResumeTokenStore(ckpt).load()
    assert saved_final is not None and bytes(saved_final["_data"]) == bytes(event_2["_id"]["_data"])
    # Both alerts persisted to JSONL and synced into grid_incidents
    assert len(alert_log.read_text(encoding="utf-8").strip().splitlines()) == 2
    assert get_incidents_collection(mock_db, settings).count_documents({}) == 2


def test_watcher_resets_expired_token_and_raises_on_standalone(
    mock_db: Any, settings: GridSettings, tmp_path: Path
) -> None:
    ckpt = tmp_path / "stale.json"
    ResumeTokenStore(ckpt).save({"_data": "stale-token"})

    event = _sample_change("TX-RES-01-0101-03", "CRITICAL", "0506")
    fake_coll = _FakeWatchableCollection(
        [
            OperationFailure("ChangeStreamHistoryLost", code=286),
            _FakeChangeStream([event]),
        ]
    )
    watcher = GridAlertWatcher(
        mock_db,
        settings=settings,
        checkpoint_path=ckpt,
        alert_log_path=None,
        sleep=lambda _: None,
    )
    watcher._get_watched_collection = lambda: fake_coll  # type: ignore[method-assign]
    stats = watcher.watch(max_events=1)
    assert stats.stale_token_resets == 1
    assert stats.events_processed == 1
    assert "resume_after" not in fake_coll.watch_calls[1]["kwargs"]

    # Standalone MongoDB error (code 40573) raises clear diagnostic without poll_fallback
    standalone_coll = _FakeWatchableCollection([OperationFailure("not a replica set", code=40573)])
    watcher2 = GridAlertWatcher(
        mock_db,
        settings=settings,
        checkpoint_path=tmp_path / "s2.json",
        alert_log_path=None,
    )
    watcher2._get_watched_collection = lambda: standalone_coll  # type: ignore[method-assign]
    with pytest.raises(ChangeStreamUnsupportedError):
        watcher2.watch(max_events=1, poll_fallback=False)


def test_ui_data_helpers_and_cli_check(
    settings: GridSettings, capsys: pytest.CaptureFixture[str]
) -> None:
    from src.ui import app as ui_app

    demo_db, _ = build_demo_control_room_db(records=1140, settings=settings)
    data = load_control_room_data(demo_db, settings)
    kpis = compute_kpis(data["snapshots_df"], data["incidents_df"])
    assert kpis["total_assets"] == 57
    assert kpis["peak_feeder_load_pct"] > 0.0
    assert kpis["avg_oil_temp_c"] is not None

    rollup = build_feeder_rollup_df(data["snapshots_df"])
    assert not rollup.empty
    assert "triggered_reasons" in rollup.columns
    assert "recommended_action" in rollup.columns

    top_asset = data["snapshots_df"].sort_values("risk_score", ascending=False).iloc[0]["asset_id"]
    ts_df = load_asset_timeseries(demo_db, settings, top_asset)
    assert not ts_df.empty
    assert "active_power_kw" in ts_df.columns

    # Verify CLI --check path builds demo data, KPIs, and rollup cleanly
    assert ui_app.main(["--check"]) == 0
    out = capsys.readouterr().out
    payload = json.loads(out[out.index("{\n") :])
    assert payload["status"] == "ok"
    assert payload["kpis"]["total_assets"] == 57
    assert payload["feeder_rollup_rows"] > 0
