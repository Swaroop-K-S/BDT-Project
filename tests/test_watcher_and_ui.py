"""Tests for Change Stream alert watcher (src/alerts/watcher.py) and Streamlit UI (src/ui/dashboard.py)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest
from bson import Binary
from pymongo.errors import AutoReconnect, OperationFailure

from src.alerts.incident_manager import acknowledge_incident, process_snapshot_event
from src.alerts.watcher import (
    ChangeStreamUnsupportedError,
    GridAlertWatcher,
    ResumeTokenStore,
    WatcherBackoff,
    build_change_stream_pipeline,
    matches_alert_filter,
)
from src.config import GridSettings
from src.db.connection import get_incidents_collection
from src.ui.dashboard import (
    _load_dashboard_frames,
    build_demo_database,
    build_feeder_rollup_df,
    compute_kpis,
    load_asset_telemetry_df,
)


class _FakeChangeStream:
    def __init__(
        self,
        events: list[dict[str, Any] | Exception],
        resume_token: dict[str, Any] | None = None,
    ) -> None:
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


class _FakeWatchable:
    def __init__(self, streams: list[Any]) -> None:
        self._streams = list(streams)
        self.watch_calls: list[dict[str, Any]] = []

    def watch(self, pipeline: list[dict[str, Any]], **kwargs: Any) -> Any:
        self.watch_calls.append({"pipeline": pipeline, "kwargs": kwargs})
        nxt = self._streams.pop(0)
        if isinstance(nxt, Exception):
            raise nxt
        return nxt


def _sample_change(
    asset_id: str,
    level: str = "CRITICAL",
    token_hex: str = "82674899AB0001",
    *,
    op: str = "replace",
    coll: str = "risk_snapshots",
) -> dict[str, Any]:
    return {
        "_id": {"_data": token_hex},
        "ns": {"db": "grid_risk_engine", "coll": coll},
        "operationType": op,
        "fullDocument": {
            "asset_id": asset_id,
            "asset_name": f"Transformer {asset_id}",
            "asset_type": "transformer",
            "feeder_id": "FDR11-RES-01-01-01",
            "substation_id": "SUB-RES-01",
            "zone_type": "residential",
            "risk_level": level,
            "risk_score": 92.4 if level == "CRITICAL" else (71.0 if level == "HIGH" else 22.0),
            "dominant_driver": "breaker_trip",
            "triggered_reasons": ["Breaker trip detected (2 trips)"],
            "recommended_action": "Dispatch field crew for fault patrol.",
            "window_start": datetime(2026, 11, 28, 14, 30, tzinfo=timezone.utc),
            "window_end": datetime(2026, 11, 28, 16, 0, tzinfo=timezone.utc),
        },
    }


def test_change_stream_pipeline_and_client_filter_rules() -> None:
    single = build_change_stream_pipeline()
    match_single = single[0]["$match"]
    assert set(match_single["operationType"]["$in"]) == {"insert", "update", "replace"}
    or_branches = match_single["$or"]
    assert {"fullDocument.risk_level": {"$in": ["HIGH", "CRITICAL"]}} in or_branches
    assert {"fullDocument.risk_tier": {"$in": ["HIGH", "CRITICAL"]}} in or_branches

    both = build_change_stream_pipeline(collections=("risk_snapshots", "grid_incidents"))
    assert both[0]["$match"]["ns.coll"] == {"$in": ["risk_snapshots", "grid_incidents"]}

    # Verify positive & negative event filtering
    assert matches_alert_filter(_sample_change("TX-1", "CRITICAL", op="insert")) is True
    assert matches_alert_filter(_sample_change("TX-1", "HIGH", op="update")) is True
    assert matches_alert_filter(_sample_change("TX-1", "NORMAL", op="insert")) is False
    assert matches_alert_filter(_sample_change("TX-1", "WATCH", op="update")) is False
    assert matches_alert_filter(_sample_change("TX-1", "CRITICAL", op="delete")) is False
    assert (
        matches_alert_filter(
            _sample_change("TX-1", "CRITICAL", coll="other_coll"),
            collections=("risk_snapshots",),
        )
        is False
    )


def test_resume_token_store_roundtrip_and_reset(tmp_path: Path) -> None:
    store = ResumeTokenStore(tmp_path / ".data" / "change_stream_token.json")
    assert store.load() is None

    hex_token = {"_data": "82674899AB000000012B022C0100296E5A1004"}
    store.save(hex_token, metadata={"collection": "risk_snapshots"})
    assert store.load() == hex_token

    bin_token = {"_data": Binary(b"\x82\x01\x02\xff")}
    store.save(bin_token, metadata={"collection": "risk_snapshots"})
    loaded = store.load()
    assert loaded is not None and bytes(loaded["_data"]) == bytes(bin_token["_data"])

    store.clear()
    assert store.load() is None


def test_watcher_resumes_across_restart_and_routes_through_incident_manager(
    mock_db: Any, settings: GridSettings, tmp_path: Path
) -> None:
    event_low = _sample_change("TX-RES-01-0101-99", "NORMAL", "tok-00", op="insert")
    event_1 = _sample_change("TX-RES-01-0101-01", "CRITICAL", "tok-01", op="insert")
    event_2 = _sample_change("TX-RES-01-0101-02", "HIGH", "tok-02", op="update")
    fake_watchable = _FakeWatchable(
        [
            _FakeChangeStream([event_low, event_1, AutoReconnect("transient drop")]),
            _FakeChangeStream([event_2]),
        ]
    )
    sleeps: list[float] = []
    alerts: list[dict[str, Any]] = []
    ckpt = tmp_path / "change_stream_token.json"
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
    watcher._get_watch_target = lambda: fake_watchable  # type: ignore[method-assign]

    stats = watcher.watch(max_events=2)
    assert stats.events_processed == 2
    assert stats.events_skipped == 1  # NORMAL event filtered out
    assert stats.critical_alerts == 1
    assert stats.high_alerts == 1
    assert stats.incidents_routed == 2
    assert stats.reconnects == 1
    assert len(sleeps) == 1

    # Second watch() call must resume strictly after event_1's token
    assert "resume_after" not in fake_watchable.watch_calls[0]["kwargs"]
    assert fake_watchable.watch_calls[1]["kwargs"]["resume_after"] == event_1["_id"]
    assert ResumeTokenStore(ckpt).load() == event_2["_id"]

    # Alerts persisted and routed through incident_manager into grid_incidents
    assert len(alert_log.read_text(encoding="utf-8").strip().splitlines()) == 2
    inc_coll = get_incidents_collection(mock_db, settings)
    assert inc_coll.count_documents({}) == 2

    # Acknowledge one incident and simulate a restart + re-delivered update:
    # must stay ACKNOWLEDGED with zero duplicate incidents!
    inc_1 = inc_coll.find_one({"asset_id": "TX-RES-01-0101-01"}, {"_id": 0})
    assert inc_1 is not None
    assert acknowledge_incident(mock_db, inc_1["incident_id"], "operator-bob", settings) is True

    restarted_watchable = _FakeWatchable([_FakeChangeStream([event_1])])
    watcher_restarted = GridAlertWatcher(
        mock_db,
        settings=settings,
        checkpoint_path=ckpt,
        alert_log_path=None,
    )
    watcher_restarted._get_watch_target = lambda: restarted_watchable  # type: ignore[method-assign]
    watcher_restarted.watch(max_events=1)

    # Restarted watcher loaded tok-02 from checkpoint
    assert restarted_watchable.watch_calls[0]["kwargs"]["resume_after"] == event_2["_id"]
    # Incident count unchanged and ACKNOWLEDGED preserved by incident_manager
    assert inc_coll.count_documents({}) == 2
    reloaded = inc_coll.find_one({"incident_id": inc_1["incident_id"]}, {"_id": 0})
    assert reloaded is not None and reloaded["status"] == "ACKNOWLEDGED"
    assert reloaded["acknowledged_by"] == "operator-bob"


def test_watcher_both_collections_expired_token_and_standalone_handling(
    mock_db: Any, settings: GridSettings, tmp_path: Path
) -> None:
    ckpt = tmp_path / "stale.json"
    ResumeTokenStore(ckpt).save({"_data": "stale-token"})

    inc_event = _sample_change("TX-RES-01-0101-03", "CRITICAL", "tok-03", coll="grid_incidents")
    fake_db_watchable = _FakeWatchable(
        [
            OperationFailure("ChangeStreamHistoryLost", code=286),
            _FakeChangeStream([inc_event]),
        ]
    )
    watcher = GridAlertWatcher(
        mock_db,
        settings=settings,
        target="both",
        checkpoint_path=ckpt,
        alert_log_path=None,
        sleep=lambda _: None,
    )
    watcher._get_watch_target = lambda: fake_db_watchable  # type: ignore[method-assign]
    stats = watcher.watch(max_events=1)
    assert stats.stale_token_resets == 1
    assert stats.events_processed == 1
    assert stats.incidents_routed == 0  # grid_incidents events do not loop back into incident_manager
    assert "resume_after" not in fake_db_watchable.watch_calls[1]["kwargs"]
    assert fake_db_watchable.watch_calls[0]["pipeline"][0]["$match"]["ns.coll"] == {
        "$in": ["risk_snapshots", "grid_incidents"]
    }

    # Standalone MongoDB error (code 40573) raises clear diagnostic without poll_fallback
    standalone = _FakeWatchable([OperationFailure("not a replica set", code=40573)])
    watcher2 = GridAlertWatcher(
        mock_db,
        settings=settings,
        checkpoint_path=tmp_path / "s2.json",
        alert_log_path=None,
    )
    watcher2._get_watch_target = lambda: standalone  # type: ignore[method-assign]
    with pytest.raises(ChangeStreamUnsupportedError):
        watcher2.watch(max_events=1, poll_fallback=False)


def test_watcher_clean_shutdown_and_incident_manager_event_routing(
    mock_db: Any, settings: GridSettings, tmp_path: Path
) -> None:
    # Verify process_snapshot_event handles HIGH -> NORMAL auto-resolve cleanly
    high_snap = _sample_change("TX-RES-01-0101-05", "HIGH")["fullDocument"]
    out_open = process_snapshot_event(mock_db, high_snap, settings=settings)
    assert out_open["action"] == "opened_or_updated"
    assert get_incidents_collection(mock_db, settings).count_documents({"status": "OPEN"}) == 1

    normal_snap = dict(high_snap, risk_level="NORMAL", risk_score=18.0)
    out_resolved = process_snapshot_event(mock_db, normal_snap, settings=settings)
    assert out_resolved["action"] == "resolved"
    assert get_incidents_collection(mock_db, settings).count_documents({"status": "RESOLVED"}) == 1

    # Verify request_stop() exits watch loop cleanly without raising
    watcher = GridAlertWatcher(
        mock_db,
        settings=settings,
        checkpoint_path=tmp_path / "stop.json",
        alert_log_path=None,
    )
    watcher.request_stop()
    stats = watcher.watch(max_events=5)
    assert stats.events_processed == 0


def test_ui_data_helpers_and_cli_check(
    settings: GridSettings, capsys: pytest.CaptureFixture[str]
) -> None:
    from src.ui import dashboard as ui_dash

    demo_db, _ = build_demo_database(duration_minutes=20, settings=settings)
    data = _load_dashboard_frames(demo_db, settings)
    kpis = compute_kpis(data["risk_df"], data["incidents_df"])
    assert kpis["total_assets"] == 57
    assert kpis["peak_feeder_load_pct"] > 0.0
    assert kpis["avg_oil_temp_c"] is not None

    rollup = build_feeder_rollup_df(data["risk_df"])
    assert not rollup.empty
    assert "triggered_reasons" in rollup.columns
    assert "recommended_action" in rollup.columns

    top_asset = data["risk_df"].sort_values("risk_score", ascending=False).iloc[0]["asset_id"]
    ts_df = load_asset_telemetry_df(demo_db, settings, top_asset)
    assert not ts_df.empty
    assert "load_kw" in ts_df.columns

    assert ui_dash.main(["--check"]) == 0
    out = capsys.readouterr().out
    payload = json.loads(out[out.index("{\n") :])
    assert payload["status"] == "ok"
    assert payload["kpis"]["total_assets"] == 57
    assert payload["feeder_rollup_rows"] > 0


def test_dashboard_cold_start_uri_guard_and_pipeline_trigger(
    mock_db: Any, settings: GridSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    from src.ui import dashboard

    # 1. Cold-start empty DB must not crash and should report setup flags cleanly
    cold = dashboard.get_cold_start_status(mock_db, settings)
    assert cold["is_cold_start"] is True
    assert cold["needs_topology"] is True
    assert cold["needs_telemetry"] is True
    empty_frames = dashboard._load_dashboard_frames(mock_db, settings)
    assert empty_frames["risk_df"].empty
    assert empty_frames["incidents_df"].empty

    # 2. MONGODB_URI guard
    assert dashboard.is_mongodb_uri_configured(settings) is False
    monkeypatch.setenv("MONGODB_URI", "mongodb://localhost:27017/?replicaSet=rs0")
    cfg_with_uri = GridSettings(_env_file=None)
    assert dashboard.is_mongodb_uri_configured(cfg_with_uri) is True

    # 3. Safe pipeline trigger populates cold-start DB without crashing
    outcome = dashboard.trigger_risk_pipeline_safe(
        mock_db, settings, window_minutes=30, fault_profile="mixed_stress"
    )
    assert outcome["ok"] is True
    assert outcome["mode"] == "full_seed_and_assess"

    after = dashboard.get_cold_start_status(mock_db, settings)
    assert after["is_cold_start"] is False
    frames = dashboard._load_dashboard_frames(mock_db, settings)
    assert len(frames["risk_df"]) == 57
    assert "triggered_reasons" in frames["risk_df"].columns
    assert "recommended_action" in frames["risk_df"].columns

    # 4. Telemetry loader normalizes load_kw cleanly across legacy & simulator docs
    sample_asset = frames["risk_df"].iloc[0]["asset_id"]
    tdf = dashboard.load_asset_telemetry_df(mock_db, settings, sample_asset)
    assert not tdf.empty
    assert "load_kw" in tdf.columns and "oil_temp_c" in tdf.columns


def test_scada_ui_bugfixes_connectivity_kpis_lookback_reset_and_stats(
    mock_db: Any, settings: GridSettings
) -> None:
    from datetime import timedelta
    import pandas as pd

    from scripts.seed_topology import generate_hierarchical_topology
    from src.db.connection import get_telemetry_collection
    from src.ui import dashboard

    # Bug 1: Live buttons enabled whenever MongoDB is reachable (even without MONGODB_URI)
    assert dashboard.can_trigger_live_actions("Live MongoDB", live_reachable=True) is True
    assert dashboard.can_trigger_live_actions("Live MongoDB", live_reachable=False) is False
    assert dashboard.can_trigger_live_actions("In-Memory Demo", live_reachable=False) is True

    # Bug 2: Bengaluru substation coordinates spread cleanly across metro bounds
    assets = generate_hierarchical_topology(seed=42)
    lats = [a.location.coordinates[1] for a in assets]
    lons = [a.location.coordinates[0] for a in assets]
    assert min(lats) >= 12.80 and max(lats) <= 13.15
    assert min(lons) >= 77.45 and max(lons) <= 77.75
    assert (max(lats) - min(lats)) >= 0.08
    assert (max(lons) - min(lons)) >= 0.08

    # Bug 3: KPI separation between Critical/High Assets (Latest Window) and Open Incidents
    risk_df = pd.DataFrame(
        [
            {"asset_id": "A1", "risk_level": "CRITICAL", "risk_score": 91.0, "max_utilization_pct": 115.0, "max_oil_temp_c": 96.0},
            {"asset_id": "A2", "risk_level": "NORMAL", "risk_score": 20.0, "max_utilization_pct": 45.0, "max_oil_temp_c": 52.0},
        ]
    )
    inc_df = pd.DataFrame(
        [
            {"incident_id": "I1", "status": "OPEN"},
            {"incident_id": "I2", "status": "ESCALATED"},
            {"incident_id": "I3", "status": "VERIFYING"},
            {"incident_id": "I4", "status": "RESOLVED"},
        ]
    )
    kpis = dashboard.compute_kpis(risk_df, inc_df)
    assert kpis["critical_high_assets"] == 1
    assert kpis["open_incidents"] == 3
    assert kpis["escalated_incidents"] == 1
    assert kpis["verifying_incidents"] == 1

    # Bug 4: Drilldown lookback anchor eliminates multi-day gap artifacts and aligns oil/ambient
    now = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)
    t_coll = get_telemetry_collection(mock_db, settings)
    t_coll.insert_many(
        [
            # Stale reading 3 days ago that MUST be excluded from 60-min lookback
            {
                "timestamp": now - timedelta(days=3),
                "metadata": {"asset_id": "TX-GAP-01", "feeder_id": "F1", "substation_id": "S1", "zone_type": "industrial"},
                "active_power_kw": 900.0,
                "utilization_pct": 90.0,
                "oil_temp_c": 88.0,
                "ambient_temp_c": 34.0,
                "voltage_pu": 0.96,
                "power_factor": 0.89,
            },
            # Two fresh readings inside active lookback window (one missing ambient_temp_c)
            {
                "timestamp": now - timedelta(minutes=10),
                "metadata": {"asset_id": "TX-GAP-01", "feeder_id": "F1", "substation_id": "S1", "zone_type": "industrial"},
                "active_power_kw": 700.0,
                "utilization_pct": 70.0,
                "oil_temp_c": 72.0,
                "voltage_pu": 1.00,
                "power_factor": 0.94,
            },
            {
                "timestamp": now,
                "metadata": {"asset_id": "TX-GAP-01", "feeder_id": "F1", "substation_id": "S1", "zone_type": "industrial"},
                "active_power_kw": 740.0,
                "utilization_pct": 74.0,
                "oil_temp_c": 75.5,
                "ambient_temp_c": 32.0,
                "voltage_pu": 0.99,
                "power_factor": 0.93,
            },
        ]
    )
    tdf = dashboard.load_asset_telemetry_df(mock_db, settings, "TX-GAP-01", lookback_minutes=60)
    assert len(tdf) == 2
    assert tdf["ambient_temp_c"].notna().all()
    assert tdf["power_factor"].notna().all()

    # Bug 5 + ISA-101 Priority Tags + Zero-Emoji Guarantee + Reset + ntfy + collStats
    assert dashboard.format_risk_badge("CRITICAL") == "[P1] CRITICAL"
    assert dashboard.format_risk_badge("HIGH") == "[P2] HIGH"
    assert dashboard.format_risk_badge("WATCH") == "[P3] WATCH"
    assert dashboard.format_risk_badge("NORMAL") == "NORMAL"
    assert dashboard.format_incident_badge("ESCALATED") == "ESCALATED [T2]"
    assert dashboard.format_incident_badge("RESOLVED", auto_verified=True) == "RESOLVED [AUTO]"

    # Strict ISA-101 zero-emoji guarantee across all src/ui/*.py modules
    import re

    ui_dir = Path(dashboard.__file__).resolve().parent
    ui_files = sorted(ui_dir.glob("*.py"))
    assert len(ui_files) >= 5
    for ui_file in ui_files:
        ui_source = ui_file.read_text(encoding="utf-8")
        emoji_matches = re.findall(r"[\U0001F300-\U0001FAFF\u2600-\u27BF]", ui_source)
        assert emoji_matches == [], f"Found forbidden emoji characters in {ui_file.name}: {emoji_matches}"

    assert kpis["max_oil_temp_c"] == 96.0

    reset_res = dashboard.reset_demo_state(mock_db, settings, fault_profile="normal", duration_minutes=15)
    assert reset_res["ok"] is True
    assert reset_res["assets_refreshed"] == 57

    ntfy_res = dashboard.send_test_ntfy_alert(settings, live_push=False)
    assert ntfy_res["delivered"] is True and ntfy_res["dry_run"] is True

    coll_stats = dashboard.get_live_collection_stats(mock_db, settings)
    assert coll_stats["telemetry"]["documents"] > 0
    assert len(coll_stats["collections"]) == 5
    assert "total_active_indexes" in coll_stats
    assert "change_stream_status" in coll_stats

    assert dashboard.load_benchmark_report_markdown() is not None
    bench_json = dashboard.load_benchmark_report_json()
    assert bench_json is not None and len(bench_json["index_benchmarks"]["comparisons"]) >= 4


def test_streamlit_cloud_secrets_sync_and_cached_probe(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    from src.ui import dashboard

    monkeypatch.delenv("GRID_UI_DEMO_ONLY", raising=False)
    fake_st = SimpleNamespace(
        secrets={"GRID_UI_DEMO_ONLY": True, "NESTED": {"ignored": 1}},
        session_state={},
    )
    dashboard._sync_streamlit_secrets_to_env(fake_st)
    assert dashboard.os.environ.get("GRID_UI_DEMO_ONLY") == "True"
    assert "NESTED" not in dashboard.os.environ

    calls = 0

    def _fake_check(cfg: GridSettings) -> dict[str, Any]:
        nonlocal calls
        calls += 1
        assert cfg.mongodb_timeout_ms <= 1000
        raise RuntimeError("localhost unavailable")

    monkeypatch.setattr(dashboard, "check_connection", _fake_check)
    cfg = GridSettings()
    r1, e1 = dashboard._probe_mongodb_cached(fake_st, cfg, force_demo=False)
    r2, e2 = dashboard._probe_mongodb_cached(fake_st, cfg, force_demo=False)
    assert r1 is False and "localhost unavailable" in e1
    assert (r2, e2) == (r1, e1)
    assert calls == 1

    # force_demo bypasses probing completely
    assert dashboard._probe_mongodb_cached(fake_st, cfg, force_demo=True) == (False, "")
    assert calls == 1


def test_real_osm_demo_bootstrap_and_live_feed_sync(settings: GridSettings) -> None:
    from src.ui import dashboard

    demo_db, meta = dashboard.build_demo_database(
        fault_profile="mixed_stress",
        duration_minutes=15,
        settings=settings,
        use_real_osm=True,
        use_live_feeds=False,
    )
    assert meta["live_feed_status"] == "OFFLINE"

    frames = dashboard._load_dashboard_frames(demo_db, settings, zone_type=None)
    risk_df = frames["risk_df"]
    assert len(risk_df) == 60
    assert {"upstream_feeder_id", "voltage_kv", "osm_id", "topology_source"}.issubset(risk_df.columns)
    assert risk_df["osm_id"].notna().all()

    sync_res = dashboard.sync_live_grid_feeds_now(demo_db, settings, offline_only=True)
    assert sync_res["ok"] is True
    assert sync_res["snapshots_written"] == 60

    prov = dashboard.load_external_provenance(demo_db, settings)
    assert prov["topology_source_label"] == "OSM BENGALURU (KPTCL/BESCOM)"
    assert prov["state_demand_mw"] is not None
    assert prov["bescom_mw"] is not None
    assert prov["avg_ambient_c"] is not None
    assert isinstance(prov["escoms"], dict) and "BESCOM" in prov["escoms"]
    assert isinstance(prov["weather_by_substation"], dict) and len(prov["weather_by_substation"]) >= 6
    assert isinstance(prov["substation_names"], dict) and len(prov["substation_names"]) >= 6

    k_coll, w_coll = dashboard.create_live_feed_collectors(offline_only=True)
    assert k_coll.poll_interval_seconds == 60.0
    assert w_coll.ttl_seconds == 900.0

    sync_res_2 = dashboard.sync_live_grid_feeds_now(
        demo_db,
        settings,
        offline_only=True,
        kptcl_collector=k_coll,
        weather_collector=w_coll,
        force_refresh=True,
    )
    assert sync_res_2["ok"] is True
    hist_df = dashboard.load_kptcl_history_df(demo_db, settings)
    assert len(hist_df) >= 2
    assert {"timestamp", "state_demand_mw", "bescom_mw", "grid_freq_hz"}.issubset(hist_df.columns)


def test_bootstrap_live_atlas_and_cascading_risk_ui(mock_db: Any, settings: GridSettings) -> None:
    from src.ui import dashboard

    boot = dashboard.bootstrap_live_atlas_database(
        mock_db,
        settings,
        fault_profile="mixed_stress",
        duration_minutes=15,
        use_real_osm=True,
        use_live_feeds=False,
    )
    assert boot["ok"] is True
    assert boot["assets_seeded"] == 60
    assert boot["snapshots_written"] == 60
    assert boot["elevated_upstream_assets"] >= 1

    frames = dashboard._load_dashboard_frames(mock_db, settings, zone_type=None)
    risk_df = frames["risk_df"]
    assert {"local_risk_score", "cascading_risk_score", "cascading_delta", "cascading_contributors"}.issubset(
        risk_df.columns
    )
    assert (risk_df["cascading_delta"] > 0).any()

    stats = dashboard.get_live_collection_stats(mock_db, settings)
    assert "server_version" in stats
    assert "external_feeds_count" in stats
    assert len(stats["collections"]) == 5




