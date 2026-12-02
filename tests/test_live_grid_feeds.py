"""Comprehensive unit tests for KptclSldcCollector, OpenMeteoWeatherCollector & LIVE_KPTCL_HYBRID."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from unittest.mock import MagicMock

import pytest
import requests

from scripts.run_realtime import ensure_realtime_bootstrap, run_realtime_cycle, set_control_state
from scripts.seed_topology import seed_topology
from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.connection import get_external_feeds_collection, get_telemetry_collection
from src.ingest import live_grid_feeds
from src.ingest.live_grid_feeds import (
    KPTCL_BESCOM_URL,
    KPTCL_HOME_URL,
    KPTCL_MAXMINVOLT_URL,
    KPTCL_SNAPSHOT_URL,
    KptclSldcCollector,
    OpenMeteoWeatherCollector,
    is_valid_grid_frequency,
    parse_kptcl_bescom_stations_html,
    parse_kptcl_home_html,
    parse_kptcl_maxmin_voltage_html,
    parse_kptcl_snapshot_html,
)
from src.ingest.osm_topology import build_osm_hierarchical_topology, fetch_osm_bengaluru_substations
from src.ui import dashboard


_HOME_HTML = """
<html><body>
  <table>
    <tr><th>Metric</th><th>MW</th></tr>
    <tr><td>State Demand</td><td>12,480.5</td></tr>
    <tr><td>State Generation</td><td>12,210.0</td></tr>
    <tr><td>NCEP Renewables</td><td>3,420.0</td></tr>
    <tr><td>Pavagada Solar</td><td>1,540.0</td></tr>
    <tr><td>BESCOM</td><td>5,120.0</td></tr>
    <tr><td>HESCOM</td><td>2,310.0</td></tr>
    <tr><td>GESCOM</td><td>1,890.0</td></tr>
    <tr><td>CESC</td><td>1,740.0</td></tr>
    <tr><td>MESCOM</td><td>1,420.5</td></tr>
  </table>
</body></html>
"""

_SNAPSHOT_HTML_VALID = """
<html><body>
  <table>
    <tr><td>Grid Frequency</td><td>49.93 Hz</td></tr>
    <tr><td>Schedule Drawal</td><td>12,200.0 MW</td></tr>
    <tr><td>Actual Drawal</td><td>12,480.5 MW</td></tr>
    <tr><td>CGS</td><td>3,650.0 MW</td></tr>
    <tr><td>UI</td><td>280.5 MW</td></tr>
  </table>
</body></html>
"""

_SNAPSHOT_HTML_ZERO_HZ_DROPOUT = """
<html><body>
  <table>
    <tr><td>Grid Frequency</td><td>0.000 Hz</td></tr>
    <tr><td>Schedule Drawal</td><td>12,100.0 MW</td></tr>
    <tr><td>Actual Drawal</td><td>12,350.0 MW</td></tr>
    <tr><td>CGS</td><td>3,500.0 MW</td></tr>
    <tr><td>UI</td><td>250.0 MW</td></tr>
  </table>
</body></html>
"""

_BESCOM_STATIONS_HTML = """
<html><body>
  <table>
    <tr><th>Substation</th><th>Load (MW)</th></tr>
    <tr><td>Peenya 220kV</td><td>342.5</td></tr>
    <tr><td>Hoodi 220kV</td><td>298.0</td></tr>
    <tr><td>NRS Rajajinagar 220kV</td><td>264.2</td></tr>
  </table>
</body></html>
"""

_MAXMIN_VOLT_HTML = """
<html><body>
  <table>
    <tr><th>Substation</th><th>Max kV</th><th>Min kV</th></tr>
    <tr><td>Peenya 220kV</td><td>231.4</td><td>214.2</td></tr>
    <tr><td>Hoodi 220kV</td><td>229.8</td><td>216.5</td></tr>
  </table>
</body></html>
"""


def _resp(*, text: str = "", json_data: Any = None) -> MagicMock:
    r = MagicMock()
    r.status_code = 200
    r.text = text
    r.json.return_value = json_data
    r.raise_for_status.return_value = None
    return r


def test_kptcl_html_parsers_all_four_pages_and_freq_validation() -> None:
    home = parse_kptcl_home_html(_HOME_HTML)
    assert home["state_demand_mw"] == 12480.5
    assert home["state_generation_mw"] == 12210.0
    assert home["ncep_renewables_mw"] == 3420.0
    assert home["pavagada_solar_mw"] == 1540.0
    assert home["bescom_mw"] == 5120.0
    assert home["escoms"] == {
        "BESCOM": 5120.0,
        "HESCOM": 2310.0,
        "GESCOM": 1890.0,
        "CESC": 1740.0,
        "MESCOM": 1420.5,
    }

    snap = parse_kptcl_snapshot_html(_SNAPSHOT_HTML_VALID)
    assert snap["grid_freq_hz"] == 49.93
    assert snap["schedule_mw"] == 12200.0
    assert snap["actual_drawal_mw"] == 12480.5
    assert snap["cgs_mw"] == 3650.0
    assert snap["ui_deviation_mw"] == 280.5
    assert snap["freq_dropout_filtered" if "freq_dropout_filtered" in snap else "freq_dropout_detected"] is False

    dropout = parse_kptcl_snapshot_html(_SNAPSHOT_HTML_ZERO_HZ_DROPOUT)
    assert "grid_freq_hz" not in dropout
    assert dropout["freq_dropout_detected"] is True
    assert dropout["ui_deviation_mw"] == 250.0

    stations = parse_kptcl_bescom_stations_html(_BESCOM_STATIONS_HTML)
    assert stations["Peenya 220kV"] == 342.5
    assert stations["Hoodi 220kV"] == 298.0

    volts = parse_kptcl_maxmin_voltage_html(_MAXMIN_VOLT_HTML)
    assert volts["station_count"] == 2
    assert volts["excursions"][0]["max_kv"] == 231.4

    assert is_valid_grid_frequency(49.95) is True
    assert is_valid_grid_frequency(0.0) is False
    assert is_valid_grid_frequency(46.5) is False
    assert is_valid_grid_frequency(53.5) is False


def test_kptcl_collector_zero_hz_dropout_filtering_and_mongo_cached_fallback(
    mock_db: Any, settings: GridSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    initialize_collections(mock_db, settings)
    snap_html = {"current": _SNAPSHOT_HTML_VALID}

    def _mock_get(url: str, *args: Any, **kwargs: Any) -> MagicMock:
        if url == KPTCL_HOME_URL:
            return _resp(text=_HOME_HTML)
        if url == KPTCL_SNAPSHOT_URL:
            return _resp(text=snap_html["current"])
        if url == KPTCL_BESCOM_URL:
            return _resp(text=_BESCOM_STATIONS_HTML)
        if url == KPTCL_MAXMINVOLT_URL:
            return _resp(text=_MAXMIN_VOLT_HTML)
        raise AssertionError(f"Unexpected URL: {url}")

    monkeypatch.setattr(live_grid_feeds.requests, "get", _mock_get)
    collector = KptclSldcCollector(poll_interval_seconds=60.0)

    t1 = datetime(2026, 12, 3, 11, 0, tzinfo=timezone.utc)
    first = collector.collect(db=mock_db, settings=settings, now=t1, force_refresh=True)
    assert first.status == "LIVE"
    assert first.grid_freq_hz == 49.93
    assert first.bescom_mw == 5120.0
    assert first.ncep_renewables_mw == 3420.0
    assert first.pavagada_solar_mw == 1540.0
    assert first.ui_deviation_mw == 280.5
    assert first.bescom_220kv_stations["Peenya 220kV"] == 342.5
    assert len(first.voltage_excursions) == 2

    # Next poll returns 0.000 Hz dropout -> MUST retain last valid 49.93 Hz!
    snap_html["current"] = _SNAPSHOT_HTML_ZERO_HZ_DROPOUT
    t2 = datetime(2026, 12, 3, 11, 1, tzinfo=timezone.utc)
    second = collector.collect(db=mock_db, settings=settings, now=t2, force_refresh=True)
    assert second.status == "LIVE"
    assert second.grid_freq_hz == 49.93
    assert second.freq_dropout_filtered is True
    assert second.ui_deviation_mw == 250.0

    # Verify provenance history persisted in MongoDB external_grid_feeds
    ext_coll = get_external_feeds_collection(mock_db, settings)
    assert ext_coll.count_documents({"source": "kptcl_sldc", "status": "LIVE"}) == 2

    # Simulate total HTTP timeout -> fresh collector recovers last LIVE reading as CACHED
    monkeypatch.setattr(
        live_grid_feeds.requests,
        "get",
        lambda *a, **kw: (_ for _ in ()).throw(requests.Timeout("SLDC portal timeout")),
    )
    fresh_collector = KptclSldcCollector(poll_interval_seconds=60.0)
    recovered = fresh_collector.collect(
        db=mock_db,
        settings=settings,
        now=datetime(2026, 12, 3, 11, 2, tzinfo=timezone.utc),
    )
    assert recovered.status == "CACHED"
    assert recovered.bescom_mw == 5120.0
    assert recovered.grid_freq_hz == 49.93


def test_open_meteo_collector_ttl_cache_and_mongo_fallback(
    mock_db: Any, settings: GridSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    initialize_collections(mock_db, settings)
    http_calls = {"n": 0}
    payload = [
        {"current": {"temperature_2m": 30.8, "relative_humidity_2m": 51.0, "wind_speed_10m": 12.4}},
        {"current": {"temperature_2m": 29.6, "relative_humidity_2m": 55.0, "wind_speed_10m": 10.1}},
    ]

    def _mock_get(*args: Any, **kwargs: Any) -> MagicMock:
        http_calls["n"] += 1
        return _resp(json_data=payload)

    monkeypatch.setattr(live_grid_feeds.requests, "get", _mock_get)
    w_coll = OpenMeteoWeatherCollector(ttl_seconds=300.0)
    coords = [("SUB-IND-01", 13.0285, 77.5196), ("SUB-COM-01", 12.9352, 77.6245)]

    w1 = w_coll.collect(coords, db=mock_db, settings=settings)
    w2 = w_coll.collect(coords, db=mock_db, settings=settings)
    assert http_calls["n"] == 1
    assert w1["SUB-IND-01"].status == "LIVE"
    assert w1["SUB-IND-01"].temperature_c == 30.8
    assert w2["SUB-COM-01"].wind_speed_kmh == 10.1

    # Fresh collector during HTTP outage falls back to MongoDB external_grid_feeds
    monkeypatch.setattr(
        live_grid_feeds.requests,
        "get",
        lambda *a, **kw: (_ for _ in ()).throw(requests.Timeout("Open-Meteo timeout")),
    )
    w_outage = OpenMeteoWeatherCollector(ttl_seconds=300.0).collect(coords, db=mock_db, settings=settings)
    assert w_outage["SUB-IND-01"].status == "CACHED"
    assert w_outage["SUB-IND-01"].temperature_c == 30.8


def test_live_kptcl_hybrid_cycle_external_context_fault_override_and_dashboard_bar(
    mock_db: Any, settings: GridSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    initialize_collections(mock_db, settings)
    subs, _ = fetch_osm_bengaluru_substations(offline_only=True)
    osm_assets = build_osm_hierarchical_topology(subs, max_substations=3, seed=42)
    seed_topology(mock_db, osm_assets, settings)
    assets = ensure_realtime_bootstrap(mock_db, settings)

    def _mock_get(url: str, *args: Any, **kwargs: Any) -> MagicMock:
        if "open-meteo" in url:
            return _resp(
                json_data=[
                    {"current": {"temperature_2m": 31.2, "relative_humidity_2m": 48.0, "wind_speed_10m": 10.5}},
                    {"current": {"temperature_2m": 30.4, "relative_humidity_2m": 50.0, "wind_speed_10m": 9.8}},
                    {"current": {"temperature_2m": 29.9, "relative_humidity_2m": 53.0, "wind_speed_10m": 11.2}},
                ]
            )
        if url == KPTCL_HOME_URL:
            return _resp(text=_HOME_HTML)
        if url == KPTCL_SNAPSHOT_URL:
            return _resp(text=_SNAPSHOT_HTML_VALID)
        if url == KPTCL_BESCOM_URL:
            return _resp(text=_BESCOM_STATIONS_HTML)
        return _resp(text=_MAXMIN_VOLT_HTML)

    monkeypatch.setattr(live_grid_feeds.requests, "get", _mock_get)
    k_coll = KptclSldcCollector(poll_interval_seconds=60.0)
    w_coll = OpenMeteoWeatherCollector(ttl_seconds=300.0)

    # 1. Normal live_hybrid cycle -> LIVE_KPTCL_HYBRID + external_context attached
    t0 = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)
    c1 = run_realtime_cycle(
        mock_db,
        assets,
        settings=settings,
        tick_time=t0,
        window_minutes=1,
        mode="live_hybrid",
        kptcl_collector=k_coll,
        weather_collector=w_coll,
        offline_only=False,
    )
    assert c1["data_origins"].get("LIVE_KPTCL_HYBRID", 0) == len(assets)
    assert c1["external_feeds"]["state_demand_mw"] == 12480.5
    assert c1["external_feeds"]["bescom_mw"] == 5120.0
    assert c1["external_feeds"]["ncep_renewables_mw"] == 3420.0
    assert c1["external_feeds"]["ui_deviation_mw"] == 280.5
    assert c1["external_feeds"]["feed_status"] == "LIVE"

    doc = get_telemetry_collection(mock_db, settings).find_one({"timestamp": t0}, {"_id": 0})
    assert doc is not None
    assert doc["data_origin"] == "LIVE_KPTCL_HYBRID"
    ext = doc["external_context"]
    assert ext["bescom_mw"] == 5120.0
    assert ext["state_demand_mw"] == 12480.5
    assert ext["grid_freq_hz"] == 49.93
    assert ext["ui_deviation_mw"] == 280.5
    assert ext["ambient_temp_c"] >= 29.0

    # 2. Inject Fault override on top of LIVE_KPTCL_HYBRID -> LIVE_FAULT_INJECTED
    target_feeder = next(a.feeder_id for a in assets if a.asset_type.value == "transformer")
    set_control_state(
        mock_db,
        scenario_mode="overload_fault",
        target_feeder_id=target_feeder,
        updated_by="adms-eval",
        settings=settings,
    )
    t1 = datetime(2026, 12, 3, 12, 1, tzinfo=timezone.utc)
    c2 = run_realtime_cycle(
        mock_db,
        assets,
        settings=settings,
        tick_time=t1,
        window_minutes=1,
        mode="live_hybrid",
        kptcl_collector=k_coll,
        weather_collector=w_coll,
        offline_only=False,
    )
    assert c2["data_origins"].get("LIVE_FAULT_INJECTED", 0) >= 1
    assert c2["data_origins"].get("LIVE_KPTCL_HYBRID", 0) >= 1

    # 3. Dashboard provenance loader surfaces all 7 L1 bar fields cleanly
    prov = dashboard.load_external_provenance(mock_db, settings)
    assert prov["state_demand_mw"] == 12480.5
    assert prov["bescom_mw"] == 5120.0
    assert prov["grid_freq_hz"] == 49.93
    assert prov["ncep_renewables_mw"] == 3420.0
    assert prov["ui_deviation_mw"] == 280.5
    assert prov["avg_ambient_c"] is not None
    assert prov["feed_status"] == "LIVE"
    assert prov["topology_source_label"] == "OSM BENGALURU (KPTCL/BESCOM)"

    # 4. Upstream outage -> CACHED_LIVE_FALLBACK using MongoDB cache
    set_control_state(mock_db, scenario_mode="normal", updated_by="adms-eval", settings=settings)
    monkeypatch.setattr(
        live_grid_feeds.requests,
        "get",
        lambda *a, **kw: (_ for _ in ()).throw(requests.Timeout("Upstream timeout")),
    )
    t2 = datetime(2026, 12, 3, 12, 2, tzinfo=timezone.utc)
    c3 = run_realtime_cycle(
        mock_db,
        assets,
        settings=settings,
        tick_time=t2,
        window_minutes=1,
        mode="live_hybrid",
        kptcl_collector=KptclSldcCollector(),
        weather_collector=OpenMeteoWeatherCollector(),
        offline_only=False,
    )
    assert c3["data_origins"].get("CACHED_LIVE_FALLBACK", 0) == len(assets)
    assert c3["external_feeds"]["feed_status"] == "CACHED"
    assert c3["external_feeds"]["bescom_mw"] == 5120.0
