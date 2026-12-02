"""Offline-safe unit tests for Bengaluru Hybrid Digital Twin (OSM, Open-Meteo, KPTCL SLDC, IEEE C57.91)."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
import requests

from scripts.run_realtime import ensure_realtime_bootstrap, run_realtime_cycle, set_control_state
from scripts.seed_topology import main as seed_topology_main
from scripts.seed_topology import seed_topology
from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.connection import get_external_feeds_collection, get_telemetry_collection
from src.ingest import live_feeds, osm_topology
from src.ingest.live_feeds import (
    KptclSldcClient,
    OpenMeteoWeatherClient,
    SLDC_FEED_ID,
    WEATHER_FEED_ID,
    parse_kptcl_sldc_html,
)
from src.ingest.osm_topology import (
    BENGALURU_BBOX,
    build_osm_hierarchical_topology,
    fetch_osm_bengaluru_substations,
    parse_voltage_kv,
)
from src.ingest.simulator import compute_ieee_c5791_top_oil_temp
from src.ui import dashboard


def _mock_response(*, json_data: Any = None, text: str = "", status_code: int = 200) -> MagicMock:
    resp = MagicMock()
    resp.status_code = status_code
    resp.text = text
    resp.json.return_value = json_data
    resp.raise_for_status.return_value = None
    return resp


def test_osm_overpass_fetch_cache_and_offline_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    overpass_payload = {
        "elements": [
            {
                "type": "way",
                "id": 1001,
                "center": {"lat": 13.0285, "lon": 77.5196},
                "tags": {
                    "power": "substation",
                    "name": "Peenya 220/66kV Receiving Station",
                    "operator": "KPTCL",
                    "voltage": "220000;66000",
                },
            },
            {
                "type": "node",
                "id": 2002,
                "lat": 12.9352,
                "lon": 77.6245,
                "tags": {
                    "power": "substation",
                    "name": "Koramangala 66/11kV BESCOM Station",
                    "operator": "BESCOM",
                    "voltage": "66000;11000",
                },
            },
            {
                "type": "way",
                "id": 3003,
                "center": {"lat": 12.9299, "lon": 77.5824},
                "tags": {
                    "power": "substation",
                    "name": "Jayanagar 110/66kV Substation",
                    "operator": "KPTCL",
                    "voltage": "110000",
                },
            },
        ]
    }
    cache_file = tmp_path / "bengaluru_osm_substations.json"
    monkeypatch.setattr(
        osm_topology.requests,
        "post",
        lambda *args, **kwargs: _mock_response(json_data=overpass_payload),
    )

    subs, source = fetch_osm_bengaluru_substations(cache_path=cache_file)
    assert source == "osm_overpass_live"
    assert len(subs) == 3
    assert cache_file.exists()
    assert parse_voltage_kv("220000;66000") == 220.0
    assert parse_voltage_kv("66kV") == 66.0

    # Verify live coordinates & KPTCL/BESCOM extraction
    by_name = {s["name"]: s for s in subs}
    assert by_name["Peenya 220/66kV Receiving Station"]["operator"] == "KPTCL"
    assert by_name["Peenya 220/66kV Receiving Station"]["voltage_kv"] == 220.0
    assert by_name["Koramangala 66/11kV BESCOM Station"]["operator"] == "BESCOM"
    assert by_name["Jayanagar 110/66kV Substation"]["voltage_kv"] == 110.0

    # Timeout / offline fallback reads cleanly from cached JSON file
    def _raise_timeout(*args: Any, **kwargs: Any) -> Any:
        raise requests.Timeout("Overpass timed out")

    monkeypatch.setattr(osm_topology.requests, "post", _raise_timeout)
    cached_subs, cached_src = fetch_osm_bengaluru_substations(cache_path=cache_file)
    assert cached_src == "osm_bengaluru_cached"
    assert len(cached_subs) == 3

    # Build hierarchical assets anchored to real OSM Bengaluru coordinates
    assets = build_osm_hierarchical_topology(cached_subs, max_substations=3, seed=42)
    assert len(assets) > 15
    assert all(a.topology_source == "osm_bengaluru" for a in assets)
    for a in assets:
        lon, lat = a.location.coordinates
        assert BENGALURU_BBOX[0] - 0.05 <= lat <= BENGALURU_BBOX[2] + 0.05
        assert BENGALURU_BBOX[1] - 0.05 <= lon <= BENGALURU_BBOX[3] + 0.05

    # CLI `--real-osm --offline-only --in-memory` works cleanly end-to-end
    rc = seed_topology_main(
        [
            "--real-osm",
            "--offline-only",
            "--osm-cache-path",
            str(cache_file),
            "--max-substations",
            "3",
            "--init-collections",
            "--verify-idempotency",
            "--in-memory",
        ]
    )
    assert rc == 0


def test_open_meteo_batch_fetch_ttl_cache_and_fallback(
    mock_db: Any, settings: GridSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    initialize_collections(mock_db, settings)
    calls = {"count": 0}
    batch_payload = [
        {"current": {"temperature_2m": 31.4, "relative_humidity_2m": 48.0, "wind_speed_10m": 11.2}},
        {"current": {"temperature_2m": 30.1, "relative_humidity_2m": 52.0, "wind_speed_10m": 9.8}},
    ]

    def _fake_get(*args: Any, **kwargs: Any) -> MagicMock:
        calls["count"] += 1
        return _mock_response(json_data=batch_payload)

    monkeypatch.setattr(live_feeds.requests, "get", _fake_get)
    client = OpenMeteoWeatherClient(ttl_seconds=300.0)
    coords = [("SUB-IND-01", 13.0285, 77.5196), ("SUB-COM-01", 12.9352, 77.6245)]

    first = client.fetch_for_substations(coords, db=mock_db, settings=settings)
    second = client.fetch_for_substations(coords, db=mock_db, settings=settings)

    assert calls["count"] == 1  # Served second call from 5-min TTL cache
    assert first["SUB-IND-01"].temperature_c == 31.4
    assert first["SUB-IND-01"].wind_speed_kmh == 11.2
    assert first["SUB-IND-01"].source == "open-meteo"
    assert second["SUB-COM-01"].temperature_c == 30.1

    # Persisted into MongoDB external_grid_feeds
    saved = get_external_feeds_collection(mock_db, settings).find_one({"feed_id": WEATHER_FEED_ID}, {"_id": 0})
    assert saved is not None and saved["provider"] == "open-meteo"

    # Fresh client encountering HTTP timeout recovers from MongoDB cache
    def _raise_err(*args: Any, **kwargs: Any) -> Any:
        raise requests.ConnectionError("No internet")

    monkeypatch.setattr(live_feeds.requests, "get", _raise_err)
    cold_client = OpenMeteoWeatherClient(ttl_seconds=300.0)
    recovered = cold_client.fetch_for_substations(coords, db=mock_db, settings=settings)
    assert recovered["SUB-IND-01"].source == "open-meteo-cached"
    assert recovered["SUB-IND-01"].temperature_c == 31.4

    # Without MongoDB cache, degrades cleanly to synthetic_fallback
    fallback = cold_client.fetch_for_substations(coords, db=None, settings=settings)
    assert fallback["SUB-IND-01"].source == "synthetic_fallback"


def test_kptcl_sldc_html_parse_fallback_and_mongo_cache(
    mock_db: Any, settings: GridSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    initialize_collections(mock_db, settings)
    sample_html = """
    <html><body>
      <table>
        <tr><th>Parameter</th><th>Value</th></tr>
        <tr><td>Karnataka State Demand</td><td>11,842.5 MW</td></tr>
        <tr><td>BESCOM</td><td>4,812.0 MW</td></tr>
        <tr><td>Total Generation</td><td>11,610.0 MW</td></tr>
        <tr><td>Grid Frequency</td><td>49.94 Hz</td></tr>
      </table>
    </body></html>
    """
    parsed = parse_kptcl_sldc_html(sample_html)
    assert parsed["karnataka_demand_mw"] == 11842.5
    assert parsed["bescom_mw"] == 4812.0
    assert parsed["generation_mw"] == 11610.0
    assert parsed["grid_freq_hz"] == 49.94

    # Simulate primary Snapshot.aspx failing -> fallback URL succeeds
    seen_urls: list[str] = []

    def _fake_get(url: str, *args: Any, **kwargs: Any) -> MagicMock:
        seen_urls.append(url)
        if "Snapshot.aspx" in url:
            raise requests.Timeout("Snapshot.aspx timed out")
        return _mock_response(text=sample_html)

    monkeypatch.setattr(live_feeds.requests, "get", _fake_get)
    client = KptclSldcClient(ttl_seconds=60.0)
    snap = client.fetch_latest(db=mock_db, settings=settings)
    assert len(seen_urls) == 2
    assert snap.source == "kptcl_sldc_live"
    assert snap.bescom_mw == 4812.0
    assert snap.grid_freq_hz == 49.94

    # Verify cached in MongoDB external_grid_feeds
    stored = get_external_feeds_collection(mock_db, settings).find_one({"feed_id": SLDC_FEED_ID}, {"_id": 0})
    assert stored is not None and stored["bescom_mw"] == 4812.0

    # Simulate total KPTCL outage -> new client recovers last valid snapshot from MongoDB
    monkeypatch.setattr(
        live_feeds.requests,
        "get",
        lambda *a, **kw: (_ for _ in ()).throw(requests.ConnectionError("Portal down")),
    )
    outage_client = KptclSldcClient(ttl_seconds=60.0)
    cached_snap = outage_client.fetch_latest(db=mock_db, settings=settings)
    assert cached_snap.source == "kptcl_sldc_cached"
    assert cached_snap.bescom_mw == 4812.0

    # Cold offline without MongoDB -> realistic diurnal fallback
    cold_snap = outage_client.fetch_latest(db=None, settings=settings)
    assert cold_snap.source == "synthetic_fallback"
    assert 2000.0 <= cold_snap.bescom_mw <= 7000.0


def test_ieee_c5791_physics_live_hybrid_cycle_fault_override_and_dashboard_provenance(
    mock_db: Any, settings: GridSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. IEEE C57.91 thermal physics sanity checks
    cool_low = compute_ieee_c5791_top_oil_temp(25.0, 0.5, wind_speed_kmh=12.0)
    hot_high = compute_ieee_c5791_top_oil_temp(36.0, 1.15, wind_speed_kmh=4.0)
    windy = compute_ieee_c5791_top_oil_temp(32.0, 0.85, wind_speed_kmh=18.0)
    calm = compute_ieee_c5791_top_oil_temp(32.0, 0.85, wind_speed_kmh=2.0)
    assert hot_high > cool_low + 35.0
    assert windy < calm

    # 2. Seed real cached Bengaluru OSM topology into mock_db
    initialize_collections(mock_db, settings)
    subs, _ = fetch_osm_bengaluru_substations(offline_only=True)
    osm_assets = build_osm_hierarchical_topology(subs, max_substations=3, seed=42)
    seed_topology(mock_db, osm_assets, settings)
    assets = ensure_realtime_bootstrap(mock_db, settings)

    # Mock live Open-Meteo + KPTCL SLDC HTTP calls
    def _fake_live_get(url: str, *args: Any, **kwargs: Any) -> MagicMock:
        if "open-meteo" in url:
            return _mock_response(
                json_data=[
                    {"current": {"temperature_2m": 32.5, "relative_humidity_2m": 44.0, "wind_speed_10m": 10.0}},
                    {"current": {"temperature_2m": 31.8, "relative_humidity_2m": 46.0, "wind_speed_10m": 9.5}},
                    {"current": {"temperature_2m": 31.0, "relative_humidity_2m": 49.0, "wind_speed_10m": 11.0}},
                ]
            )
        return _mock_response(
            text="<table><tr><td>BESCOM</td><td>4,625 MW</td></tr>"
            "<tr><td>Karnataka State Demand</td><td>11,400 MW</td></tr>"
            "<tr><td>Grid Frequency</td><td>49.97 Hz</td></tr></table>"
        )

    monkeypatch.setattr(live_feeds.requests, "get", _fake_live_get)
    w_client = OpenMeteoWeatherClient(ttl_seconds=300.0)
    s_client = KptclSldcClient(ttl_seconds=60.0)
    t0 = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)

    # Normal LIVE_HYBRID cycle
    c1 = run_realtime_cycle(
        mock_db,
        assets,
        settings=settings,
        tick_time=t0,
        window_minutes=1,
        mode="live_hybrid",
        weather_client=w_client,
        sldc_client=s_client,
        offline_only=False,
    )
    assert c1["mode"] == "live_hybrid"
    assert c1["data_origins"].get("LIVE_HYBRID", 0) == len(assets)
    assert c1["external_feeds"]["bescom_mw"] == 4625.0
    assert c1["external_feeds"]["grid_freq_hz"] == 49.97

    sample_doc = get_telemetry_collection(mock_db, settings).find_one({"timestamp": t0}, {"_id": 0})
    assert sample_doc is not None
    assert sample_doc["data_origin"] == "LIVE_HYBRID"
    assert sample_doc["bescom_mw"] == 4625.0
    assert sample_doc["grid_freq_hz"] == 49.97
    assert sample_doc["ambient_source"] == "open-meteo"

    # Fault injection override on top of LIVE_HYBRID tags affected assets LIVE_FAULT_INJECTED
    target_feeder = next(a.feeder_id for a in assets if a.asset_type.value == "transformer")
    set_control_state(
        mock_db,
        scenario_mode="overload_fault",
        target_feeder_id=target_feeder,
        updated_by="eval-op",
        settings=settings,
    )
    t1 = datetime(2026, 12, 3, 10, 1, tzinfo=timezone.utc)
    c2 = run_realtime_cycle(
        mock_db,
        assets,
        settings=settings,
        tick_time=t1,
        window_minutes=1,
        mode="live_hybrid",
        weather_client=w_client,
        sldc_client=s_client,
        offline_only=False,
    )
    assert c2["data_origins"].get("LIVE_FAULT_INJECTED", 0) >= 1
    assert c2["data_origins"].get("LIVE_HYBRID", 0) >= 1

    # Dashboard provenance loader surfaces exact live BESCOM / KPTCL / Open-Meteo / OSM values
    prov = dashboard.load_external_provenance(mock_db, settings)
    assert prov["bescom_mw"] == 4625.0
    assert prov["grid_freq_hz"] == 49.97
    assert prov["ambient_source"] == "OPEN-METEO"
    assert prov["topology_source_label"] == "OSM BENGALURU (KPTCL/BESCOM)"
