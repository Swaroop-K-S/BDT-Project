"""Tests for Pydantic configuration, secret safety guardrails, and domain models."""

from __future__ import annotations

import pathlib
import re
from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from src.config import GridSettings
from src.models import (
    AssetType,
    BreakerState,
    GeoPoint,
    GridAsset,
    TelemetryMetadata,
    TelemetryReading,
    ZoneType,
)

PROJECT_ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_settings_supports_mongodb_uri_and_redacts_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(
        "MONGODB_URI",
        "mongodb+srv://demo_user:super_secret_pw@cluster.example.net/grid",
    )
    cfg = GridSettings(_env_file=None)
    summary = cfg.redacted_summary()
    assert summary["mongo_connection_mode"] == "uri_env"
    assert summary["mongodb_host"] == "***REDACTED_URI***"
    assert "super_secret_pw" not in str(summary)
    assert "super_secret_pw" not in repr(cfg)


def test_settings_default_collections() -> None:
    cfg = GridSettings(_env_file=None)
    assert cfg.topology_collection == "grid_topology"
    assert cfg.telemetry_collection == "grid_telemetry"
    assert cfg.risk_collection == "risk_snapshots"
    assert cfg.incidents_collection == "grid_incidents"


def test_settings_rejects_invalid_threshold_order() -> None:
    with pytest.raises(ValidationError):
        GridSettings(
            _env_file=None,
            moderate_risk_threshold=70.0,
            high_risk_threshold=60.0,
            critical_risk_threshold=80.0,
        )


def test_no_hardcoded_mongo_uris_or_secrets_in_source() -> None:
    """Guardrail: ensure no plain-text MongoDB connection strings exist in src/ or scripts/."""
    uri_pattern = re.compile(r"mongodb(\+srv)?://", re.IGNORECASE)
    offenders: list[str] = []
    for folder in ("src", "scripts"):
        for py_file in (PROJECT_ROOT / folder).rglob("*.py"):
            content = py_file.read_text(encoding="utf-8")
            if uri_pattern.search(content):
                offenders.append(str(py_file.relative_to(PROJECT_ROOT)))
    assert offenders == [], f"Hardcoded MongoDB URI found in: {offenders}"


def test_geopoint_bounds_validation() -> None:
    pt = GeoPoint(coordinates=(77.5946, 12.9716))
    assert pt.type == "Point"
    with pytest.raises(ValidationError):
        GeoPoint(coordinates=(200.0, 41.0))


def test_telemetry_reading_coerces_naive_timestamp_to_utc() -> None:
    naive_ts = datetime(2026, 6, 1, 12, 0, 0)
    reading = TelemetryReading(
        timestamp=naive_ts,
        metadata=TelemetryMetadata(
            asset_id="TX-IND-01-0101-01",
            feeder_id="FDR11-IND-01-01-01",
            substation_id="SUB-IND-01",
            zone_type=ZoneType.INDUSTRIAL,
        ),
        load_kva=1150.0,
        load_mw=1.0925,
        current_a=1600.0,
        utilization_pct=71.88,
        voltage_kv=11.05,
        voltage_pu=1.0045,
        frequency_hz=50.01,
        oil_temp_c=68.5,
        breaker_status=BreakerState.CLOSED,
    )
    assert reading.timestamp.tzinfo == timezone.utc
    doc = reading.to_mongo_doc()
    assert doc["metadata"]["zone_type"] == "industrial"
    assert doc["breaker_status"] == "CLOSED"


def test_grid_asset_validation() -> None:
    asset = GridAsset(
        asset_id="TX-COM-01-0101-01",
        name="Commercial 1000kVA Distribution Transformer #1",
        asset_type=AssetType.TRANSFORMER,
        feeder_id="FDR11-COM-01-01-01",
        substation_id="SUB-COM-01",
        zone_type=ZoneType.COMMERCIAL,
        voltage_kv=11.0,
        rated_kva=1000.0,
        max_current_a=1391.2,
        max_oil_temp_c=94.0,
        upstream_feeder_id="FDR11-COM-01-01-01",
        location=GeoPoint(coordinates=(77.6412, 12.9352)),
    )
    doc = asset.to_mongo_doc()
    assert doc["asset_id"] == "TX-COM-01-0101-01"
    assert doc["zone_type"] == "commercial"
    assert doc["rated_kva"] == 1000.0
    assert doc["upstream_feeder_id"] == "FDR11-COM-01-01-01"
