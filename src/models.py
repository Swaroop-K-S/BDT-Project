"""Pydantic v2 domain models for power grid topology, telemetry, risk snapshots, and incidents."""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator


class AssetType(str, Enum):
    SUBSTATION = "substation"
    FEEDER = "feeder"
    TRANSFORMER = "transformer"


class ZoneType(str, Enum):
    RESIDENTIAL = "residential"
    COMMERCIAL = "commercial"
    INDUSTRIAL = "industrial"


class RiskTier(str, Enum):
    LOW = "LOW"
    MODERATE = "MODERATE"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


class IncidentStatus(str, Enum):
    OPEN = "OPEN"
    ACKNOWLEDGED = "ACKNOWLEDGED"
    VERIFYING = "VERIFYING"
    RESOLVED = "RESOLVED"
    ESCALATED = "ESCALATED"


class IncidentSeverity(str, Enum):
    WARNING = "WARNING"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


class BreakerState(str, Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    TRIPPED = "TRIPPED"


class GeoPoint(BaseModel):
    """GeoJSON Point compatible with MongoDB 2dsphere indexes."""

    model_config = ConfigDict(extra="forbid")

    type: str = Field(default="Point", pattern="^Point$")
    coordinates: tuple[float, float] = Field(
        description="(longitude, latitude) in WGS84 degrees."
    )

    @field_validator("coordinates")
    @classmethod
    def validate_lon_lat(cls, value: tuple[float, float]) -> tuple[float, float]:
        lon, lat = value
        if not (-180.0 <= lon <= 180.0 and -90.0 <= lat <= 90.0):
            raise ValueError("Coordinates must be valid (longitude, latitude) within WGS84 bounds.")
        return value


class GridAsset(BaseModel):
    """Represents a substation, 11kV/33kV feeder, or distribution transformer in grid_topology."""

    model_config = ConfigDict(extra="forbid")

    asset_id: str = Field(min_length=2, max_length=64)
    name: str = Field(min_length=2, max_length=128)
    asset_type: AssetType
    feeder_id: str = Field(min_length=2, max_length=64)
    substation_id: str = Field(min_length=2, max_length=64)
    zone_type: ZoneType
    voltage_kv: float = Field(gt=0.0, le=765.0)
    rated_kva: float = Field(gt=0.0, le=500_000.0)
    max_current_a: float = Field(gt=0.0, le=50_000.0)
    max_oil_temp_c: float = Field(default=95.0, ge=50.0, le=160.0)
    upstream_feeder_id: str | None = Field(default=None, max_length=64)
    criticality_weight: float = Field(
        default=1.0,
        ge=0.5,
        le=2.0,
        description="Topological criticality multiplier (1.0 = standard, >1.0 = critical hub).",
    )
    location: GeoPoint
    operator: str | None = Field(default=None, max_length=64)
    topology_source: str = Field(default="synthetic_bengaluru", max_length=64)
    osm_id: str | None = Field(default=None, max_length=64)
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    def to_mongo_doc(self) -> dict[str, Any]:
        doc = self.model_dump(mode="python")
        doc["asset_type"] = self.asset_type.value
        doc["zone_type"] = self.zone_type.value
        return doc


class TelemetryMetadata(BaseModel):
    """Time Series metaField ('metadata') subdocument for grid_telemetry."""

    model_config = ConfigDict(extra="forbid")

    asset_id: str = Field(min_length=2, max_length=64)
    feeder_id: str = Field(min_length=2, max_length=64)
    substation_id: str = Field(min_length=2, max_length=64)
    zone_type: ZoneType


class TelemetryReading(BaseModel):
    """Single SCADA/AMI/PMU telemetry observation stored in grid_telemetry Time Series."""

    model_config = ConfigDict(extra="forbid")

    timestamp: datetime
    metadata: TelemetryMetadata
    load_kva: float = Field(ge=0.0)
    load_mw: float = Field(ge=0.0)
    current_a: float = Field(ge=0.0)
    utilization_pct: float = Field(ge=0.0, le=250.0)
    voltage_kv: float = Field(ge=0.0)
    voltage_pu: float = Field(ge=0.0, le=1.5)
    frequency_hz: float = Field(ge=45.0, le=65.0)
    oil_temp_c: float = Field(ge=-40.0, le=220.0)
    power_factor: float = Field(default=0.95, ge=0.0, le=1.0)
    breaker_status: BreakerState = Field(default=BreakerState.CLOSED)
    fault_scenario: str | None = Field(default=None)

    @field_validator("timestamp")
    @classmethod
    def ensure_utc_timestamp(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    def to_mongo_doc(self) -> dict[str, Any]:
        doc = self.model_dump(mode="python")
        doc["metadata"]["zone_type"] = self.metadata.zone_type.value
        doc["breaker_status"] = self.breaker_status.value
        return doc


class EventFlag(str, Enum):
    """Discrete power-quality / protection event attached to a telemetry sample."""

    NONE = "NONE"
    VOLTAGE_SAG = "VOLTAGE_SAG"
    HARMONIC_SPIKE = "HARMONIC_SPIKE"
    BREAKER_TRIP = "BREAKER_TRIP"


class GridTelemetryRecord(BaseModel):
    """High-volume grid_telemetry Time Series document produced by src.ingest.simulator.

    Fields that are physically undefined are None: feeders have no oil or tap changer,
    and de-energized assets have no power factor or frequency.
    """

    model_config = ConfigDict(extra="forbid")

    timestamp: datetime
    metadata: TelemetryMetadata
    voltage_v: float = Field(ge=0.0, le=50_000.0)
    current_a: float = Field(ge=0.0)
    active_power_kw: float = Field(ge=0.0)
    reactive_power_kvar: float
    power_factor: float | None = Field(default=None, ge=0.0, le=1.0)
    oil_temp_c: float | None = Field(default=None, ge=-40.0, le=200.0)
    ambient_temp_c: float = Field(ge=-30.0, le=60.0)
    tap_position: int | None = Field(default=None, ge=1, le=33)
    event_flag: EventFlag
    thd_pct: float = Field(ge=0.0, le=100.0)
    utilization_pct: float = Field(ge=0.0, le=500.0)
    voltage_pu: float = Field(ge=0.0, le=1.5)
    frequency_hz: float | None = Field(default=None, ge=45.0, le=65.0)
    breaker_status: BreakerState

    @field_validator("timestamp")
    @classmethod
    def require_aware_timestamp(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("timestamp must be timezone-aware (UTC).")
        return value.astimezone(timezone.utc)


class RiskFactors(BaseModel):
    """Component sub-scores contributing to the composite risk score (each 0-100)."""

    model_config = ConfigDict(extra="forbid")

    thermal_score: float = Field(ge=0.0, le=100.0)
    voltage_score: float = Field(ge=0.0, le=100.0)
    frequency_score: float = Field(ge=0.0, le=100.0)
    temperature_score: float = Field(ge=0.0, le=100.0)
    breaker_trip_score: float = Field(ge=0.0, le=100.0)


class RiskSnapshot(BaseModel):
    """Aggregated risk assessment for an asset over a discrete time window."""

    model_config = ConfigDict(extra="forbid")

    asset_id: str
    asset_name: str
    asset_type: str
    feeder_id: str
    substation_id: str
    zone_type: str
    window_start: datetime
    window_end: datetime
    sample_count: int = Field(ge=1)
    avg_utilization_pct: float = Field(ge=0.0)
    max_utilization_pct: float = Field(ge=0.0)
    max_current_a: float = Field(ge=0.0)
    min_voltage_pu: float = Field(ge=0.0)
    max_voltage_pu: float = Field(ge=0.0)
    max_voltage_dev_pu: float = Field(ge=0.0)
    max_freq_dev_hz: float = Field(ge=0.0)
    max_oil_temp_c: float | None = Field(
        description="Peak top-oil temperature; None for assets without oil (e.g. feeders)."
    )
    breaker_trips: int = Field(ge=0)
    criticality_weight: float = Field(ge=0.5, le=2.0)
    factors: RiskFactors
    risk_score: float = Field(ge=0.0, le=100.0)
    risk_tier: RiskTier
    dominant_driver: str
    computed_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    def to_mongo_doc(self) -> dict[str, Any]:
        doc = self.model_dump(mode="python")
        doc["risk_tier"] = self.risk_tier.value
        return doc


class Incident(BaseModel):
    """Operational grid incident stored in grid_incidents and derived idempotently from risk_snapshots."""

    model_config = ConfigDict(extra="forbid")

    incident_id: str = Field(min_length=3, max_length=128)
    short_id: str | None = Field(default=None, max_length=24)
    asset_id: str
    asset_name: str
    feeder_id: str
    substation_id: str
    zone_type: str
    incident_type: str
    severity: IncidentSeverity
    status: IncidentStatus
    risk_score: float = Field(ge=0.0, le=100.0)
    risk_tier: RiskTier
    dominant_driver: str
    summary: str
    window_start: datetime
    window_end: datetime
    opened_at: datetime
    updated_at: datetime
    resolved_at: datetime | None = None
    acknowledged_by: str | None = None
    acknowledged_at: datetime | None = None
    fix_applied_by: str | None = None
    verifying_started_at: datetime | None = None
    escalated_at: datetime | None = None
    escalation_level: int = Field(default=1, ge=1, le=5)
    escalation_reason: str | None = None
    auto_verified: bool = False
    consecutive_normal_windows: int = Field(default=0, ge=0)
    verification_readings: list[dict[str, Any]] = Field(default_factory=list)
    assigned_contact_id: str | None = None
    telegram_message_refs: list[dict[str, Any]] = Field(default_factory=list)

    def to_mongo_doc(self) -> dict[str, Any]:
        doc = self.model_dump(mode="python")
        doc["severity"] = self.severity.value
        doc["status"] = self.status.value
        doc["risk_tier"] = self.risk_tier.value
        return doc


class OnCallContact(BaseModel):
    """On-call engineer or control-room manager contact stored in oncall_contacts."""

    model_config = ConfigDict(extra="forbid")

    contact_id: str = Field(min_length=2, max_length=64)
    substation_id: str | None = Field(default=None, max_length=64)
    zone_type: ZoneType | None = None
    tier: int = Field(ge=1, le=2, description="1 = Field Engineer, 2 = Control Room Manager.")
    name: str = Field(min_length=2, max_length=128)
    role: str = Field(min_length=2, max_length=128)
    ntfy_topic: str = Field(default="grid-risk-field-t1", min_length=1, max_length=128)
    email: str | None = Field(default=None, max_length=160)
    telegram_chat_id: str = Field(default="100001", min_length=1, max_length=64)
    authorized_user_ids: list[int] = Field(default_factory=list)
    active: bool = True
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    def to_mongo_doc(self) -> dict[str, Any]:
        doc = self.model_dump(mode="python")
        if self.zone_type is not None:
            doc["zone_type"] = self.zone_type.value
        return doc


class GridControlState(BaseModel):
    """Live crisis control state stored in grid_control_state to drive scripts/run_realtime.py."""

    model_config = ConfigDict(extra="forbid")

    state_id: str = Field(default="live_sim", min_length=2, max_length=64)
    scenario_mode: str = Field(
        default="normal",
        pattern="^(normal|overload_fault|crew_repair)$",
        description="Live simulation mode: normal, overload_fault, or crew_repair.",
    )
    target_feeder_id: str | None = None
    target_substation_id: str | None = None
    updated_by: str = "system"
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    def to_mongo_doc(self) -> dict[str, Any]:
        return self.model_dump(mode="python")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Print JSON Schemas for Grid Risk Engine Pydantic domain models."
    )
    parser.add_argument(
        "--model",
        choices=["GridAsset", "TelemetryReading", "RiskSnapshot", "Incident"],
        default="GridAsset",
        help="Model whose JSON Schema should be printed.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    registry: dict[str, type[BaseModel]] = {
        "GridAsset": GridAsset,
        "TelemetryReading": TelemetryReading,
        "RiskSnapshot": RiskSnapshot,
        "Incident": Incident,
    }
    print(json.dumps(registry[args.model].model_json_schema(), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
