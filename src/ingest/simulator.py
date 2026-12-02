"""Realistic high-volume power grid telemetry generator and fault-tolerant MongoDB bulk loader.

Physics model (simplified, but internally consistent):

* Loads follow zone-specific diurnal profiles (residential evening peak, commercial
  business hours, industrial shifts) with weekend and temperature (air-conditioning) effects.
* Distribution transformer loads roll up into 11kV feeders, 33kV feeders, and 33/11kV
  substations as vector sums of active/reactive power plus calibrated unmetered base load.
* Top-oil temperature follows a simplified IEEE C57.91 exponential (first-order lag) model.
* Substation OLTC taps regulate the bus voltage; voltage drops along the network with load.
* Transformers trip after sustained overload (or oil over-temperature), transfer part of their
  load to sibling transformers on the same 11kV feeder (cascading stress), and auto-reclose
  after a fixed outage. 11kV feeders trip on sustained overload as well.

Distribution transformers report LV-side (415 V line-to-line) voltage and current, consistent
with ``max_current_a`` in ``grid_topology``. Feeders and substations report at their nominal kV.
"""

from __future__ import annotations

import argparse
import json
import math
import random
import time
from collections import Counter
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal, TextIO

from bson import ObjectId, json_util
from pymongo import InsertOne
from pymongo.collection import Collection
from pymongo.database import Database
from pymongo.errors import BulkWriteError, ConnectionFailure, OperationFailure

from scripts.seed_topology import generate_hierarchical_topology, seed_topology
from src.config import GridSettings, get_settings
from src.db.collections import initialize_collections
from src.db.connection import (
    close_mongo_client,
    get_database,
    get_telemetry_collection,
    get_topology_collection,
)
from src.logging_utils import configure_logging, get_logger
from src.models import (
    AssetType,
    BreakerState,
    EventFlag,
    GridAsset,
    GridTelemetryRecord,
    TelemetryMetadata,
    TelemetryReading,
)

logger = get_logger(__name__)

ScenarioName = Literal["baseline", "evening_peak_heatwave"]
FaultProfile = Literal["normal", "mixed_stress", "extreme_storm"]
SCENARIOS: tuple[str, ...] = ("baseline", "evening_peak_heatwave")
FAULT_PROFILES: tuple[str, ...] = ("normal", "mixed_stress", "extreme_storm")
ZONES: tuple[str, ...] = ("residential", "commercial", "industrial")

# Canonical BSON field order for MongoDB Time Series bucket compression:
# identical metaField key order prevents bucket fragmentation; consistent measurement
# key order improves columnar block compression.
_META_KEY_ORDER: tuple[str, ...] = ("asset_id", "feeder_id", "substation_id", "zone_type")
_TOP_LEVEL_PREFIX: tuple[str, ...] = ("_id", "timestamp", "metadata")


def canonicalize_telemetry_doc(doc: dict[str, Any]) -> dict[str, Any]:
    """Return a copy of a telemetry document with deterministic metaField and field order."""
    ordered: dict[str, Any] = {}
    for key in _TOP_LEVEL_PREFIX:
        if key not in doc:
            continue
        if key == "metadata" and isinstance(doc["metadata"], dict):
            raw_meta = doc["metadata"]
            meta_ordered: dict[str, Any] = {}
            for mk in _META_KEY_ORDER:
                if mk in raw_meta:
                    meta_ordered[mk] = raw_meta[mk]
            for mk in sorted(k for k in raw_meta if k not in meta_ordered):
                meta_ordered[mk] = raw_meta[mk]
            ordered["metadata"] = meta_ordered
        else:
            ordered[key] = doc[key]
    for key in sorted(k for k in doc if k not in ordered):
        ordered[key] = doc[key]
    return ordered


def group_batch_by_metafield(docs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Canonicalize field order and group documents by identical Time Series ``metaField`` values."""
    canonical = [canonicalize_telemetry_doc(d) for d in docs]
    return sorted(
        canonical,
        key=lambda d: (
            str((d.get("metadata") or {}).get("substation_id", "")),
            str((d.get("metadata") or {}).get("feeder_id", "")),
            str((d.get("metadata") or {}).get("asset_id", "")),
            d.get("timestamp", ""),
        ),
    )

SQRT3 = math.sqrt(3.0)
LV_NOMINAL_V = 415.0

# Per-unit diurnal load profiles by local hour (0..23), relative to asset rating.
_ZONE_PROFILES: dict[str, tuple[float, ...]] = {
    "residential": (0.38, 0.34, 0.32, 0.31, 0.32, 0.38, 0.50, 0.60, 0.58, 0.50, 0.46, 0.45,
                    0.46, 0.47, 0.48, 0.52, 0.58, 0.68, 0.80, 0.88, 0.90, 0.84, 0.68, 0.50),
    "commercial": (0.28, 0.26, 0.25, 0.25, 0.26, 0.30, 0.38, 0.52, 0.66, 0.76, 0.80, 0.82,
                   0.80, 0.82, 0.82, 0.80, 0.76, 0.72, 0.70, 0.64, 0.54, 0.44, 0.36, 0.30),
    "industrial": (0.62, 0.60, 0.60, 0.60, 0.62, 0.66, 0.74, 0.80, 0.84, 0.86, 0.86, 0.84,
                   0.80, 0.84, 0.86, 0.86, 0.84, 0.78, 0.72, 0.70, 0.68, 0.66, 0.64, 0.62),
}
_WEEKEND_FACTOR = {"residential": 1.05, "commercial": 0.75, "industrial": 0.85}
_ZONE_BASE_PF = {"residential": 0.95, "commercial": 0.92, "industrial": 0.88}
_ZONE_BASE_THD = {"residential": 2.5, "commercial": 4.0, "industrial": 6.0}
_ZONE_HARMONIC_SPIKE_P = {"residential": 1e-4, "commercial": 3e-4, "industrial": 6e-4}
_ZONE_AMBIENT_OFFSET = {"residential": 0.0, "commercial": 1.0, "industrial": 1.5}
_HEAT_LOAD_SENSITIVITY = {"residential": 0.20, "commercial": 0.15, "industrial": 0.08}
_EVENING_BOOST = {"residential": 0.15, "commercial": 0.10, "industrial": 0.05}

# Network electrical constants
_SUB_TAP_MIN, _SUB_TAP_MAX, _SUB_TAP_NOMINAL, _SUB_TAP_STEP = 1, 17, 9, 0.0125
_TX_TAP_NOMINAL, _TX_TAP_STEP = 3, 0.025
_DROP_PER_PU = {"substation": 0.04, "f33": 0.02, "f11": 0.03, "tx": 0.035}
_BASE_TARGET_PU = {"f11": 0.65, "f33": 0.62, "substation": 0.60}
_TAU_MIN = {"substation": 150.0, "tx": 60.0}
_OIL_LOSS_RATIO = 5.0
_OIL_EXPONENT = 0.8
_DESIGN_AMBIENT_C = 40.0

# Protection & power-quality thresholds
TX_OVERLOAD_PU = 1.30
TX_OVERLOAD_MINUTES = 10.0
FEEDER_OVERLOAD_PU = 1.15
FEEDER_OVERLOAD_MINUTES = 15.0
TX_RECLOSE_MINUTES = 45.0
FEEDER_RECLOSE_MINUTES = 30.0
LOAD_TRANSFER_FRACTION = 0.6
SAG_THRESHOLD_PU = 0.90
HARMONIC_THD_LIMIT_PCT = 8.0
OLTC_DEADBAND_PU = 0.015
OLTC_DELAY_MINUTES = 2.0
MAX_LOAD_PU = 2.5

# Server error codes that are safe to retry (transient / failover / interruption).
RETRYABLE_ERROR_CODES: frozenset[int] = frozenset(
    {
        6,  # HostUnreachable
        7,  # HostNotFound
        24,  # LockTimeout
        46,  # LockBusy
        50,  # MaxTimeMSExpired
        89,  # NetworkTimeout
        91,  # ShutdownInProgress
        112,  # WriteConflict
        189,  # PrimarySteppedDown
        262,  # ExceededTimeLimit
        9001,  # SocketException
        10107,  # NotWritablePrimary
        11600,  # InterruptedAtShutdown
        11602,  # InterruptedDueToReplStateChange
        13435,  # NotPrimaryNoSecondaryOk
        13436,  # NotPrimaryOrSecondary
    }
)
DUPLICATE_KEY_CODE = 11000


def _clamp(value: float, low: float, high: float) -> float:
    return low if value < low else high if value > high else value


def _profile_value(zone: str, local_hour: float) -> float:
    """Linearly interpolate the zone's hourly load profile at a fractional local hour."""
    profile = _ZONE_PROFILES[zone]
    h0 = int(local_hour) % 24
    frac = local_hour - int(local_hour)
    return profile[h0] + (profile[(h0 + 1) % 24] - profile[h0]) * frac


def evening_peak_intensity(local_hour: float) -> float:
    """Raised-cosine evening peak intensity (0..1): ramps 17:00->20:30, decays to 23:30."""
    h = local_hour % 24.0
    if 17.0 <= h <= 20.5:
        return 0.5 - 0.5 * math.cos(math.pi * (h - 17.0) / 3.5)
    if 20.5 < h <= 23.5:
        return 0.5 + 0.5 * math.cos(math.pi * (h - 20.5) / 3.0)
    return 0.0


def _oil_rise_factor(load_pu: float) -> float:
    """IEEE C57.91 ultimate top-oil rise multiplier ((K^2 R + 1) / (R + 1))^n."""
    return ((load_pu * load_pu * _OIL_LOSS_RATIO + 1.0) / (_OIL_LOSS_RATIO + 1.0)) ** _OIL_EXPONENT


# --------------------------------------------------------------------------------------
# Simulation window
# --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class SimulationWindow:
    """Resolved simulation time window; timestamps are start + k * interval for k < steps."""

    start: datetime
    end: datetime
    steps: int
    records: int
    interval_sec: int


def parse_utc_datetime(value: str) -> datetime:
    """Parse an ISO-8601 timestamp; naive values are interpreted as UTC."""
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def resolve_simulation_window(
    *,
    n_assets: int,
    records: int | None,
    days: float,
    interval_sec: int,
    end_time: datetime | None = None,
) -> SimulationWindow:
    """Resolve how many timesteps to simulate.

    ``records`` (when given) controls volume: ``ceil(records / n_assets)`` steps at exactly
    ``interval_sec``. Otherwise ``days`` defines the window. The window ends at ``end_time``
    (default: now), aligned down to the interval.
    """
    if n_assets < 1:
        raise ValueError("At least one asset is required.")
    if interval_sec < 1:
        raise ValueError("interval_sec must be >= 1.")
    if days <= 0:
        raise ValueError("days must be > 0.")
    if records is not None and records < 1:
        raise ValueError("records must be >= 1.")

    end = (end_time or datetime.now(timezone.utc)).astimezone(timezone.utc)
    epoch = int(end.timestamp())
    end = datetime.fromtimestamp(epoch - epoch % interval_sec, tz=timezone.utc)
    steps_in_days = max(1, int(days * 86_400 // interval_sec))

    if records is None:
        steps = steps_in_days
        total = steps * n_assets
    else:
        steps = math.ceil(records / n_assets)
        total = records
        covered_days = steps * interval_sec / 86_400
        if steps > steps_in_days:
            logger.warning(
                "--records exceeds --days capacity; extending window",
                extra={"requested_days": days, "effective_days": round(covered_days, 3)},
            )
        elif steps < steps_in_days:
            logger.info(
                "--records fits in a shorter window than --days",
                extra={"requested_days": days, "effective_days": round(covered_days, 3)},
            )

    start = end - timedelta(seconds=steps * interval_sec)
    return SimulationWindow(start=start, end=end, steps=steps, records=total, interval_sec=interval_sec)


# --------------------------------------------------------------------------------------
# Generator
# --------------------------------------------------------------------------------------


@dataclass(slots=True)
class _Node:
    asset_id: str
    kind: str  # "substation" | "f33" | "f11" | "tx"
    zone: str
    rated_kva: float
    nominal_v: float
    max_oil_c: float
    metadata: dict[str, str]
    scale: float = 1.0
    pf_offset: float = 0.0
    thd_offset: float = 0.0
    parent_id: str | None = None
    tap: int | None = None
    oil_temp_c: float | None = None
    oil_alpha: float = 0.0
    nominal_kva: float = 0.0
    base_kva: float = 0.0
    overload_count: int = 0
    out_steps: int = 0
    tap_counter: int = 0
    # Per-step scratch values
    p_kw: float = 0.0
    q_kvar: float = 0.0
    load_pu: float = 0.0
    energized: bool = True
    tripped_now: bool = False
    voltage_pu: float = 0.0
    sag_depth: float = 0.0
    ambient_c: float = 0.0
    reported_tap: int | None = None


def _classify(asset: GridAsset) -> str:
    if asset.asset_type == AssetType.SUBSTATION:
        return "substation"
    if asset.asset_type == AssetType.TRANSFORMER:
        return "tx"
    return "f33" if asset.voltage_kv >= 22.0 else "f11"


class GridTelemetrySimulator:
    """Stateful, deterministic multi-asset telemetry generator."""

    def __init__(
        self,
        assets: list[GridAsset],
        *,
        scenario: str = "baseline",
        interval_sec: int = 60,
        nominal_frequency_hz: float = 50.0,
        tz_offset_hours: float = 5.5,
        stress_feeders: int = 2,
        stress_feeder_ids: list[str] | None = None,
        seed: int = 42,
    ) -> None:
        if not assets:
            raise ValueError("At least one grid asset is required.")
        if scenario not in SCENARIOS:
            raise ValueError(f"Unknown scenario {scenario!r}; expected one of {SCENARIOS}.")
        if interval_sec < 1:
            raise ValueError("interval_sec must be >= 1.")

        self.scenario = scenario
        self.heatwave = scenario == "evening_peak_heatwave"
        self.interval_sec = interval_sec
        self.nominal_frequency_hz = nominal_frequency_hz
        self._dt_min = interval_sec / 60.0
        self._tz = timedelta(hours=tz_offset_hours)
        self._rng = random.Random(seed)
        self._freq_dev = 0.0
        self._start_local_date: Any = None
        self._thermal_initialized = False

        self.event_counts: Counter[str] = Counter()
        self.trip_log: list[dict[str, Any]] = []
        self.records_emitted = 0

        steps_for = lambda minutes: max(1, math.ceil(minutes / self._dt_min))  # noqa: E731
        self._tx_overload_steps = steps_for(TX_OVERLOAD_MINUTES)
        self._feeder_overload_steps = steps_for(FEEDER_OVERLOAD_MINUTES)
        self._tx_reclose_steps = steps_for(TX_RECLOSE_MINUTES)
        self._feeder_reclose_steps = steps_for(FEEDER_RECLOSE_MINUTES)
        self._oltc_delay_steps = steps_for(OLTC_DELAY_MINUTES)

        self._build_network(sorted(assets, key=lambda a: a.asset_id))
        self.stressed_feeder_ids: frozenset[str] = self._select_stressed_feeders(
            stress_feeders, stress_feeder_ids
        )

    # ---- topology -------------------------------------------------------------------

    def _build_network(self, assets: list[GridAsset]) -> None:
        rng = self._rng
        nodes: dict[str, _Node] = {}
        for asset in assets:
            kind = _classify(asset)
            zone = asset.zone_type.value
            node = _Node(
                asset_id=asset.asset_id,
                kind=kind,
                zone=zone,
                rated_kva=asset.rated_kva,
                nominal_v=LV_NOMINAL_V if kind == "tx" else asset.voltage_kv * 1000.0,
                max_oil_c=asset.max_oil_temp_c,
                metadata={
                    "asset_id": asset.asset_id,
                    "feeder_id": asset.feeder_id,
                    "substation_id": asset.substation_id,
                    "zone_type": zone,
                },
                scale=rng.uniform(0.80, 1.05) if kind == "tx" else 1.0,
                pf_offset=rng.uniform(-0.01, 0.01),
                thd_offset=rng.uniform(-0.5, 0.5),
            )
            if kind == "tx":
                node.tap = rng.choices([2, 3, 4], weights=[0.25, 0.60, 0.15])[0]
                node.oil_alpha = 1.0 - math.exp(-self._dt_min / _TAU_MIN["tx"])
            elif kind == "substation":
                node.tap = 11
                node.oil_alpha = 1.0 - math.exp(-self._dt_min / _TAU_MIN["substation"])
            nodes[asset.asset_id] = node

        def resolve(candidate: str | None, kind: str) -> str | None:
            if candidate and candidate in nodes and nodes[candidate].kind == kind:
                return candidate
            return None

        for asset in assets:
            node = nodes[asset.asset_id]
            sub = resolve(asset.substation_id, "substation")
            if node.kind == "tx":
                node.parent_id = (
                    resolve(asset.feeder_id, "f11") or resolve(asset.upstream_feeder_id, "f11") or sub
                )
            elif node.kind == "f11":
                node.parent_id = resolve(asset.upstream_feeder_id, "f33") or sub
            elif node.kind == "f33":
                node.parent_id = sub

        self._nodes = nodes
        self._ordered = [nodes[a.asset_id] for a in assets]
        self._by_kind: dict[str, list[_Node]] = {k: [] for k in ("tx", "f11", "f33", "substation")}
        self._children: dict[str, list[_Node]] = {node_id: [] for node_id in nodes}
        for node in self._ordered:
            self._by_kind[node.kind].append(node)
            if node.parent_id is not None:
                self._children[node.parent_id].append(node)

        # Group transformers by their 11kV feeder (key None for transformers without one).
        self._tx_groups: dict[str | None, list[_Node]] = {}
        for tx in self._by_kind["tx"]:
            parent = tx.parent_id if tx.parent_id and nodes[tx.parent_id].kind == "f11" else None
            self._tx_groups.setdefault(parent, []).append(tx)

        # Calibrate unmetered base load bottom-up so each level sits near a realistic loading.
        for tx in self._by_kind["tx"]:
            tx.nominal_kva = tx.scale * tx.rated_kva
        for kind in ("f11", "f33", "substation"):
            for node in self._by_kind[kind]:
                child_nominal = sum(c.nominal_kva for c in self._children[node.asset_id])
                target = _BASE_TARGET_PU[kind] * node.rated_kva
                node.base_kva = max(0.05 * node.rated_kva, target - child_nominal)
                node.nominal_kva = child_nominal + node.base_kva

    def _select_stressed_feeders(self, count: int, explicit: list[str] | None) -> frozenset[str]:
        if explicit:
            unknown = [
                fid for fid in explicit if fid not in self._nodes or self._nodes[fid].kind != "f11"
            ]
            if unknown:
                raise ValueError(f"Unknown or non-11kV stress feeder ids: {unknown}")
            if not self.heatwave:
                logger.warning(
                    "Stress feeders only apply to evening_peak_heatwave; ignoring",
                    extra={"scenario": self.scenario},
                )
                return frozenset()
            return frozenset(explicit)
        if not self.heatwave or count <= 0:
            return frozenset()
        priority = {"residential": 0, "commercial": 1, "industrial": 2}
        pool = [n.asset_id for n in self._by_kind["f11"]]
        self._rng.shuffle(pool)
        pool.sort(key=lambda fid: priority[self._nodes[fid].zone])  # stable: shuffled within zone
        return frozenset(pool[:count])

    @property
    def asset_count(self) -> int:
        return len(self._ordered)

    # ---- environment ------------------------------------------------------------------

    def _ambient(self, zone: str, local_hour: float, day_index: int) -> float:
        if self.heatwave:
            mean, amplitude = 36.5 + 0.6 * day_index, 6.5
        else:
            mean, amplitude = 23.5, 5.0
        return (
            mean
            + amplitude * math.cos(2.0 * math.pi * (local_hour - 15.0) / 24.0)
            + _ZONE_AMBIENT_OFFSET[zone]
        )

    def _power_factor(self, zone: str, pf_offset: float, temp_factor: float, load_pu: float) -> float:
        pf = (
            _ZONE_BASE_PF[zone]
            + pf_offset
            - 0.03 * temp_factor
            - 0.02 * max(0.0, load_pu - 1.0)
            + self._rng.gauss(0.0, 0.004)
        )
        return _clamp(pf, 0.70, 0.99)

    def _update_oil(self, node: _Node, load_pu: float) -> None:
        if node.oil_temp_c is None:
            return
        rated_rise = max(10.0, node.max_oil_c - _DESIGN_AMBIENT_C)
        ultimate = node.ambient_c + rated_rise * _oil_rise_factor(load_pu)
        node.oil_temp_c += (ultimate - node.oil_temp_c) * node.oil_alpha

    def _initialize_thermal(self, zone_ambient: dict[str, float]) -> None:
        # Warm start at a typical average loading (0.6 pu) rather than the first sample's load.
        for node in self._ordered:
            if node.kind in ("tx", "substation"):
                rated_rise = max(10.0, node.max_oil_c - _DESIGN_AMBIENT_C)
                node.oil_temp_c = zone_ambient[node.zone] + rated_rise * _oil_rise_factor(0.6)
        self._thermal_initialized = True

    def _trip(self, node: _Node, ts: datetime, load_pu: float, reclose_steps: int, cause: str) -> None:
        node.tripped_now = True
        node.energized = False
        node.out_steps = reclose_steps
        node.overload_count = 0
        node.p_kw = node.q_kvar = node.load_pu = 0.0
        if len(self.trip_log) < 10_000:
            self.trip_log.append(
                {
                    "timestamp": ts.isoformat(),
                    "asset_id": node.asset_id,
                    "feeder_id": node.metadata["feeder_id"],
                    "kind": node.kind,
                    "cause": cause,
                    "load_pu": round(load_pu, 3),
                    "oil_temp_c": None if node.oil_temp_c is None else round(node.oil_temp_c, 2),
                }
            )

    # ---- one timestep -------------------------------------------------------------------

    def _simulate_step(self, ts: datetime) -> list[dict[str, Any]]:
        rng = self._rng
        local = ts + self._tz
        local_hour = local.hour + local.minute / 60.0 + local.second / 3600.0
        if self._start_local_date is None:
            self._start_local_date = local.date()
        day_index = (local.date() - self._start_local_date).days
        weekend = local.weekday() >= 5
        intensity = evening_peak_intensity(local_hour) if self.heatwave else 0.0

        # System frequency: mean-reverting noise, dipping during heatwave evening peak.
        self._freq_dev = 0.9 * self._freq_dev + rng.gauss(0.0, 0.004)
        frequency = round(
            _clamp(self.nominal_frequency_hz + self._freq_dev - 0.12 * intensity, 45.0, 65.0), 3
        )

        zone_ambient = {z: self._ambient(z, local_hour, day_index) for z in ZONES}
        zone_tf = {z: _clamp((zone_ambient[z] - 30.0) / 12.0, 0.0, 1.0) for z in ZONES}
        zone_mult: dict[str, float] = {}
        for z in ZONES:
            boost = 1.0 + _HEAT_LOAD_SENSITIVITY[z] * zone_tf[z]
            if self.heatwave:
                boost += _EVENING_BOOST[z] * intensity
            zone_mult[z] = _profile_value(z, local_hour) * (_WEEKEND_FACTOR[z] if weekend else 1.0) * boost
        stress_mult = (
            1.0 + 0.35 * intensity + 0.10 * zone_tf["residential"] + 0.03 * day_index
            if self.heatwave
            else 1.0
        )

        if not self._thermal_initialized:
            self._initialize_thermal(zone_ambient)

        # 1) Distribution transformers, grouped per 11kV feeder (load transfer on trips).
        for feeder_id, group in self._tx_groups.items():
            feeder = self._nodes[feeder_id] if feeder_id else None
            feeder_live = feeder is None or feeder.out_steps == 0
            stressed = feeder_id in self.stressed_feeder_ids
            smult = stress_mult if stressed else 1.0

            demands = [
                max(0.0, zone_mult[tx.zone] * tx.scale * smult * (1.0 + rng.gauss(0.0, 0.03)))
                * tx.rated_kva
                for tx in group
            ]
            online = [i for i, tx in enumerate(group) if feeder_live and tx.out_steps == 0]
            out_demand = sum(
                demands[i] for i, tx in enumerate(group) if feeder_live and tx.out_steps > 0
            )
            share = LOAD_TRANSFER_FRACTION * out_demand / len(online) if online else 0.0

            sag_p = 2e-5 * ((1.0 + 20.0 * intensity) if stressed else (1.0 + 3.0 * intensity))
            sag_depth = rng.uniform(0.10, 0.30) if feeder_live and rng.random() < sag_p else 0.0
            if feeder is not None:
                feeder.sag_depth = sag_depth

            for i, tx in enumerate(group):
                tx.tripped_now = False
                tx.sag_depth = sag_depth if feeder is None else 0.0
                tx.ambient_c = zone_ambient[tx.zone] + rng.gauss(0.0, 0.2)
                if not feeder_live or tx.out_steps > 0:
                    tx.energized = False
                    tx.p_kw = tx.q_kvar = tx.load_pu = 0.0
                    if tx.out_steps > 0:
                        tx.out_steps -= 1
                    self._update_oil(tx, 0.0)
                    continue

                load_pu = min((demands[i] + share) / tx.rated_kva, MAX_LOAD_PU)
                self._update_oil(tx, load_pu)
                oil = tx.oil_temp_c if tx.oil_temp_c is not None else 0.0
                if load_pu > TX_OVERLOAD_PU or oil > tx.max_oil_c + 10.0:
                    tx.overload_count += 1
                else:
                    tx.overload_count = 0

                fault_p = 1e-6 * ((1.0 + 5.0 * intensity) if stressed else 1.0)
                if tx.overload_count >= self._tx_overload_steps:
                    self._trip(tx, ts, load_pu, self._tx_reclose_steps, "sustained_overload")
                    continue
                if oil > tx.max_oil_c + 20.0:
                    self._trip(tx, ts, load_pu, self._tx_reclose_steps, "oil_over_temperature")
                    continue
                if rng.random() < fault_p:
                    self._trip(tx, ts, load_pu, self._tx_reclose_steps, "random_fault")
                    continue

                s_kva = load_pu * tx.rated_kva
                pf = self._power_factor(tx.zone, tx.pf_offset, zone_tf[tx.zone], load_pu)
                tx.energized = True
                tx.load_pu = load_pu
                tx.p_kw = s_kva * pf
                tx.q_kvar = s_kva * math.sqrt(max(0.0, 1.0 - pf * pf))

        # 2) Upstream roll-up: 11kV feeders -> 33kV feeders -> substations.
        for kind in ("f11", "f33", "substation"):
            for node in self._by_kind[kind]:
                node.tripped_now = False
                node.ambient_c = zone_ambient[node.zone] + rng.gauss(0.0, 0.2)
                if node.out_steps > 0:
                    node.energized = False
                    node.out_steps -= 1
                    node.p_kw = node.q_kvar = node.load_pu = 0.0
                    self._update_oil(node, 0.0)
                    continue

                stressed = node.asset_id in self.stressed_feeder_ids
                p = sum(c.p_kw for c in self._children[node.asset_id])
                q = sum(c.q_kvar for c in self._children[node.asset_id])
                base_s = (
                    node.base_kva
                    * zone_mult[node.zone]
                    * (stress_mult if stressed else 1.0)
                    * (1.0 + rng.gauss(0.0, 0.02))
                )
                base_pf = _clamp(_ZONE_BASE_PF[node.zone] - 0.03 * zone_tf[node.zone], 0.70, 0.99)
                p += max(0.0, base_s) * base_pf
                q += max(0.0, base_s) * math.sqrt(1.0 - base_pf * base_pf)
                load_pu = math.hypot(p, q) / node.rated_kva
                self._update_oil(node, load_pu)

                if kind == "f11":
                    node.overload_count = node.overload_count + 1 if load_pu > FEEDER_OVERLOAD_PU else 0
                    if node.overload_count >= self._feeder_overload_steps:
                        self._trip(node, ts, load_pu, self._feeder_reclose_steps, "feeder_overload")
                        continue

                node.energized = True
                node.p_kw, node.q_kvar, node.load_pu = p, q, load_pu

        # 3) Voltages top-down, with substation OLTC regulation.
        for sub in self._by_kind["substation"]:
            sub.reported_tap = sub.tap
            if not sub.energized:
                sub.voltage_pu = 0.0
                continue
            tap = sub.tap if sub.tap is not None else _SUB_TAP_NOMINAL
            sub.voltage_pu = (
                1.0
                + (tap - _SUB_TAP_NOMINAL) * _SUB_TAP_STEP
                - _DROP_PER_PU["substation"] * sub.load_pu
                + rng.gauss(0.0, 0.003)
            )
            self._regulate_oltc(sub)

        for kind in ("f33", "f11", "tx"):
            for node in self._by_kind[kind]:
                parent_v = self._nodes[node.parent_id].voltage_pu if node.parent_id else 1.0
                if not node.energized or parent_v <= 0.0:
                    node.voltage_pu = 0.0
                    continue
                tap_offset = (_TX_TAP_NOMINAL - node.tap) * _TX_TAP_STEP if kind == "tx" and node.tap else 0.0
                node.voltage_pu = max(
                    0.0,
                    parent_v
                    + tap_offset
                    - _DROP_PER_PU[kind] * node.load_pu
                    - node.sag_depth
                    + rng.gauss(0.0, 0.004),
                )

        # 4) Emit documents (deterministic asset order).
        return [self._build_doc(ts, node, frequency, zone_tf[node.zone]) for node in self._ordered]

    def _regulate_oltc(self, sub: _Node) -> None:
        error = sub.voltage_pu - 1.0
        if abs(error) <= OLTC_DEADBAND_PU:
            sub.tap_counter = 0
            return
        sub.tap_counter += 1
        if sub.tap_counter >= self._oltc_delay_steps and sub.tap is not None:
            step = -1 if error > 0 else 1
            sub.tap = int(_clamp(sub.tap + step, _SUB_TAP_MIN, _SUB_TAP_MAX))
            sub.tap_counter = 0

    def _build_doc(
        self, ts: datetime, node: _Node, frequency: float, temp_factor: float
    ) -> dict[str, Any]:
        rng = self._rng
        live = node.energized and node.voltage_pu > 0.0
        v_pu = node.voltage_pu if live else 0.0
        voltage_v = node.nominal_v * v_pu
        p_kw = node.p_kw if live else 0.0
        q_kvar = node.q_kvar if live else 0.0
        s_kva = math.hypot(p_kw, q_kvar)
        current_a = s_kva * 1000.0 / (SQRT3 * voltage_v) if live and voltage_v > 1.0 else 0.0
        power_factor = round(p_kw / s_kva, 3) if live and s_kva > 0.0 else None

        if live:
            diversity = 1.0 if node.kind == "tx" else 0.7
            thd = (
                _ZONE_BASE_THD[node.zone] * diversity
                + node.thd_offset
                + 1.5 * max(0.0, node.load_pu - 0.7)
                + rng.gauss(0.0, 0.3)
            )
            if rng.random() < _ZONE_HARMONIC_SPIKE_P[node.zone] * (1.0 + 2.0 * temp_factor):
                thd = rng.uniform(9.0, 22.0)
            thd = max(0.5, thd)
        else:
            thd = 0.0

        if node.tripped_now:
            flag = EventFlag.BREAKER_TRIP.value
        elif live and v_pu < SAG_THRESHOLD_PU:
            flag = EventFlag.VOLTAGE_SAG.value
        elif live and thd > HARMONIC_THD_LIMIT_PCT:
            flag = EventFlag.HARMONIC_SPIKE.value
        else:
            flag = EventFlag.NONE.value

        if node.tripped_now:
            status = BreakerState.TRIPPED.value
        elif not node.energized:
            status = BreakerState.OPEN.value
        else:
            status = BreakerState.CLOSED.value

        tap = node.reported_tap if node.kind == "substation" else node.tap
        return {
            "_id": ObjectId(),  # pre-assigned so retries resend identical documents
            "timestamp": ts,
            "metadata": node.metadata,
            "voltage_v": round(voltage_v, 1),
            "current_a": round(current_a, 2),
            "active_power_kw": round(p_kw, 2),
            "reactive_power_kvar": round(q_kvar, 2),
            "power_factor": power_factor,
            "oil_temp_c": None if node.oil_temp_c is None else round(node.oil_temp_c, 2),
            "ambient_temp_c": round(node.ambient_c, 2),
            "tap_position": tap,
            "event_flag": flag,
            "thd_pct": round(thd, 2),
            # Risk-engine compatibility fields
            "utilization_pct": round(min(500.0, s_kva / node.rated_kva * 100.0), 2),
            "voltage_pu": round(min(1.5, v_pu), 4),
            "frequency_hz": frequency if live else None,
            "breaker_status": status,
        }

    def iter_records(
        self, start: datetime, steps: int, max_records: int | None = None
    ) -> Iterator[dict[str, Any]]:
        """Yield time-ordered documents for ``steps`` timesteps (truncated at ``max_records``)."""
        emitted = 0
        start_utc = start.astimezone(timezone.utc)
        for step in range(steps):
            ts = start_utc + timedelta(seconds=step * self.interval_sec)
            for doc in self._simulate_step(ts):
                self.event_counts[doc["event_flag"]] += 1
                self.records_emitted += 1
                yield doc
                emitted += 1
                if max_records is not None and emitted >= max_records:
                    return


def validate_records(records: Iterable[dict[str, Any]], sample_size: int) -> Iterator[dict[str, Any]]:
    """Validate the first ``sample_size`` documents against GridTelemetryRecord (fail fast)."""
    for index, doc in enumerate(records):
        if index < sample_size:
            GridTelemetryRecord.model_validate({k: v for k, v in doc.items() if k != "_id"})
        yield doc


# --------------------------------------------------------------------------------------
# Fault-tolerant bulk loader
# --------------------------------------------------------------------------------------


class IngestionAbortedError(RuntimeError):
    """Raised when too many consecutive batches fail completely (e.g. database down)."""


@dataclass
class RetryPolicy:
    max_retries: int = 5
    base_delay_s: float = 0.25
    max_delay_s: float = 8.0
    jitter_ratio: float = 0.25

    def delay_for(self, attempt: int, rng: random.Random) -> float:
        delay = min(self.max_delay_s, self.base_delay_s * (2 ** (attempt - 1)))
        return max(0.0, delay * (1.0 + rng.uniform(-self.jitter_ratio, self.jitter_ratio)))


@dataclass
class IngestStats:
    attempted: int = 0
    inserted: int = 0
    failed: int = 0
    batches: int = 0
    retried_batches: int = 0
    retry_attempts: int = 0
    ambiguous_retries: int = 0
    duplicate_acknowledged: int = 0
    write_concern_errors: int = 0
    error_counts: Counter[str] = field(default_factory=Counter)
    generation_seconds: float = 0.0
    write_seconds: float = 0.0
    elapsed_seconds: float = 0.0

    def as_dict(self) -> dict[str, Any]:
        elapsed = max(self.elapsed_seconds, 1e-9)
        write = max(self.write_seconds, 1e-9)
        return {
            "attempted": self.attempted,
            "inserted": self.inserted,
            "failed": self.failed,
            "batches": self.batches,
            "retried_batches": self.retried_batches,
            "retry_attempts": self.retry_attempts,
            "ambiguous_retries": self.ambiguous_retries,
            "duplicate_acknowledged": self.duplicate_acknowledged,
            "write_concern_errors": self.write_concern_errors,
            "error_counts": dict(self.error_counts),
            "generation_seconds": round(self.generation_seconds, 4),
            "write_seconds": round(self.write_seconds, 4),
            "elapsed_seconds": round(self.elapsed_seconds, 4),
            "records_per_second": round(self.inserted / elapsed, 1),
            "write_records_per_second": round(self.inserted / write, 1),
        }


class BulkTelemetryLoader:
    """Batches documents into unordered bulk_write calls with retry, backoff and dead-lettering."""

    def __init__(
        self,
        collection: Collection[dict[str, Any]],
        *,
        batch_size: int = 5000,
        retry_policy: RetryPolicy | None = None,
        dead_letter_path: str | Path | None = None,
        max_consecutive_failed_batches: int = 3,
        progress_every_batches: int = 20,
        group_by_meta: bool = True,
        sleep: Callable[[float], None] = time.sleep,
        rng: random.Random | None = None,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1.")
        if max_consecutive_failed_batches < 1:
            raise ValueError("max_consecutive_failed_batches must be >= 1.")
        self.collection = collection
        self.batch_size = batch_size
        self.retry_policy = retry_policy or RetryPolicy()
        self.dead_letter_path = Path(dead_letter_path) if dead_letter_path else None
        self.max_consecutive_failed_batches = max_consecutive_failed_batches
        self.progress_every_batches = max(1, progress_every_batches)
        self.group_by_meta = group_by_meta
        self.stats = IngestStats()
        self._sleep = sleep
        self._rng = rng or random.Random()
        self._dead_letter_fh: TextIO | None = None
        self._consecutive_failed = 0
        self._started = 0.0

    # ---- low level ----------------------------------------------------------------------

    def _bulk_insert(self, docs: list[dict[str, Any]]) -> int:
        try:
            result = self.collection.bulk_write([InsertOne(doc) for doc in docs], ordered=False)
            return int(result.inserted_count)
        except TypeError:
            # mongomock + PyMongo 4.20 bulk API mismatch; only tolerated for the mock backend.
            if not type(self.collection).__module__.startswith("mongomock"):
                raise
            return len(self.collection.insert_many(docs, ordered=False).inserted_ids)

    def _dead_letter(self, doc: dict[str, Any], reason: str, code: Any = None) -> None:
        if self.dead_letter_path is None:
            return
        if self._dead_letter_fh is None:
            self.dead_letter_path.parent.mkdir(parents=True, exist_ok=True)
            self._dead_letter_fh = self.dead_letter_path.open("a", encoding="utf-8")
        self._dead_letter_fh.write(
            json_util.dumps({"reason": reason, "code": code, "document": doc}) + "\n"
        )

    def close(self) -> None:
        if self._dead_letter_fh is not None:
            self._dead_letter_fh.close()
            self._dead_letter_fh = None

    def write_batch(self, docs: list[dict[str, Any]]) -> tuple[int, int]:
        """Write one batch; returns (inserted, failed). Never raises for write failures."""
        stats = self.stats
        if self.group_by_meta and docs:
            pending = group_batch_by_metafield(docs)
        else:
            pending = [canonicalize_telemetry_doc(d) for d in docs]
        inserted = failed = 0
        attempt = 0

        while pending:
            is_retry = attempt > 0
            try:
                inserted += self._bulk_insert(pending)
                pending = []
                break
            except BulkWriteError as exc:
                details = exc.details or {}
                inserted += int(details.get("nInserted", 0))
                stats.write_concern_errors += len(details.get("writeConcernErrors", []) or [])
                retry_docs: list[dict[str, Any]] = []
                for err in details.get("writeErrors", []) or []:
                    code = int(err.get("code", -1))
                    index = int(err.get("index", -1))
                    stats.error_counts[str(code)] += 1
                    if not 0 <= index < len(pending):
                        continue
                    doc = pending[index]
                    if code == DUPLICATE_KEY_CODE and is_retry:
                        # Persisted by an earlier attempt whose acknowledgement was lost.
                        inserted += 1
                        stats.duplicate_acknowledged += 1
                    elif code in RETRYABLE_ERROR_CODES:
                        retry_docs.append(doc)
                    else:
                        failed += 1
                        self._dead_letter(doc, str(err.get("errmsg", "write error")), code)
                pending = retry_docs
            except ConnectionFailure as exc:
                # AutoReconnect / NetworkTimeout / ServerSelectionTimeoutError: outcome unknown,
                # resend the whole pending set (same _ids).
                stats.ambiguous_retries += 1
                stats.error_counts[type(exc).__name__] += 1
            except OperationFailure as exc:
                code = exc.code if exc.code is not None else -1
                stats.error_counts[str(code)] += 1
                if code not in RETRYABLE_ERROR_CODES:
                    for doc in pending:
                        self._dead_letter(doc, str(exc), code)
                    failed += len(pending)
                    pending = []

            if pending:
                attempt += 1
                if attempt > self.retry_policy.max_retries:
                    logger.error(
                        "Batch retries exhausted; dead-lettering remaining documents",
                        extra={"remaining": len(pending), "attempts": attempt - 1},
                    )
                    for doc in pending:
                        self._dead_letter(doc, "max_retries_exceeded")
                    failed += len(pending)
                    pending = []
                    break
                delay = self.retry_policy.delay_for(attempt, self._rng)
                stats.retry_attempts += 1
                logger.warning(
                    "Retrying telemetry batch after transient error",
                    extra={"attempt": attempt, "pending": len(pending), "delay_s": round(delay, 3)},
                )
                self._sleep(delay)

        if attempt > 0:
            stats.retried_batches += 1
        stats.inserted += inserted
        stats.failed += failed
        return inserted, failed

    # ---- high level ---------------------------------------------------------------------

    def _flush(self, batch: list[dict[str, Any]]) -> None:
        t0 = time.perf_counter()
        inserted, failed = self.write_batch(batch)
        self.stats.write_seconds += time.perf_counter() - t0
        self.stats.batches += 1
        self.stats.attempted += len(batch)

        if inserted == 0 and failed > 0:
            self._consecutive_failed += 1
            if self._consecutive_failed >= self.max_consecutive_failed_batches:
                raise IngestionAbortedError(
                    f"{self._consecutive_failed} consecutive batches failed completely; aborting."
                )
        else:
            self._consecutive_failed = 0

        if self.stats.batches % self.progress_every_batches == 0:
            elapsed = max(time.perf_counter() - self._started, 1e-9)
            logger.info(
                "Ingestion progress",
                extra={
                    "batches": self.stats.batches,
                    "inserted": self.stats.inserted,
                    "failed": self.stats.failed,
                    "records_per_second": round(self.stats.inserted / elapsed, 1),
                },
            )

    def ingest(self, records: Iterable[dict[str, Any]]) -> IngestStats:
        """Consume ``records`` in batches; returns cumulative IngestStats."""
        self._started = time.perf_counter()
        batch: list[dict[str, Any]] = []
        fill_started = time.perf_counter()
        try:
            for doc in records:
                batch.append(doc)
                if len(batch) >= self.batch_size:
                    self.stats.generation_seconds += time.perf_counter() - fill_started
                    self._flush(batch)
                    batch = []
                    fill_started = time.perf_counter()
            if batch:
                self.stats.generation_seconds += time.perf_counter() - fill_started
                self._flush(batch)
        finally:
            self.stats.elapsed_seconds = time.perf_counter() - self._started
            self.close()
        return self.stats


# --------------------------------------------------------------------------------------
# Orchestration helpers (shared with scripts/benchmarks/benchmark_ingest_agg.py)
# --------------------------------------------------------------------------------------


@dataclass
class SimulationRun:
    window: SimulationWindow
    simulator: GridTelemetrySimulator
    stats: IngestStats


def load_or_seed_topology(
    db: Database[dict[str, Any]],
    settings: GridSettings,
    *,
    seed: int = 42,
    seed_if_missing: bool = True,
) -> list[GridAsset]:
    """Load grid_topology from MongoDB; generate (and idempotently seed) it when empty."""
    docs = list(get_topology_collection(db=db, settings=settings).find({}, {"_id": 0}))
    if docs:
        return [GridAsset.model_validate(doc) for doc in docs]
    assets = generate_hierarchical_topology(seed=seed)
    if seed_if_missing:
        seed_topology(db, assets, settings)
        logger.info("grid_topology was empty; seeded generated topology", extra={"assets": len(assets)})
    return assets


def build_simulator(
    assets: list[GridAsset],
    settings: GridSettings,
    *,
    scenario: str,
    interval_sec: int,
    stress_feeders: int,
    stress_feeder_ids: list[str] | None,
    seed: int,
    tz_offset_hours: float,
) -> GridTelemetrySimulator:
    return GridTelemetrySimulator(
        assets,
        scenario=scenario,
        interval_sec=interval_sec,
        nominal_frequency_hz=settings.nominal_frequency_hz,
        tz_offset_hours=tz_offset_hours,
        stress_feeders=stress_feeders,
        stress_feeder_ids=stress_feeder_ids,
        seed=seed,
    )


def run_simulation_ingest(
    db: Database[dict[str, Any]],
    settings: GridSettings,
    assets: list[GridAsset],
    *,
    records: int | None,
    days: float = 7.0,
    interval_sec: int = 60,
    batch_size: int = 5000,
    scenario: str = "baseline",
    stress_feeders: int = 2,
    stress_feeder_ids: list[str] | None = None,
    seed: int = 42,
    end_time: datetime | None = None,
    tz_offset_hours: float = 5.5,
    retry_policy: RetryPolicy | None = None,
    dead_letter_path: str | None = None,
    validate_sample: int = 1000,
    max_consecutive_failed_batches: int = 3,
    sleep: Callable[[float], None] = time.sleep,
) -> SimulationRun:
    """Generate telemetry and stream it into grid_telemetry via the fault-tolerant loader."""
    simulator = build_simulator(
        assets,
        settings,
        scenario=scenario,
        interval_sec=interval_sec,
        stress_feeders=stress_feeders,
        stress_feeder_ids=stress_feeder_ids,
        seed=seed,
        tz_offset_hours=tz_offset_hours,
    )
    window = resolve_simulation_window(
        n_assets=simulator.asset_count,
        records=records,
        days=days,
        interval_sec=interval_sec,
        end_time=end_time,
    )
    logger.info(
        "Starting telemetry simulation ingest",
        extra={
            "scenario": scenario,
            "assets": simulator.asset_count,
            "records": window.records,
            "steps": window.steps,
            "window_start": window.start.isoformat(),
            "window_end": window.end.isoformat(),
            "batch_size": batch_size,
            "stressed_feeders": sorted(simulator.stressed_feeder_ids),
        },
    )
    loader = BulkTelemetryLoader(
        get_telemetry_collection(db=db, settings=settings),
        batch_size=batch_size,
        retry_policy=retry_policy,
        dead_letter_path=dead_letter_path,
        max_consecutive_failed_batches=max_consecutive_failed_batches,
        sleep=sleep,
    )
    stream = validate_records(
        simulator.iter_records(window.start, window.steps, max_records=window.records),
        validate_sample,
    )
    stats = loader.ingest(stream)
    logger.info("Telemetry simulation ingest finished", extra=stats.as_dict())
    return SimulationRun(window=window, simulator=simulator, stats=stats)


def add_simulation_arguments(parser: argparse.ArgumentParser) -> None:
    """Register CLI flags shared by the simulator CLI and the ingestion benchmark."""
    scale = parser.add_argument_group("scale")
    scale.add_argument("--records", type=int, default=None, help="Total records to generate (default: derived from --days).")
    scale.add_argument("--days", type=float, default=7.0, help="Window length in days when --records is omitted (default: 7).")
    scale.add_argument("--interval-sec", type=int, default=60, help="Sampling interval per asset in seconds (default: 60).")
    scale.add_argument("--batch-size", type=int, default=5000, help="Documents per bulk_write batch (default: 5000).")
    scale.add_argument("--end-time", type=str, default=None, help="Window end, ISO-8601 UTC (default: now).")

    scenario = parser.add_argument_group("scenario")
    scenario.add_argument("--scenario", choices=list(SCENARIOS), default="baseline", help="Scenario to inject (default: baseline).")
    scenario.add_argument("--stress-feeders", type=int, default=2, help="Number of 11kV feeders to stress in evening_peak_heatwave (default: 2).")
    scenario.add_argument("--stress-feeder-ids", type=str, default=None, help="Comma-separated 11kV feeder ids to stress (overrides --stress-feeders).")
    scenario.add_argument("--tz-offset-hours", type=float, default=5.5, help="Local time offset used for load profiles (default: 5.5, IST).")
    scenario.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed (default: 42).")

    reliability = parser.add_argument_group("reliability")
    reliability.add_argument("--max-retries", type=int, default=5, help="Retries per batch for transient errors (default: 5).")
    reliability.add_argument("--retry-base-delay", type=float, default=0.25, help="Initial backoff in seconds (default: 0.25).")
    reliability.add_argument("--max-consecutive-failed-batches", type=int, default=3, help="Abort after this many fully failed batches in a row (default: 3).")
    reliability.add_argument("--dead-letter-path", type=str, default=None, help="JSONL file for documents that could not be written.")
    reliability.add_argument("--validate-sample", type=int, default=1000, help="Validate the first N documents with Pydantic (default: 1000).")

    target = parser.add_argument_group("target")
    target.add_argument("--db-name", type=str, default=None, help="Override MONGODB_DB for this run.")
    target.add_argument("--in-memory", action="store_true", help="Use an in-memory mongomock database instead of MongoDB.")
    target.add_argument("--log-format", choices=["json", "text"], default=None, help="Override log output format.")


def settings_from_args(args: argparse.Namespace) -> GridSettings:
    settings = GridSettings()
    if getattr(args, "db_name", None):
        settings = settings.model_copy(update={"mongodb_db": args.db_name})
    return settings


def simulation_kwargs_from_args(args: argparse.Namespace) -> dict[str, Any]:
    stress_ids = (
        [fid.strip() for fid in args.stress_feeder_ids.split(",") if fid.strip()]
        if args.stress_feeder_ids
        else None
    )
    return {
        "records": args.records,
        "days": args.days,
        "interval_sec": args.interval_sec,
        "batch_size": args.batch_size,
        "scenario": args.scenario,
        "stress_feeders": args.stress_feeders,
        "stress_feeder_ids": stress_ids,
        "seed": args.seed,
        "end_time": parse_utc_datetime(args.end_time) if args.end_time else None,
        "tz_offset_hours": args.tz_offset_hours,
        "retry_policy": RetryPolicy(max_retries=args.max_retries, base_delay_s=args.retry_base_delay),
        "dead_letter_path": args.dead_letter_path,
        "validate_sample": args.validate_sample,
        "max_consecutive_failed_batches": args.max_consecutive_failed_batches,
    }


@contextmanager
def open_target_database(settings: GridSettings, in_memory: bool = False) -> Iterator[Database[dict[str, Any]]]:
    """Yield the configured MongoDB database (or an in-memory mongomock database)."""
    if in_memory:
        import mongomock

        client = mongomock.MongoClient(tz_aware=True)
        try:
            yield client[settings.mongodb_db]
        finally:
            client.close()
    else:
        try:
            yield get_database(settings)
        finally:
            close_mongo_client()


# --------------------------------------------------------------------------------------
# Compact Fault-Profile SCADA Generator & MetaField-Grouped Batch Ingester
# --------------------------------------------------------------------------------------


def _assign_fault_scenarios(
    assets: list[GridAsset],
    fault_profile: FaultProfile,
) -> dict[str, str]:
    """Deterministically assign stress/fault scenarios to selected assets."""
    if fault_profile == "normal" or not assets:
        return {}

    sorted_assets = sorted(assets, key=lambda a: a.asset_id)
    assignments: dict[str, str] = {}

    if fault_profile == "mixed_stress":
        scenarios = ["thermal_overload", "voltage_sag", "frequency_drift", "line_trip_cascade"]
        for idx, scenario in enumerate(scenarios):
            if idx < len(sorted_assets):
                assignments[sorted_assets[idx].asset_id] = scenario
    elif fault_profile == "extreme_storm":
        scenarios = [
            "thermal_overload",
            "voltage_sag",
            "frequency_drift",
            "line_trip_cascade",
            "thermal_overload",
            "line_trip_cascade",
        ]
        for idx, asset in enumerate(sorted_assets):
            if idx % 3 == 0:
                assignments[asset.asset_id] = scenarios[(idx // 3) % len(scenarios)]
    return assignments


def generate_telemetry_readings(
    assets: list[GridAsset],
    duration_minutes: int = 30,
    interval_seconds: int = 60,
    end_time: datetime | None = None,
    fault_profile: FaultProfile = "mixed_stress",
    nominal_frequency_hz: float = 50.0,
    seed: int = 42,
) -> Iterator[TelemetryReading]:
    """Yield realistic time-ordered TelemetryReading models across all grid assets."""
    if duration_minutes <= 0 or interval_seconds <= 0:
        raise ValueError("duration_minutes and interval_seconds must be positive.")

    rng = random.Random(seed)
    end_dt = (end_time or datetime.now(timezone.utc)).astimezone(timezone.utc).replace(microsecond=0)
    start_dt = end_dt - timedelta(minutes=duration_minutes)

    total_steps = max(1, int((duration_minutes * 60) // interval_seconds))
    fault_map = _assign_fault_scenarios(assets, fault_profile)

    for step in range(total_steps):
        ts = start_dt + timedelta(seconds=step * interval_seconds)
        hour_frac = ts.hour + ts.minute / 60.0
        diurnal_factor = 0.60 + 0.16 * math.sin((hour_frac - 9.0) * math.pi / 12.0)
        progress = step / max(1, total_steps - 1)

        for asset in assets:
            scenario = fault_map.get(asset.asset_id)
            zone_bias = {"industrial": 0.06, "commercial": 0.03, "residential": -0.02}[
                asset.zone_type.value
            ]
            utilization_pct = (diurnal_factor + zone_bias + rng.uniform(-0.04, 0.04)) * 100.0
            voltage_pu = 1.00 + rng.uniform(-0.018, 0.018)
            frequency_hz = nominal_frequency_hz + rng.uniform(-0.03, 0.03)
            ambient_c = 30.0 + rng.uniform(-1.5, 1.5)
            oil_temp_c = ambient_c + (utilization_pct / 100.0) ** 1.6 * 46.0
            breaker_status = BreakerState.CLOSED
            power_factor = round(min(1.0, max(0.85, 0.95 + rng.uniform(-0.02, 0.02))), 3)

            if scenario and progress >= 0.4:
                severity_ramp = min(1.0, (progress - 0.4) / 0.45)
                if scenario == "thermal_overload":
                    utilization_pct = 92.0 + 26.0 * severity_ramp + rng.uniform(-1.5, 2.0)
                    oil_temp_c = asset.max_oil_temp_c + 12.0 * severity_ramp + rng.uniform(-1.0, 2.0)
                    voltage_pu -= 0.03 * severity_ramp
                elif scenario == "voltage_sag":
                    voltage_pu = 0.95 - 0.08 * severity_ramp + rng.uniform(-0.008, 0.008)
                    utilization_pct += 14.0 * severity_ramp
                    power_factor = round(max(0.75, 0.88 - 0.08 * severity_ramp), 3)
                elif scenario == "frequency_drift":
                    drift_sign = -1.0 if step % 2 == 0 else 1.0
                    frequency_hz = nominal_frequency_hz + drift_sign * (0.18 + 0.28 * severity_ramp)
                    utilization_pct += 10.0 * severity_ramp
                elif scenario == "line_trip_cascade":
                    utilization_pct = 96.0 + 20.0 * severity_ramp + rng.uniform(-2.0, 3.0)
                    oil_temp_c = asset.max_oil_temp_c + 8.0 * severity_ramp
                    voltage_pu = 0.93 - 0.05 * severity_ramp
                    if progress >= 0.75 and step == total_steps - 1:
                        breaker_status = BreakerState.TRIPPED
                        utilization_pct = 0.0

            utilization_pct = round(max(0.0, min(200.0, utilization_pct)), 2)
            load_kva = round(asset.rated_kva * (utilization_pct / 100.0), 2)
            load_mw = round((load_kva * power_factor) / 1000.0, 4)
            current_a = round(asset.max_current_a * (utilization_pct / 100.0), 2)
            voltage_pu = round(max(0.5, min(1.3, voltage_pu)), 4)
            voltage_kv = round(asset.voltage_kv * voltage_pu, 3)
            frequency_hz = round(max(45.0, min(65.0, frequency_hz)), 4)
            oil_temp_c = round(max(-20.0, min(180.0, oil_temp_c)), 2)

            yield TelemetryReading(
                timestamp=ts,
                metadata=TelemetryMetadata(
                    asset_id=asset.asset_id,
                    feeder_id=asset.feeder_id,
                    substation_id=asset.substation_id,
                    zone_type=asset.zone_type,
                ),
                load_kva=load_kva,
                load_mw=load_mw,
                current_a=current_a,
                utilization_pct=utilization_pct,
                voltage_kv=voltage_kv,
                voltage_pu=voltage_pu,
                frequency_hz=frequency_hz,
                oil_temp_c=oil_temp_c,
                power_factor=power_factor,
                breaker_status=breaker_status,
                fault_scenario=scenario,
            )


def ingest_telemetry_batches(
    db: Database[dict[str, Any]],
    readings: Iterable[TelemetryReading],
    batch_size: int = 1000,
    settings: GridSettings | None = None,
    group_by_meta: bool = True,
) -> dict[str, Any]:
    """Bulk-insert telemetry readings grouped by metaField with canonical field ordering."""
    if batch_size < 1:
        raise ValueError("batch_size must be >= 1.")

    cfg = settings or get_settings()
    collection = get_telemetry_collection(db=db, settings=cfg)
    t0 = time.perf_counter()

    batch: list[dict[str, Any]] = []
    inserted = 0
    batches_written = 0

    for reading in readings:
        batch.append(reading.to_mongo_doc())
        if len(batch) >= batch_size:
            payload = (
                group_batch_by_metafield(batch)
                if group_by_meta
                else [canonicalize_telemetry_doc(d) for d in batch]
            )
            res = collection.insert_many(payload, ordered=False)
            inserted += len(res.inserted_ids)
            batches_written += 1
            batch.clear()

    if batch:
        payload = (
            group_batch_by_metafield(batch)
            if group_by_meta
            else [canonicalize_telemetry_doc(d) for d in batch]
        )
        res = collection.insert_many(payload, ordered=False)
        inserted += len(res.inserted_ids)
        batches_written += 1

    elapsed_s = max(time.perf_counter() - t0, 1e-6)
    stats = {
        "collection": cfg.telemetry_collection,
        "inserted_docs": inserted,
        "batches": batches_written,
        "batch_size": batch_size,
        "grouped_by_metafield": group_by_meta,
        "elapsed_seconds": round(elapsed_s, 4),
        "docs_per_second": round(inserted / elapsed_s, 1),
    }
    logger.info("Telemetry batch ingestion completed", extra=stats)
    return stats


_BESCOM_NOMINAL_MW = 4400.0
_HYBRID_ZONE_SCALE = {
    "industrial": 1.08,
    "commercial": 0.98,
    "residential": 0.92,
}


def compute_ieee_c5791_top_oil_temp(
    ambient_c: float,
    load_ratio: float,
    *,
    wind_speed_kmh: float = 8.0,
    rated_top_oil_rise_c: float = 52.0,
    loss_ratio: float = _OIL_LOSS_RATIO,
    exponent: float = _OIL_EXPONENT,
) -> float:
    """Compute IEEE C57.91-inspired steady-state top-oil temperature with wind cooling.

    Formula:
        ``DeltaTheta_TO = DeltaTheta_TO_R * ((K^2 * R + 1) / (R + 1))^n * wind_factor``
    where ``K`` is load utilization ratio, ``R`` is load-to-no-load loss ratio (5.0),
    ``n`` is oil exponent (0.8), and higher wind speed slightly improves radiator cooling.
    """
    k = max(0.0, float(load_ratio))
    thermal_factor = ((k * k * loss_ratio + 1.0) / (loss_ratio + 1.0)) ** exponent
    # Modest convective cooling adjustment for wind speed (reference 8 km/h -> 1.00)
    wind_factor = _clamp(1.0 - 0.008 * (float(wind_speed_kmh) - 8.0), 0.86, 1.08)
    top_oil_rise = rated_top_oil_rise_c * thermal_factor * wind_factor
    return round(float(ambient_c) + top_oil_rise, 2)


def generate_hybrid_telemetry_tick(
    assets: list[GridAsset],
    *,
    timestamp: datetime,
    control_state: dict[str, Any],
    external_context: Any,
    fault_asset_ids: set[str] | None = None,
    nominal_frequency_hz: float = 50.0,
    rng: random.Random | None = None,
) -> list[dict[str, Any]]:
    """Generate one metaField-grouped telemetry tick driven by live BESCOM MW, frequency & weather.

    Preserves dashboard ``Inject Fault`` (``overload_fault``) and ``Apply Mitigation``
    (``crew_repair``) overrides cleanly on top of live external provenance.
    """
    gen = rng or random.Random()
    ts = timestamp.astimezone(timezone.utc).replace(microsecond=0)
    ist_hour = int((ts.hour + 5.5) % 24)
    mode = str(control_state.get("scenario_mode", "normal"))
    fault_ids = set(fault_asset_ids or set())

    # Support both LiveGridFeedBundle (live_grid_feeds.py) and HybridExternalContext (live_feeds.py)
    is_kptcl_bundle = hasattr(external_context, "kptcl")
    if is_kptcl_bundle:
        kptcl = external_context.kptcl
        bescom_mw = float(kptcl.bescom_mw)
        karnataka_mw = float(kptcl.state_demand_mw)
        base_freq_hz = float(kptcl.grid_freq_hz or nominal_frequency_hz)
        ui_deviation_mw = float(kptcl.ui_deviation_mw)
        ncep_mw = float(kptcl.ncep_renewables_mw)
        pavagada_mw = float(kptcl.pavagada_solar_mw)
        feed_status = str(external_context.overall_status)
        sldc_source = f"kptcl_sldc_{kptcl.status.lower()}"
        weather_map = external_context.weather_by_substation or {}
        default_ambient = float(external_context.avg_ambient_c)
        default_wind = float(external_context.avg_wind_speed_kmh)
        default_w_source = (
            "open-meteo" if external_context.weather_status == "LIVE" else "open-meteo-cached" if external_context.weather_status == "CACHED" else "synthetic_fallback"
        )
        base_origin = "LIVE_KPTCL_HYBRID" if feed_status == "LIVE" else "CACHED_LIVE_FALLBACK"
    else:
        sldc = external_context.sldc
        bescom_mw = float(sldc.bescom_mw)
        karnataka_mw = float(sldc.karnataka_demand_mw)
        base_freq_hz = float(sldc.grid_freq_hz or nominal_frequency_hz)
        ui_deviation_mw = 0.0
        ncep_mw = 0.0
        pavagada_mw = 0.0
        feed_status = "LIVE" if external_context.is_live else "CACHED"
        sldc_source = str(sldc.source)
        weather_map = external_context.weather_by_substation or {}
        default_ambient = float(external_context.avg_ambient_c)
        default_wind = float(external_context.avg_wind_speed_kmh)
        default_w_source = str(external_context.weather_source)
        base_origin = "LIVE_HYBRID" if external_context.is_live else "SYNTHETIC_FALLBACK"

    ui_pressure = _clamp(1.0 + (ui_deviation_mw / 4000.0), 0.92, 1.12)
    demand_scale = _clamp((bescom_mw / _BESCOM_NOMINAL_MW) * ui_pressure, 0.55, 1.45)

    raw_docs: list[dict[str, Any]] = []
    for idx, asset in enumerate(assets):
        is_faulted = asset.asset_id in fault_ids
        has_oil = asset.asset_type in {AssetType.TRANSFORMER, AssetType.SUBSTATION}
        zone = asset.zone_type.value
        sub_weather = weather_map.get(asset.substation_id)
        if sub_weather is not None:
            ambient_c = round(float(sub_weather.temperature_c), 2)
            wind_kmh = round(float(sub_weather.wind_speed_kmh), 1)
            humidity_pct = round(float(sub_weather.relative_humidity_pct), 1)
            if hasattr(sub_weather, "source"):
                ambient_source = str(sub_weather.source)
            else:
                ambient_source = (
                    "open-meteo" if sub_weather.status == "LIVE" else "open-meteo-cached" if sub_weather.status == "CACHED" else "synthetic_fallback"
                )
        else:
            ambient_c = round(default_ambient, 2)
            wind_kmh = round(default_wind, 1)
            humidity_pct = 55.0
            ambient_source = default_w_source

        if is_faulted:
            util_pct = round(122.0 + gen.uniform(-3.0, 8.0), 2)
            pf = round(0.84 + gen.uniform(-0.02, 0.02), 3)
            v_pu = round(0.905 + gen.uniform(-0.012, 0.008), 4)
            freq_hz = round(base_freq_hz - 0.12 + gen.uniform(-0.02, 0.02), 4)
            ieee_oil = compute_ieee_c5791_top_oil_temp(
                ambient_c,
                util_pct / 100.0,
                wind_speed_kmh=wind_kmh,
                rated_top_oil_rise_c=56.0,
            )
            oil_c = round(max(ieee_oil, asset.max_oil_temp_c + 8.5) + gen.uniform(-0.8, 2.0), 2) if has_oil else None
            event_flag = EventFlag.VOLTAGE_SAG.value
            breaker_status = BreakerState.CLOSED.value
            if asset.asset_type == AssetType.TRANSFORMER and util_pct >= 126.0:
                event_flag = EventFlag.BREAKER_TRIP.value
                breaker_status = BreakerState.TRIPPED.value
            thd_pct = round(6.8 + gen.uniform(0.0, 1.5), 2)
            data_origin = "LIVE_FAULT_INJECTED"
        else:
            zone_diurnal = _ZONE_PROFILES.get(zone, _ZONE_PROFILES["residential"])[ist_hour]
            zone_mult = _HYBRID_ZONE_SCALE.get(zone, 1.0)
            diversity = 0.88 + ((idx * 7) % 13) * 0.015
            mitigation_factor = 0.78 if mode == "crew_repair" else 1.0
            # Keep healthy live hybrid operation realistic and below watch/alarm thresholds
            raw_util = 64.0 * demand_scale * (0.65 + 0.55 * zone_diurnal) * zone_mult * diversity * mitigation_factor
            util_pct = round(_clamp(raw_util + gen.uniform(-2.0, 2.0), 22.0, 74.0), 2)
            pf = round(_clamp(_ZONE_BASE_PF.get(zone, 0.94) + gen.uniform(-0.015, 0.015), 0.87, 0.99), 3)
            v_pu = round(_clamp(1.015 - 0.032 * (util_pct / 100.0) + gen.uniform(-0.006, 0.006), 0.96, 1.03), 4)
            freq_hz = round(base_freq_hz + gen.uniform(-0.012, 0.012), 4)
            if has_oil:
                oil_c = compute_ieee_c5791_top_oil_temp(
                    ambient_c,
                    util_pct / 100.0,
                    wind_speed_kmh=wind_kmh,
                    rated_top_oil_rise_c=50.0,
                )
            else:
                oil_c = None
            event_flag = EventFlag.NONE.value
            breaker_status = BreakerState.CLOSED.value
            thd_pct = round(_clamp(_ZONE_BASE_THD.get(zone, 2.8) * 0.65 + gen.uniform(-0.3, 0.3), 1.0, 5.2), 2)
            data_origin = base_origin

        apparent_kva = asset.rated_kva * (util_pct / 100.0)
        active_kw = round(apparent_kva * pf, 2)
        reactive_kvar = round(apparent_kva * math.sqrt(max(0.0, 1.0 - pf * pf)), 2)
        current_a = round(asset.max_current_a * (util_pct / 100.0), 2)
        voltage_v = round(
            (LV_NOMINAL_V if asset.asset_type == AssetType.TRANSFORMER else asset.voltage_kv * 1000.0) * v_pu,
            2,
        )

        raw_docs.append(
            {
                "timestamp": ts,
                "metadata": {
                    "asset_id": asset.asset_id,
                    "feeder_id": asset.feeder_id,
                    "substation_id": asset.substation_id,
                    "zone_type": zone,
                },
                "voltage_v": voltage_v,
                "voltage_pu": v_pu,
                "current_a": current_a,
                "active_power_kw": active_kw,
                "reactive_power_kvar": reactive_kvar,
                "load_mw": round(active_kw / 1000.0, 4),
                "power_factor": pf,
                "utilization_pct": util_pct,
                "oil_temp_c": oil_c,
                "ambient_temp_c": ambient_c,
                "wind_speed_kmh": wind_kmh,
                "relative_humidity_pct": humidity_pct,
                "frequency_hz": freq_hz,
                "thd_pct": thd_pct,
                "breaker_status": breaker_status,
                "event_flag": event_flag,
                "data_origin": data_origin,
                "external_context": {
                    "bescom_mw": round(bescom_mw, 1),
                    "state_demand_mw": round(karnataka_mw, 1),
                    "grid_freq_hz": round(base_freq_hz, 3),
                    "ui_deviation_mw": round(ui_deviation_mw, 1),
                    "ambient_temp_c": ambient_c,
                    "ncep_renewables_mw": round(ncep_mw, 1),
                    "pavagada_solar_mw": round(pavagada_mw, 1),
                    "feed_status": feed_status,
                },
                "bescom_mw": round(bescom_mw, 1),
                "karnataka_demand_mw": round(karnataka_mw, 1),
                "grid_freq_hz": round(base_freq_hz, 3),
                "ambient_source": ambient_source,
                "sldc_source": sldc_source,
            }
        )

    return group_batch_by_metafield(raw_docs)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Generate realistic power grid telemetry and bulk-load it into grid_telemetry."
    )
    add_simulation_arguments(parser)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Generate and validate records without writing to any database.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = settings_from_args(args)
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)
    kwargs = simulation_kwargs_from_args(args)

    if args.dry_run:
        assets = generate_hierarchical_topology(seed=args.seed)
        simulator = build_simulator(
            assets,
            settings,
            scenario=kwargs["scenario"],
            interval_sec=kwargs["interval_sec"],
            stress_feeders=kwargs["stress_feeders"],
            stress_feeder_ids=kwargs["stress_feeder_ids"],
            seed=kwargs["seed"],
            tz_offset_hours=kwargs["tz_offset_hours"],
        )
        window = resolve_simulation_window(
            n_assets=simulator.asset_count,
            records=kwargs["records"],
            days=kwargs["days"],
            interval_sec=kwargs["interval_sec"],
            end_time=kwargs["end_time"],
        )
        t0 = time.perf_counter()
        last: dict[str, Any] | None = None
        count = 0
        for doc in validate_records(
            simulator.iter_records(window.start, window.steps, window.records), kwargs["validate_sample"]
        ):
            count += 1
            last = doc
        elapsed = max(time.perf_counter() - t0, 1e-9)
        summary = {
            "dry_run": True,
            "scenario": simulator.scenario,
            "assets": simulator.asset_count,
            "records": count,
            "window_start": window.start.isoformat(),
            "window_end": window.end.isoformat(),
            "generation_seconds": round(elapsed, 4),
            "generation_records_per_second": round(count / elapsed, 1),
            "event_counts": dict(simulator.event_counts),
            "stressed_feeders": sorted(simulator.stressed_feeder_ids),
            "trips": len(simulator.trip_log),
            "sample_document": json.loads(json_util.dumps(last)) if last else None,
        }
        print(json.dumps(summary, indent=2, default=str))
        return 0

    with open_target_database(settings, args.in_memory) as db:
        initialize_collections(db, settings)
        assets = load_or_seed_topology(db, settings, seed=args.seed)
        run = run_simulation_ingest(db, settings, assets, **kwargs)
        summary = {
            "scenario": run.simulator.scenario,
            "window_start": run.window.start.isoformat(),
            "window_end": run.window.end.isoformat(),
            "steps": run.window.steps,
            "assets": run.simulator.asset_count,
            "stressed_feeders": sorted(run.simulator.stressed_feeder_ids),
            "event_counts": dict(run.simulator.event_counts),
            "trips": len(run.simulator.trip_log),
            "ingest": run.stats.as_dict(),
        }
        print(json.dumps(summary, indent=2, default=str))
        return 0 if run.stats.failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
