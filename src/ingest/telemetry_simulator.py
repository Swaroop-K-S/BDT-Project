"""High-throughput SCADA/PMU telemetry simulator and batch MongoDB ingester."""

from __future__ import annotations

import argparse
import json
import math
import random
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator, Literal

from pymongo.database import Database

from scripts.seed_topology import generate_hierarchical_topology
from src.config import GridSettings, get_settings
from src.db.connection import (
    close_mongo_client,
    get_database,
    get_telemetry_collection,
    get_topology_collection,
)
from src.logging_utils import configure_logging, get_logger
from src.models import BreakerState, GridAsset, TelemetryMetadata, TelemetryReading

logger = get_logger(__name__)

FaultProfile = Literal["normal", "mixed_stress", "extreme_storm"]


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
        scenarios = [
            "thermal_overload",
            "voltage_sag",
            "frequency_drift",
            "line_trip_cascade",
        ]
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
    end_dt = (end_time or datetime.now(timezone.utc)).astimezone(timezone.utc)
    end_dt = end_dt.replace(microsecond=0)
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


def _meta_batch_sort_key(doc: dict[str, Any]) -> tuple[str, str, str, Any]:
    """Order Time Series documents by metaField first, then timestamp, for bucket locality."""
    meta = doc.get("metadata") or {}
    return (
        str(meta.get("substation_id", "")),
        str(meta.get("feeder_id", "")),
        str(meta.get("asset_id", "")),
        doc.get("timestamp", ""),
    )


def group_batch_by_metafield(docs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Group documents sharing identical Time Series ``metaField`` values consecutively.

    MongoDB Time Series collections pack measurements with the same ``metaField`` into
    compressed column-oriented buckets. Grouping each ``insert_many(..., ordered=False)``
    batch by ``metaField`` minimizes concurrent open buckets and improves compression.
    """
    return sorted(docs, key=_meta_batch_sort_key)


def ingest_telemetry_batches(
    db: Database[dict[str, Any]],
    readings: Iterator[TelemetryReading],
    batch_size: int = 1000,
    settings: GridSettings | None = None,
    group_by_meta: bool = True,
) -> dict[str, Any]:
    """Bulk-insert telemetry readings into MongoDB grid_telemetry Time Series collection."""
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
            payload = group_batch_by_metafield(batch) if group_by_meta else batch
            res = collection.insert_many(payload, ordered=False)
            inserted += len(res.inserted_ids)
            batches_written += 1
            batch.clear()

    if batch:
        payload = group_batch_by_metafield(batch) if group_by_meta else batch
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


def _load_assets_from_db_or_generate(
    db: Database[dict[str, Any]] | None,
    settings: GridSettings,
    seed: int,
) -> list[GridAsset]:
    if db is not None:
        docs = list(get_topology_collection(db=db, settings=settings).find({}, {"_id": 0}))
        if docs:
            return [GridAsset.model_validate(doc) for doc in docs]
        logger.warning(
            "No topology found in MongoDB; falling back to generated hierarchical topology",
            extra={"collection": settings.topology_collection},
        )
    return generate_hierarchical_topology(seed=seed)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Simulate power grid SCADA/PMU telemetry and bulk-ingest into grid_telemetry."
    )
    parser.add_argument("--duration-minutes", type=int, default=30, help="Window length in minutes.")
    parser.add_argument("--interval-seconds", type=int, default=60, help="Sampling interval in seconds.")
    parser.add_argument("--batch-size", type=int, default=1000, help="Documents per insert_many batch.")
    parser.add_argument(
        "--fault-profile",
        choices=["normal", "mixed_stress", "extreme_storm"],
        default="mixed_stress",
        help="Stress/fault scenario profile.",
    )
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed.")
    parser.add_argument("--dry-run", action="store_true", help="Generate and validate without MongoDB writes.")
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(
        level=settings.log_level,
        log_format=args.log_format or settings.log_format,
    )

    if args.dry_run:
        assets = generate_hierarchical_topology(seed=args.seed)
        t0 = time.perf_counter()
        readings = list(
            generate_telemetry_readings(
                assets=assets,
                duration_minutes=args.duration_minutes,
                interval_seconds=args.interval_seconds,
                fault_profile=args.fault_profile,
                nominal_frequency_hz=settings.nominal_frequency_hz,
                seed=args.seed,
            )
        )
        elapsed_s = max(time.perf_counter() - t0, 1e-6)
        summary = {
            "dry_run": True,
            "assets": len(assets),
            "generated_docs": len(readings),
            "fault_profile": args.fault_profile,
            "elapsed_seconds": round(elapsed_s, 4),
            "sample_doc": readings[-1].model_dump(mode="json") if readings else None,
        }
        logger.info("Telemetry dry-run complete", extra={"generated_docs": len(readings)})
        print(json.dumps(summary, indent=2))
        return 0

    try:
        db = get_database(settings)
        assets = _load_assets_from_db_or_generate(db, settings, seed=args.seed)
        readings_iter = generate_telemetry_readings(
            assets=assets,
            duration_minutes=args.duration_minutes,
            interval_seconds=args.interval_seconds,
            fault_profile=args.fault_profile,
            nominal_frequency_hz=settings.nominal_frequency_hz,
            seed=args.seed,
        )
        stats = ingest_telemetry_batches(
            db=db,
            readings=readings_iter,
            batch_size=args.batch_size,
            settings=settings,
        )
        print(json.dumps(stats, indent=2))
        return 0
    finally:
        close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
