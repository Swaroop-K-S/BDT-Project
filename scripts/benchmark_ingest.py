"""Benchmark high-volume telemetry ingestion into the grid_telemetry Time Series collection.

Measures end-to-end ingestion time, records/sec throughput (end-to-end and write-only),
retry behaviour, and prints ``db.command("collStats", "grid_telemetry")`` storage metrics.

Example:
    python -m scripts.benchmark_ingest --records 500000 --days 7 --interval-sec 60 \
        --batch-size 5000 --scenario evening_peak_heatwave
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pymongo.database import Database

from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.connection import get_telemetry_collection
from src.ingest.simulator import (
    IngestionAbortedError,
    SimulationRun,
    add_simulation_arguments,
    load_or_seed_topology,
    open_target_database,
    run_simulation_ingest,
    settings_from_args,
    simulation_kwargs_from_args,
)
from src.logging_utils import configure_logging, get_logger

logger = get_logger(__name__)

_COLLSTATS_KEYS: tuple[str, ...] = (
    "ns",
    "count",
    "size",
    "avgObjSize",
    "storageSize",
    "freeStorageSize",
    "totalIndexSize",
    "totalSize",
    "nindexes",
    "indexSizes",
)
_BYTE_KEYS = frozenset(
    {"size", "avgObjSize", "storageSize", "freeStorageSize", "totalIndexSize", "totalSize", "avgBucketSize"}
)


def _plain(value: Any) -> Any:
    """Convert BSON scalar wrappers (Int64, Decimal128, ...) to JSON-friendly values."""
    if isinstance(value, bool) or value is None or isinstance(value, str):
        return value
    if isinstance(value, (int, float)):
        return value
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    try:
        return int(value)
    except (TypeError, ValueError):
        return str(value)


def collect_storage_metrics(
    db: Database[dict[str, Any]], collection_name: str, document_count: int
) -> dict[str, Any]:
    """Run collStats and extract storage metrics (plus Time Series bucket stats when present)."""
    try:
        raw = db.command("collStats", collection_name)
    except Exception as exc:  # noqa: BLE001 - mock backends / permissions: report, don't crash
        logger.warning("collStats unavailable", extra={"collection": collection_name, "reason": str(exc)})
        return {"available": False, "reason": f"{type(exc).__name__}: {exc}"}

    metrics: dict[str, Any] = {"available": True}
    for key in _COLLSTATS_KEYS:
        if key in raw:
            metrics[key] = _plain(raw[key])
    timeseries = raw.get("timeseries")
    if isinstance(timeseries, dict):
        metrics["timeseries"] = {
            k: _plain(v) for k, v in timeseries.items() if isinstance(_plain(v), (int, float, str, bool))
        }

    size = metrics.get("size")
    storage = metrics.get("storageSize")
    total = metrics.get("totalSize")
    metrics["document_count"] = document_count
    if isinstance(size, (int, float)) and isinstance(storage, (int, float)) and storage > 0:
        metrics["compression_ratio"] = round(size / storage, 2)
    if isinstance(storage, (int, float)) and document_count > 0:
        metrics["storage_bytes_per_record"] = round(storage / document_count, 2)
    if isinstance(total, (int, float)) and document_count > 0:
        metrics["total_bytes_per_record"] = round(total / document_count, 2)
    return metrics


def build_report(
    *,
    run: SimulationRun,
    settings: GridSettings,
    total_seconds: float,
    count_before: int,
    count_after: int,
    storage: dict[str, Any],
    backend: str,
) -> dict[str, Any]:
    stats = run.stats.as_dict()
    total = max(total_seconds, 1e-9)
    return {
        "benchmarked_at": datetime.now(timezone.utc).isoformat(),
        "backend": backend,
        "database": settings.mongodb_db,
        "collection": settings.telemetry_collection,
        "scenario": run.simulator.scenario,
        "stressed_feeders": sorted(run.simulator.stressed_feeder_ids),
        "assets": run.simulator.asset_count,
        "window": {
            "start": run.window.start.isoformat(),
            "end": run.window.end.isoformat(),
            "steps": run.window.steps,
            "interval_sec": run.window.interval_sec,
        },
        "records_requested": run.window.records,
        "ingest": stats,
        "total_seconds": round(total_seconds, 4),
        "records_per_second": round(run.stats.inserted / total, 1),
        "collection_count_before": count_before,
        "collection_count_after": count_after,
        "collection_count_delta": count_after - count_before,
        "event_counts": dict(run.simulator.event_counts),
        "breaker_trips": len(run.simulator.trip_log),
        "storage": storage,
    }


def _human_bytes(value: Any) -> str:
    if not isinstance(value, (int, float)):
        return str(value)
    size = float(value)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(size) < 1024.0 or unit == "TiB":
            return f"{size:,.1f} {unit}" if unit != "B" else f"{int(size):,} B"
        size /= 1024.0
    return f"{size:,.1f} TiB"


def render_report(report: dict[str, Any]) -> str:
    ingest = report["ingest"]
    window = report["window"]
    lines = [
        "=" * 78,
        " Grid Telemetry Ingestion Benchmark",
        "=" * 78,
        f" Backend / target   : {report['backend']}  {report['database']}.{report['collection']}",
        f" Scenario           : {report['scenario']}"
        + (f"  (stressed feeders: {', '.join(report['stressed_feeders'])})" if report["stressed_feeders"] else ""),
        f" Window (UTC)       : {window['start']} -> {window['end']}",
        f"                      {window['steps']:,} steps x {window['interval_sec']}s x {report['assets']} assets",
        f" Records requested  : {report['records_requested']:,}",
        f" Records inserted   : {ingest['inserted']:,}   failed: {ingest['failed']:,}",
        f" Batches            : {ingest['batches']:,}   retried batches: {ingest['retried_batches']}"
        f"   retry attempts: {ingest['retry_attempts']}   ambiguous retries: {ingest['ambiguous_retries']}",
        f" Total time         : {report['total_seconds']:.3f} s"
        f"   (generation {ingest['generation_seconds']:.3f} s, write {ingest['write_seconds']:.3f} s)",
        f" Throughput         : {report['records_per_second']:,.1f} records/s end-to-end"
        f"   |   {ingest['write_records_per_second']:,.1f} records/s write-only",
        f" Collection count   : {report['collection_count_before']:,} -> {report['collection_count_after']:,}"
        f"  (+{report['collection_count_delta']:,})",
        " Event flags        : "
        + ", ".join(f"{k}={v:,}" for k, v in sorted(report["event_counts"].items())),
        f" Breaker trips      : {report['breaker_trips']}",
        "-" * 78,
        f' db.command("collStats", "{report["collection"]}")',
        "-" * 78,
    ]
    storage = report["storage"]
    if not storage.get("available"):
        lines.append(f" collStats unavailable: {storage.get('reason')}")
    else:
        for key in (*_COLLSTATS_KEYS, "document_count", "compression_ratio", "storage_bytes_per_record", "total_bytes_per_record"):
            if key not in storage or key == "indexSizes":
                continue
            value = storage[key]
            shown = f"{_human_bytes(value)}  ({value:,} bytes)" if key in _BYTE_KEYS and isinstance(value, (int, float)) else value
            lines.append(f" {key:<26}: {shown}")
        for name, size in (storage.get("indexSizes") or {}).items():
            lines.append(f"   index {name:<36}: {_human_bytes(size)}")
        timeseries = storage.get("timeseries") or {}
        if timeseries:
            lines.append(" timeseries:")
            for key, value in timeseries.items():
                shown = _human_bytes(value) if key in _BYTE_KEYS else value
                lines.append(f"   {key:<40}: {shown}")
    lines.append("=" * 78)
    return "\n".join(lines)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Benchmark bulk ingestion throughput and storage for grid_telemetry."
    )
    add_simulation_arguments(parser)
    output = parser.add_argument_group("output")
    output.add_argument("--json", action="store_true", help="Print the report as JSON instead of text.")
    output.add_argument("--json-out", type=str, default=None, help="Also write the JSON report to this path.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = settings_from_args(args)
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)
    kwargs = simulation_kwargs_from_args(args)
    backend = "mongomock" if args.in_memory else "mongodb"

    with open_target_database(settings, args.in_memory) as db:
        initialize_collections(db, settings)
        assets = load_or_seed_topology(db, settings, seed=args.seed)
        telemetry = get_telemetry_collection(db=db, settings=settings)
        count_before = telemetry.count_documents({})

        wall_start = time.perf_counter()
        try:
            run = run_simulation_ingest(db, settings, assets, **kwargs)
        except IngestionAbortedError as exc:
            logger.error("Benchmark aborted", extra={"reason": str(exc)})
            print(f"Benchmark aborted: {exc}")
            return 2
        total_seconds = time.perf_counter() - wall_start

        count_after = telemetry.count_documents({})
        storage = collect_storage_metrics(db, settings.telemetry_collection, count_after)
        report = build_report(
            run=run,
            settings=settings,
            total_seconds=total_seconds,
            count_before=count_before,
            count_after=count_after,
            storage=storage,
            backend=backend,
        )

    rendered_json = json.dumps(report, indent=2, default=str)
    if args.json_out:
        out_path = Path(args.json_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(rendered_json + "\n", encoding="utf-8")
    print(rendered_json if args.json else render_report(report))
    return 0 if run.stats.failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
