"""Big Data ingestion throughput and aggregation latency benchmark suite."""

from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timedelta, timezone
from typing import Any

from scripts.seed_topology import generate_hierarchical_topology, seed_topology
from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.connection import close_mongo_client, get_mongo_client, get_telemetry_collection
from src.ingest.telemetry_simulator import generate_telemetry_readings, ingest_telemetry_batches
from src.logging_utils import configure_logging, get_logger
from src.risk.aggregator import run_risk_aggregation

logger = get_logger(__name__)


def run_benchmark(
    db: Any,
    settings: GridSettings,
    *,
    substations_per_zone: int = 1,
    duration_minutes: int = 30,
    interval_seconds: int = 30,
    batch_sizes: list[int] | None = None,
    seed: int = 42,
) -> dict[str, Any]:
    """Benchmark telemetry bulk ingestion across batch sizes and measure risk aggregation latency."""
    sizes = batch_sizes or [250, 1000, 5000]
    end_time = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    start_time = end_time - timedelta(minutes=duration_minutes)

    initialize_collections(db, settings)
    assets = generate_hierarchical_topology(
        substations_per_zone=substations_per_zone,
        seed=seed,
        as_of=end_time,
    )
    seed_topology(db, assets, settings)

    t_gen0 = time.perf_counter()
    materialized = list(
        generate_telemetry_readings(
            assets=assets,
            duration_minutes=duration_minutes,
            interval_seconds=interval_seconds,
            end_time=end_time,
            fault_profile="mixed_stress",
            nominal_frequency_hz=settings.nominal_frequency_hz,
            seed=seed,
        )
    )
    gen_elapsed = max(time.perf_counter() - t_gen0, 1e-6)

    telem_coll = get_telemetry_collection(db, settings)
    batch_results: list[dict[str, Any]] = []
    for batch_size in sizes:
        telem_coll.delete_many({})
        stats = ingest_telemetry_batches(
            db=db,
            readings=iter(materialized),
            batch_size=batch_size,
            settings=settings,
        )
        batch_results.append(
            {
                "batch_size": batch_size,
                "inserted_docs": stats["inserted_docs"],
                "elapsed_seconds": stats["elapsed_seconds"],
                "docs_per_second": stats["docs_per_second"],
            }
        )

    t_agg1 = time.perf_counter()
    agg_first = run_risk_aggregation(
        db=db,
        window_start=start_time,
        window_end=end_time,
        settings=settings,
        mode="auto",
    )
    agg_first_ms = round((time.perf_counter() - t_agg1) * 1000.0, 2)

    t_agg2 = time.perf_counter()
    agg_second = run_risk_aggregation(
        db=db,
        window_start=start_time,
        window_end=end_time,
        settings=settings,
        mode="auto",
    )
    agg_second_ms = round((time.perf_counter() - t_agg2) * 1000.0, 2)

    best_batch = max(batch_results, key=lambda r: r["docs_per_second"])
    report = {
        "backend": "mongomock" if type(db).__module__.startswith("mongomock") else "mongodb",
        "total_assets": len(assets),
        "total_telemetry_docs": len(materialized),
        "generation_seconds": round(gen_elapsed, 4),
        "generation_docs_per_second": round(len(materialized) / gen_elapsed, 1),
        "ingestion_by_batch_size": batch_results,
        "best_batch_size": best_batch["batch_size"],
        "peak_ingest_docs_per_second": best_batch["docs_per_second"],
        "risk_aggregation": {
            "mode": agg_first["mode"],
            "snapshots_written": agg_first["snapshots_written"],
            "first_run_ms": agg_first_ms,
            "idempotent_rerun_ms": agg_second_ms,
            "idempotent_count_match": (
                agg_first["snapshots_written"] == agg_second["snapshots_written"]
            ),
        },
    }
    logger.info("Benchmark completed", extra={"peak_ingest_dps": report["peak_ingest_docs_per_second"]})
    return report


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Benchmark MongoDB telemetry ingestion throughput and risk aggregation latency."
    )
    parser.add_argument("--substations-per-zone", type=int, default=1, help="Substations per zone (x3 zones).")
    parser.add_argument("--duration-minutes", type=int, default=30, help="Simulated window length in minutes.")
    parser.add_argument("--interval-seconds", type=int, default=30, help="Sampling interval in seconds.")
    parser.add_argument("--batch-sizes", type=str, default="250,1000,5000", help="Comma-separated batch sizes.")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed.")
    parser.add_argument("--in-memory", action="store_true", help="Run against in-memory mongomock.")
    parser.add_argument("--output-json", type=str, default=None, help="Optional JSON report path.")
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(
        level=settings.log_level,
        log_format=args.log_format or settings.log_format,
    )
    batch_sizes = [int(x.strip()) for x in args.batch_sizes.split(",") if x.strip()]

    mock_client: Any = None
    try:
        if args.in_memory:
            import mongomock

            mock_client = mongomock.MongoClient(tz_aware=True)
            db = mock_client[f"{settings.mongodb_db}_bench"]
        else:
            client = get_mongo_client(settings)
            db = client[f"{settings.mongodb_db}_bench"]

        report = run_benchmark(
            db=db,
            settings=settings,
            substations_per_zone=args.substations_per_zone,
            duration_minutes=args.duration_minutes,
            interval_seconds=args.interval_seconds,
            batch_sizes=batch_sizes,
            seed=args.seed,
        )
        rendered = json.dumps(report, indent=2)
        if args.output_json:
            with open(args.output_json, "w", encoding="utf-8") as fh:
                fh.write(rendered + "\n")
        print(rendered)
        return 0
    finally:
        if mock_client is not None:
            mock_client.close()
        else:
            close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
