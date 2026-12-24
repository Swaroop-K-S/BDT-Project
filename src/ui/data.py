"""Data loaders, KPI aggregators, live provenance readers, and pipeline triggers for ADMS UI."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from scripts.run_pipeline import run_end_to_end_pipeline
from scripts.run_realtime import (
    ensure_realtime_bootstrap,
    run_realtime_cycle,
    set_control_state,
)
from scripts.seed_topology import (
    generate_hierarchical_topology,
    generate_oncall_contacts,
    seed_oncall_contacts,
    seed_topology,
)
from src.alerts.incident_manager import ACTIVE_INCIDENT_STATUSES
from src.alerts.notifiers import NtfyNotifier
from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.connection import (
    get_database,
    get_external_feeds_collection,
    get_incidents_collection,
    get_risk_snapshots_collection,
    get_telemetry_collection,
    get_topology_collection,
)
from src.db.mirrored_store import MirroredDatabase
from src.ingest.live_grid_feeds import (
    KptclSldcCollector,
    OpenMeteoWeatherCollector,
    collect_live_grid_feeds,
)
from src.ingest.osm_topology import (
    build_osm_hierarchical_topology,
    fetch_osm_bengaluru_substations,
)
from src.ingest.simulator import (
    FaultProfile,
    generate_telemetry_readings,
    ingest_telemetry_batches,
)
from src.logging_utils import get_logger
from src.risk.cascading_risk import propagate_cascading_risk
from src.risk.risk_runner import run_risk_pipeline
from src.ui.styles import format_incident_badge, format_risk_badge, now_ist_str

logger = get_logger(__name__)

KPTCL_POLL_INTERVAL_SECONDS = 60.0
OPEN_METEO_POLL_INTERVAL_SECONDS = 900.0
UNIFIED_STORAGE_MODE = "Unified (Atlas + RAM Backup)"


def create_live_feed_collectors(*, offline_only: bool = False) -> tuple[KptclSldcCollector, OpenMeteoWeatherCollector]:
    """Create session-scoped collectors honoring authentic upstream cadences (KPTCL 60s, Open-Meteo 15m)."""
    return (
        KptclSldcCollector(
            poll_interval_seconds=KPTCL_POLL_INTERVAL_SECONDS,
            timeout_seconds=5.0,
            offline_only=offline_only,
        ),
        OpenMeteoWeatherCollector(
            ttl_seconds=OPEN_METEO_POLL_INTERVAL_SECONDS,
            timeout_seconds=5.0,
            offline_only=offline_only,
        ),
    )


def create_unified_mirrored_database(
    settings: GridSettings,
    *,
    live_reachable: bool,
    fault_profile: FaultProfile = "mixed_stress",
    use_real_osm: bool = True,
    use_live_feeds: bool = True,
    kptcl_collector: KptclSldcCollector | None = None,
    weather_collector: OpenMeteoWeatherCollector | None = None,
) -> MirroredDatabase:
    """Create a single unified MirroredDatabase combining MongoDB Atlas Primary + In-Memory Hot Backup.

    When ``live_reachable=True``, attaches live MongoDB as primary, creates an in-memory ``mongomock``
    hot mirror, and hydrates the mirror from existing primary documents so both stay in sync.
    When ``live_reachable=False``, boots the in-memory hot backup immediately so the UI stays 100% online.
    """
    if live_reachable:
        primary_db = get_database(settings)
        unified = MirroredDatabase(primary_db=primary_db, db_name=settings.mongodb_db)
        unified.hydrate_mirror_from_primary(settings)
        return unified

    demo_db, _ = build_demo_database(
        fault_profile=fault_profile,
        settings=settings,
        use_real_osm=use_real_osm,
        use_live_feeds=use_live_feeds,
        kptcl_collector=kptcl_collector,
        weather_collector=weather_collector,
    )
    return MirroredDatabase(primary_db=None, mirror_db=demo_db, db_name=settings.mongodb_db)


_PROJECT_ROOT = Path(__file__).resolve().parents[2]
_TIER_TO_LEVEL: dict[str, str] = {
    "CRITICAL": "CRITICAL",
    "HIGH": "HIGH",
    "MODERATE": "WATCH",
    "LOW": "NORMAL",
}


def is_mongodb_uri_configured(settings: GridSettings) -> bool:
    """Return True when MONGODB_URI (or GRID_MONGO_URI) is explicitly configured in env/.env."""
    return bool(settings.mongodb_uri is not None and settings.mongodb_uri.get_secret_value().strip())


def can_trigger_live_actions(source_mode: str, live_reachable: bool) -> bool:
    """Enable dispatch controls for Unified Dual-Write, Demo Mode, or a live MongoDB connection."""
    return source_mode in {"In-Memory Demo", UNIFIED_STORAGE_MODE} or bool(live_reachable)


def get_cold_start_status(db: Any, settings: GridSettings) -> dict[str, Any]:
    """Inspect managed collection document counts to provide accurate cold-start guidance."""
    existing = set(db.list_collection_names())
    counts = {
        "grid_topology": (
            get_topology_collection(db, settings).count_documents({})
            if settings.topology_collection in existing
            else 0
        ),
        "grid_telemetry": (
            get_telemetry_collection(db, settings).count_documents({})
            if settings.telemetry_collection in existing
            else 0
        ),
        "risk_snapshots": (
            get_risk_snapshots_collection(db, settings).count_documents({})
            if settings.risk_collection in existing
            else 0
        ),
        "grid_incidents": (
            get_incidents_collection(db, settings).count_documents({})
            if settings.incidents_collection in existing
            else 0
        ),
    }
    return {
        "counts": counts,
        "needs_topology": counts["grid_topology"] == 0,
        "needs_telemetry": counts["grid_telemetry"] == 0,
        "needs_risk": counts["risk_snapshots"] == 0,
        "is_cold_start": counts["risk_snapshots"] == 0,
    }


def _build_ui_topology(
    *,
    use_real_osm: bool,
    seed: int,
    as_of: datetime,
    max_substations: int = 6,
) -> list[Any]:
    """Build real OSM Bengaluru KPTCL/BESCOM topology (falling back to synthetic model safely)."""
    if use_real_osm:
        try:
            subs, topo_src = fetch_osm_bengaluru_substations(offline_only=True)
            if subs:
                return build_osm_hierarchical_topology(
                    subs,
                    max_substations=max_substations,
                    feeders_33kv_per_sub=1,
                    feeders_11kv_per_33kv=2,
                    transformers_per_11kv=3,
                    seed=seed,
                    as_of=as_of,
                    topology_source=topo_src,
                )
        except Exception as exc:
            logger.warning("Real OSM topology unavailable; using synthetic Bengaluru model", extra={"reason": str(exc)})
    return generate_hierarchical_topology(seed=seed, as_of=as_of)


def _overlay_live_feeds_on_readings(
    readings: list[Any],
    bundle: Any,
    *,
    nominal_frequency_hz: float,
) -> list[Any]:
    """Anchor TelemetryReading frequency and top-oil temperature to live KPTCL SLDC + Open-Meteo feeds."""
    if bundle is None or not readings:
        return readings
    kptcl = bundle.kptcl
    weather_map = bundle.weather_by_substation or {}
    live_freq = float(kptcl.grid_freq_hz or nominal_frequency_hz)
    freq_offset = live_freq - nominal_frequency_hz
    default_amb = float(bundle.avg_ambient_c)
    nominal_amb = 31.0

    enriched: list[Any] = []
    for doc in readings:
        if isinstance(doc, dict):
            item = dict(doc)
            meta = item.get("metadata") or {}
            sid = str(meta.get("substation_id", ""))
            w = weather_map.get(sid)
            amb = float(w.temperature_c) if w is not None else default_amb
            old_amb = float(item.get("ambient_temp_c") or nominal_amb)
            item["ambient_temp_c"] = round(amb, 2)
            if item.get("oil_temp_c") is not None:
                item["oil_temp_c"] = round(float(item["oil_temp_c"]) + (amb - old_amb) * 0.65, 2)
            if item.get("frequency_hz") is not None:
                item["frequency_hz"] = round(float(item["frequency_hz"]) + freq_offset, 4)
            enriched.append(item)
        else:
            # TelemetryReading Pydantic model (extra="forbid")
            sid = str(doc.metadata.substation_id)
            w = weather_map.get(sid)
            amb = float(w.temperature_c) if w is not None else default_amb
            new_oil = round(max(-40.0, min(220.0, float(doc.oil_temp_c) + (amb - nominal_amb) * 0.65)), 2)
            new_freq = round(max(45.0, min(65.0, float(doc.frequency_hz) + freq_offset)), 4)
            enriched.append(doc.model_copy(update={"oil_temp_c": new_oil, "frequency_hz": new_freq}))
    return enriched


def build_demo_database(
    fault_profile: FaultProfile = "mixed_stress",
    duration_minutes: int = 30,
    seed: int = 42,
    settings: GridSettings | None = None,
    *,
    use_real_osm: bool = False,
    use_live_feeds: bool = False,
    kptcl_collector: KptclSldcCollector | None = None,
    weather_collector: OpenMeteoWeatherCollector | None = None,
) -> tuple[Any, dict[str, Any]]:
    """Spin up an in-memory mongomock database populated with a full risk pipeline run.

    When ``use_real_osm=True``, anchors topology to real Bengaluru KPTCL/BESCOM OSM substations.
    When ``use_live_feeds=True``, polls live KPTCL SLDC (60s SCADA cadence) and Open-Meteo
    Bengaluru weather (15m cadence) and grounds telemetry/provenance in those live external feeds.
    """
    import mongomock

    cfg = settings or GridSettings()
    client = mongomock.MongoClient(tz_aware=True)
    db = client[cfg.mongodb_db]
    initialize_collections(db, cfg)

    end_time = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    assets = _build_ui_topology(use_real_osm=use_real_osm, seed=seed, as_of=end_time)
    seed_topology(db, assets, cfg)
    seed_oncall_contacts(db, generate_oncall_contacts(assets, cfg, as_of=end_time), cfg)

    live_bundle = None
    if use_live_feeds:
        try:
            live_bundle = collect_live_grid_feeds(
                db,
                assets,
                settings=cfg,
                kptcl_collector=kptcl_collector,
                weather_collector=weather_collector,
                now=end_time,
                offline_only=False,
            )
        except Exception as exc:
            logger.warning("Live external feed fetch failed during demo bootstrap", extra={"reason": str(exc)})

    readings = generate_telemetry_readings(
        assets=assets,
        duration_minutes=duration_minutes,
        interval_seconds=60,
        end_time=end_time,
        fault_profile=fault_profile,
        nominal_frequency_hz=cfg.nominal_frequency_hz,
        seed=seed,
    )
    if live_bundle is not None:
        readings = _overlay_live_feeds_on_readings(
            readings,
            live_bundle,
            nominal_frequency_hz=cfg.nominal_frequency_hz,
        )

    ingest_telemetry_batches(db, readings, batch_size=500, settings=cfg)
    risk_summary = run_risk_pipeline(
        db=db,
        window_minutes=duration_minutes,
        as_of=end_time,
        rolling_window_minutes=min(15, max(5, duration_minutes // 2)),
        mode="python_fallback",
        settings=cfg,
    )
    casc_summary = _safe_propagate_cascading(db, cfg)
    return db, {
        "aggregation": risk_summary,
        "incidents": risk_summary.get("incidents", {}),
        "cascading": casc_summary,
        "live_feed_status": live_bundle.overall_status if live_bundle is not None else "OFFLINE",
    }


def _safe_propagate_cascading(db: Any, settings: GridSettings) -> dict[str, Any]:
    """Run hierarchical cascading risk propagation safely without breaking caller workflows."""
    try:
        return propagate_cascading_risk(db, persist=True, settings=settings)
    except Exception as exc:
        logger.warning("Cascading risk propagation skipped", extra={"reason": str(exc)})
        return {"evaluated_assets": 0, "elevated_upstream_assets": 0, "persisted": False}


def bootstrap_live_atlas_database(
    db: Any,
    settings: GridSettings,
    *,
    fault_profile: FaultProfile = "mixed_stress",
    duration_minutes: int = 30,
    use_real_osm: bool = True,
    use_live_feeds: bool = True,
    updated_by: str = "control-room",
    kptcl_collector: KptclSldcCollector | None = None,
    weather_collector: OpenMeteoWeatherCollector | None = None,
) -> dict[str, Any]:
    """Initialize native MongoDB Time Series collections, real OSM Bengaluru topology, live feeds, and risk snapshots."""
    try:
        init_res = initialize_collections(db, settings)
        now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
        assets = _build_ui_topology(use_real_osm=use_real_osm, seed=42, as_of=now)
        seed_topology(db, assets, settings)
        seed_oncall_contacts(db, generate_oncall_contacts(assets, settings, as_of=now), settings)
        set_control_state(
            db,
            scenario_mode="normal",
            target_feeder_id=None,
            updated_by=updated_by,
            settings=settings,
        )

        live_bundle = None
        if use_live_feeds:
            try:
                live_bundle = collect_live_grid_feeds(
                    db,
                    assets,
                    settings=settings,
                    kptcl_collector=kptcl_collector,
                    weather_collector=weather_collector,
                    now=now,
                    offline_only=False,
                )
            except Exception as exc:
                logger.warning("Live external feed fetch failed during Atlas bootstrap", extra={"reason": str(exc)})

        readings = generate_telemetry_readings(
            assets=assets,
            duration_minutes=duration_minutes,
            interval_seconds=60,
            end_time=now,
            fault_profile=fault_profile,
            nominal_frequency_hz=settings.nominal_frequency_hz,
            seed=42,
        )
        if live_bundle is not None:
            readings = _overlay_live_feeds_on_readings(
                readings,
                live_bundle,
                nominal_frequency_hz=settings.nominal_frequency_hz,
            )

        ingest_res = ingest_telemetry_batches(db, readings, batch_size=1000, settings=settings)
        risk_res = run_risk_pipeline(
            db=db,
            window_minutes=duration_minutes,
            as_of=now,
            rolling_window_minutes=min(15, max(5, duration_minutes // 2)),
            mode="auto",
            settings=settings,
        )
        casc_res = _safe_propagate_cascading(db, settings)
        return {
            "ok": True,
            "timeseries_native": bool(init_res.get("timeseries_native", False)),
            "assets_seeded": len(assets),
            "telemetry_inserted": int(ingest_res.get("inserted_docs", 0)),
            "snapshots_written": int(risk_res.get("snapshots_written", 0)),
            "risk_mode": str(risk_res.get("mode", "auto")),
            "risk_level_counts": risk_res.get("risk_level_counts", {}),
            "elevated_upstream_assets": int(casc_res.get("elevated_upstream_assets", 0)),
            "live_feed_status": live_bundle.overall_status if live_bundle is not None else "OFFLINE",
        }
    except Exception as exc:
        logger.exception("Live MongoDB Atlas bootstrap failed")
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}


def reset_demo_state(
    db: Any,
    settings: GridSettings,
    *,
    fault_profile: FaultProfile = "normal",
    duration_minutes: int = 30,
    seed: int = 42,
    updated_by: str = "control-room",
    use_real_osm: bool = False,
    use_live_feeds: bool = False,
    kptcl_collector: KptclSldcCollector | None = None,
    weather_collector: OpenMeteoWeatherCollector | None = None,
) -> dict[str, Any]:
    """Clear stale incidents & snapshots, refresh Bengaluru topology, and run a clean baseline."""
    initialize_collections(db, settings)
    inc_deleted = get_incidents_collection(db, settings).delete_many({}).deleted_count
    snap_deleted = get_risk_snapshots_collection(db, settings).delete_many({}).deleted_count

    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    assets = _build_ui_topology(use_real_osm=use_real_osm, seed=seed, as_of=now)
    get_topology_collection(db, settings).delete_many({})
    seed_topology(db, assets, settings)
    seed_oncall_contacts(db, generate_oncall_contacts(assets, settings, as_of=now), settings)
    set_control_state(
        db,
        scenario_mode="normal",
        target_feeder_id=None,
        updated_by=updated_by,
        settings=settings,
    )

    live_bundle = None
    if use_live_feeds:
        try:
            live_bundle = collect_live_grid_feeds(
                db,
                assets,
                settings=settings,
                kptcl_collector=kptcl_collector,
                weather_collector=weather_collector,
                now=now,
                offline_only=False,
            )
        except Exception as exc:
            logger.warning("Live external feed fetch failed during reset", extra={"reason": str(exc)})

    readings = generate_telemetry_readings(
        assets=assets,
        duration_minutes=duration_minutes,
        interval_seconds=60,
        end_time=now,
        fault_profile=fault_profile,
        nominal_frequency_hz=settings.nominal_frequency_hz,
        seed=seed,
    )
    if live_bundle is not None:
        readings = _overlay_live_feeds_on_readings(
            readings,
            live_bundle,
            nominal_frequency_hz=settings.nominal_frequency_hz,
        )
    ingest_res = ingest_telemetry_batches(db, readings, batch_size=1000, settings=settings)
    risk_res = run_risk_pipeline(
        db=db,
        window_minutes=duration_minutes,
        as_of=now,
        rolling_window_minutes=min(15, max(5, duration_minutes // 2)),
        mode="auto",
        settings=settings,
    )
    casc_res = _safe_propagate_cascading(db, settings)
    return {
        "ok": True,
        "incidents_cleared": int(inc_deleted),
        "snapshots_cleared": int(snap_deleted),
        "assets_refreshed": len(assets),
        "telemetry_inserted": int(ingest_res.get("inserted_docs", 0)),
        "risk_level_counts": risk_res.get("risk_level_counts", {}),
        "elevated_upstream_assets": int(casc_res.get("elevated_upstream_assets", 0)),
        "live_feed_status": live_bundle.overall_status if live_bundle is not None else "OFFLINE",
    }


def sync_live_grid_feeds_now(
    db: Any,
    settings: GridSettings,
    *,
    offline_only: bool = False,
    kptcl_collector: KptclSldcCollector | None = None,
    weather_collector: OpenMeteoWeatherCollector | None = None,
    force_refresh: bool = False,
) -> dict[str, Any]:
    """Poll KPTCL SLDC (60s cadence) + Open-Meteo (15m cadence) and run one live hybrid risk cycle."""
    try:
        if force_refresh:
            if kptcl_collector is not None:
                kptcl_collector.clear_cache()
            if weather_collector is not None:
                weather_collector.clear_cache()
        assets = ensure_realtime_bootstrap(db, settings)
        cycle = run_realtime_cycle(
            db,
            assets,
            settings=settings,
            window_minutes=1,
            mode="live_hybrid",
            kptcl_collector=kptcl_collector,
            weather_collector=weather_collector,
            offline_only=offline_only,
        )
        _safe_propagate_cascading(db, settings)
        ext = cycle.get("external_feeds") or {}
        rlc = cycle.get("risk_level_counts") or {}
        scored_count = sum(int(v) for v in rlc.values()) if rlc else int(cycle.get("telemetry_ingested", 0))
        return {
            "ok": True,
            "feed_status": str(ext.get("feed_status", "CACHED")),
            "state_demand_mw": ext.get("state_demand_mw"),
            "bescom_mw": ext.get("bescom_mw"),
            "grid_freq_hz": ext.get("grid_freq_hz"),
            "avg_ambient_c": ext.get("avg_ambient_c"),
            "snapshots_written": scored_count,
            "cycle": cycle,
        }
    except Exception as exc:
        logger.exception("Live grid feed sync failed")
        return {
            "ok": False,
            "feed_status": "ERROR",
            "error": f"{type(exc).__name__}: {exc}",
        }


def load_kptcl_history_df(db: Any, settings: GridSettings, *, limit: int = 120) -> Any:
    """Return genuine chronological KPTCL SLDC snapshots stored in external_grid_feeds."""
    import pandas as pd

    try:
        docs = list(
            get_external_feeds_collection(db, settings)
            .find({"source": "kptcl_sldc"}, {"_id": 0})
            .sort("timestamp", -1)
            .limit(max(1, int(limit)))
        )
    except Exception:
        return pd.DataFrame()
    if not docs:
        return pd.DataFrame()
    docs.reverse()
    rows: list[dict[str, Any]] = []
    for d in docs:
        p = d.get("payload") or {}
        if not isinstance(p, dict):
            continue
        rows.append(
            {
                "timestamp": d.get("timestamp"),
                "status": str(d.get("status", "CACHED")).upper(),
                "state_demand_mw": float(p["state_demand_mw"]) if p.get("state_demand_mw") is not None else None,
                "bescom_mw": float(p["bescom_mw"]) if p.get("bescom_mw") is not None else None,
                "ncep_renewables_mw": float(p["ncep_renewables_mw"]) if p.get("ncep_renewables_mw") is not None else None,
                "grid_freq_hz": float(p["grid_freq_hz"]) if p.get("grid_freq_hz") is not None else None,
                "ui_deviation_mw": float(p["ui_deviation_mw"]) if p.get("ui_deviation_mw") is not None else None,
            }
        )
    if not rows:
        return pd.DataFrame()
    return pd.DataFrame(rows).dropna(subset=["timestamp"]).sort_values("timestamp").reset_index(drop=True)


def send_test_ntfy_alert(
    settings: GridSettings,
    *,
    topic: str | None = None,
    live_push: bool | None = None,
) -> dict[str, Any]:
    """Dispatch a synthetic test push notification via NtfyNotifier to verify phone delivery."""
    use_live = settings.ntfy_enabled if live_push is None else bool(live_push)
    notifier = NtfyNotifier(settings=settings, dry_run=not use_live, timeout_seconds=8.0)
    target_topic = (topic or settings.ntfy_tier1_topic).strip()
    now_iso = now_ist_str()
    test_incident = {
        "incident_id": f"INC-TEST-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}",
        "asset_id": "TX-IND-01-0101-01",
        "asset_name": "Peenya Industrial 1600kVA Transformer #1",
        "substation_id": "SUB-IND-01",
        "feeder_id": "FDR11-IND-01-01-01",
        "zone_type": "industrial",
        "risk_level": "HIGH",
        "risk_score": 76.4,
        "status": "OPEN",
        "escalation_level": 1,
        "triggered_reasons": [f"ADMS Control Room push verification test at {now_iso}"],
        "recommended_action": "No field action needed; confirms ntfy phone alert delivery.",
    }
    test_contact = {
        "contact_id": "ONCALL-TEST-T1",
        "tier": 1,
        "name": "ADMS Verification",
        "ntfy_topic": target_topic,
        "email": settings.oncall_tier1_email,
    }
    return notifier.send(
        test_incident,
        test_contact,
        event_type="open",
        reason="Test notification triggered from ADMS Control Room L3 panel.",
    )


def get_live_collection_stats(db: Any, settings: GridSettings) -> dict[str, Any]:
    """Collect live MongoDB collStats, dbStats, index counts, and Change Stream capability (parallelized)."""
    from concurrent.futures import ThreadPoolExecutor

    managed = [
        ("grid_telemetry", settings.telemetry_collection, True),
        ("risk_snapshots", settings.risk_collection, False),
        ("grid_topology", settings.topology_collection, False),
        ("grid_incidents", settings.incidents_collection, False),
        ("oncall_contacts", settings.oncall_collection, False),
    ]
    existing = set(db.list_collection_names())

    def _inspect_collection(item: tuple[str, str, bool]) -> tuple[str, dict[str, Any]]:
        label, coll_name, is_ts = item
        if coll_name not in existing:
            return label, {
                "collection": coll_name,
                "kind": "Time Series" if is_ts else "Standard",
                "documents": 0,
                "logical_size_bytes": 0,
                "storage_size_bytes": 0,
                "index_size_bytes": 0,
                "index_count": 0,
                "compression_ratio": None,
                "bytes_per_doc": None,
                "bucket_count": None,
                "live_collstats": False,
            }

        coll = db[coll_name]
        logical_bytes: int | None = None
        storage_bytes: int | None = None
        index_bytes: int | None = None
        bucket_count: int | None = None
        idx_count = 0
        live_ok = False
        doc_count: int | None = None

        try:
            raw = db.command("collStats", coll_name)
            live_ok = True
            logical_bytes = int(raw.get("size", 0))
            storage_bytes = int(raw.get("storageSize", 0))
            index_bytes = int(raw.get("totalIndexSize", 0))
            if raw.get("nindexes") is not None:
                idx_count = int(raw["nindexes"])
            if raw.get("count") is not None and not is_ts:
                doc_count = int(raw["count"])
            ts_info = raw.get("timeseries")
            if isinstance(ts_info, dict) and ts_info.get("bucketCount") is not None:
                bucket_count = int(ts_info["bucketCount"])
        except Exception:
            pass

        if doc_count is None:
            try:
                doc_count = int(coll.estimated_document_count())
            except Exception:
                doc_count = int(coll.count_documents({}))

        if idx_count == 0:
            try:
                idx_count = len(list(coll.list_indexes()))
            except Exception:
                idx_count = 0

        if not live_ok:
            sample_docs = list(coll.find({}, {"_id": 0}).limit(50))
            if sample_docs and doc_count > 0:
                avg_doc_bytes = (
                    sum(len(json.dumps(d, default=str).encode("utf-8")) for d in sample_docs)
                    / len(sample_docs)
                )
                logical_bytes = int(avg_doc_bytes * doc_count)
                storage_bytes = int(logical_bytes * (0.28 if is_ts else 0.65))
                index_bytes = int(logical_bytes * 0.12)
            else:
                logical_bytes = 0
                storage_bytes = 0
                index_bytes = 0

        ratio = (
            round(logical_bytes / storage_bytes, 2)
            if logical_bytes and storage_bytes and storage_bytes > 0
            else None
        )
        bytes_per_doc = (
            round(storage_bytes / doc_count, 2)
            if storage_bytes is not None and doc_count > 0
            else None
        )
        return label, {
            "collection": coll_name,
            "kind": "Time Series" if is_ts else "Standard",
            "documents": doc_count,
            "logical_size_bytes": logical_bytes,
            "storage_size_bytes": storage_bytes,
            "index_size_bytes": index_bytes,
            "index_count": idx_count,
            "compression_ratio": ratio,
            "bytes_per_doc": bytes_per_doc,
            "bucket_count": bucket_count,
            "live_collstats": live_ok,
        }

    def _safe_cmd(cmd: str) -> dict[str, Any]:
        try:
            res = db.command(cmd)
            return res if isinstance(res, dict) else {}
        except Exception:
            return {}

    def _ext_count() -> int:
        if settings.external_feeds_collection not in existing:
            return 0
        try:
            return int(db[settings.external_feeds_collection].estimated_document_count())
        except Exception:
            return int(db[settings.external_feeds_collection].count_documents({}))

    with ThreadPoolExecutor(max_workers=8) as pool:
        coll_futs = [pool.submit(_inspect_collection, item) for item in managed]
        f_dbstats = pool.submit(_safe_cmd, "dbStats")
        f_hello = pool.submit(_safe_cmd, "hello")
        f_build = pool.submit(_safe_cmd, "buildInfo")
        f_ext = pool.submit(_ext_count)

        rows: list[dict[str, Any]] = []
        telemetry_stats: dict[str, Any] = {}
        total_active_indexes = 0
        for fut in coll_futs:
            label, entry = fut.result()
            rows.append(entry)
            total_active_indexes += int(entry["index_count"])
            if label == "grid_telemetry":
                telemetry_stats = entry

        raw_db = f_dbstats.result()
        hello = f_hello.result()
        binfo = f_build.result()
        ext_feeds_count = int(f_ext.result())

    db_stats: dict[str, Any] = (
        {
            "available": True,
            "collections": int(raw_db.get("collections", 0)),
            "data_size_bytes": int(raw_db.get("dataSize", 0)),
            "storage_size_bytes": int(raw_db.get("storageSize", 0)),
            "index_size_bytes": int(raw_db.get("indexSize", 0)),
        }
        if raw_db
        else {"available": False}
    )

    change_stream_status = "UNAVAILABLE (IN-MEMORY)"
    if hello:
        if hello.get("setName"):
            change_stream_status = f"NATIVE CHANGE STREAMS ({hello['setName']})"
        else:
            change_stream_status = "POLL FALLBACK (STANDALONE)"

    server_version = f"MongoDB {binfo['version']}" if binfo.get("version") else "In-Memory (mongomock)"

    return {
        "telemetry": telemetry_stats,
        "collections": rows,
        "total_active_indexes": total_active_indexes,
        "db_stats": db_stats,
        "change_stream_status": change_stream_status,
        "server_version": server_version,
        "external_feeds_count": ext_feeds_count,
        "is_live_collstats": any(r["live_collstats"] for r in rows),
    }


def _extract_winning_stage(plan: dict[str, Any] | None) -> tuple[str, str]:
    """Recursively extract leaf access stage (IXSCAN/COLLSCAN/CLUSTERED_IXSCAN) and index name from explain()."""
    if not isinstance(plan, dict):
        return "UNKNOWN", "--"
    stage = str(plan.get("stage", "UNKNOWN"))
    idx_name = str(plan.get("indexName") or "--")
    if stage in {"IXSCAN", "COLLSCAN", "CLUSTERED_IXSCAN", "COUNT_SCAN", "IDHACK"}:
        return stage, idx_name
    for key in ("inputStage", "queryPlan", "winningPlan"):
        child = plan.get(key)
        if isinstance(child, dict):
            s, i = _extract_winning_stage(child)
            if s != "UNKNOWN":
                return s, i
    for key in ("inputStages", "shards"):
        children = plan.get(key)
        if isinstance(children, list):
            for ch in children:
                s, i = _extract_winning_stage(ch)
                if s != "UNKNOWN":
                    return s, i
    return stage, idx_name


def run_live_atlas_explain_profiler(db: Any, settings: GridSettings) -> dict[str, Any]:
    """Execute 3 real explain('executionStats') queries against live MongoDB / Atlas."""
    rows: list[dict[str, Any]] = []
    try:
        sample_risk = get_risk_snapshots_collection(db, settings).find_one({}, {"_id": 0, "asset_id": 1, "window_end": 1})
        sample_asset = str((sample_risk or {}).get("asset_id") or "SUB-IND-01")
        sample_win = (sample_risk or {}).get("window_end")

        workloads: list[tuple[str, str, Any]] = [
            (
                "Q1: Top-10 Risk Leaderboard",
                settings.risk_collection,
                lambda: db.command(
                    {
                        "explain": {
                            "find": settings.risk_collection,
                            "filter": {"window_end": sample_win} if sample_win is not None else {},
                            "sort": {"risk_score": -1},
                            "limit": 10,
                        },
                        "verbosity": "executionStats",
                    }
                ),
            ),
            (
                "Q2: Active Alarm Queue (ISA-18.2)",
                settings.incidents_collection,
                lambda: db.command(
                    {
                        "explain": {
                            "find": settings.incidents_collection,
                            "filter": {"status": {"$in": list(ACTIVE_INCIDENT_STATUSES)}},
                            "sort": {"risk_score": -1},
                        },
                        "verbosity": "executionStats",
                    }
                ),
            ),
            (
                f"Q3: Per-Asset Time Series Lookup ({sample_asset})",
                settings.telemetry_collection,
                lambda: db.command(
                    {
                        "explain": {
                            "find": settings.telemetry_collection,
                            "filter": {"metadata.asset_id": sample_asset},
                            "sort": {"timestamp": -1},
                            "limit": 30,
                        },
                        "verbosity": "executionStats",
                    }
                ),
            ),
        ]

        for label, coll_name, runner in workloads:
            raw = runner()
            exec_stats = raw.get("executionStats") or {}
            if not exec_stats and isinstance(raw.get("stages"), list):
                for stg in raw["stages"]:
                    if isinstance(stg, dict) and "$cursor" in stg:
                        cur = stg["$cursor"]
                        exec_stats = cur.get("executionStats") or {}
                        raw = cur
                        break
            qp = raw.get("queryPlanner") or {}
            stage, idx_name = _extract_winning_stage(qp.get("winningPlan"))
            rows.append(
                {
                    "Workload": label,
                    "Collection": coll_name,
                    "Access Stage": stage,
                    "Index Used": idx_name,
                    "Returned": int(exec_stats.get("nReturned", 0)),
                    "Docs Examined": int(exec_stats.get("totalDocsExamined", 0)),
                    "Keys Examined": int(exec_stats.get("totalKeysExamined", 0)),
                    "Latency (ms)": int(exec_stats.get("executionTimeMillis", 0)),
                }
            )
        return {"ok": True, "rows": rows}
    except Exception as exc:
        return {"ok": False, "rows": rows, "error": f"{type(exc).__name__}: {exc}"}


def load_benchmark_report_markdown(report_path: Path | None = None) -> str | None:
    """Load canonical Markdown benchmark report if present."""
    path = report_path or (_PROJECT_ROOT / "reports" / "benchmark_report.md")
    return path.read_text(encoding="utf-8") if path.exists() else None


def load_benchmark_report_json(report_path: Path | None = None) -> dict[str, Any] | None:
    """Load canonical JSON benchmark report if present."""
    path = report_path or (_PROJECT_ROOT / "reports" / "benchmark_report.json")
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


def load_external_provenance(db: Any, settings: GridSettings) -> dict[str, Any]:
    """Read live/cached KPTCL SLDC, Open-Meteo weather, and OSM topology provenance from MongoDB."""
    from concurrent.futures import ThreadPoolExecutor

    def _safe_find_one(fn: Any) -> dict[str, Any] | None:
        try:
            doc = fn()
            return doc if isinstance(doc, dict) else None
        except Exception:
            return None

    ext_coll = get_external_feeds_collection(db, settings)
    tel_coll = get_telemetry_collection(db, settings)
    topo_coll = get_topology_collection(db, settings)
    tel_proj = {
        "_id": 0,
        "external_context": 1,
        "bescom_mw": 1,
        "karnataka_demand_mw": 1,
        "grid_freq_hz": 1,
        "frequency_hz": 1,
        "ambient_temp_c": 1,
        "ambient_source": 1,
        "data_origin": 1,
    }

    def _safe_subs() -> list[dict[str, Any]]:
        try:
            return list(
                topo_coll.find(
                    {"asset_type": "substation"},
                    {"_id": 0, "asset_id": 1, "name": 1, "topology_source": 1},
                )
            )
        except Exception:
            return []

    with ThreadPoolExecutor(max_workers=4) as pool:
        f_kptcl = pool.submit(_safe_find_one, lambda: ext_coll.find_one({"source": "kptcl_sldc"}, {"_id": 0}, sort=[("timestamp", -1)]))
        f_wx = pool.submit(_safe_find_one, lambda: ext_coll.find_one({"source": "open_meteo"}, {"_id": 0}, sort=[("timestamp", -1)]))
        f_tel = pool.submit(_safe_find_one, lambda: tel_coll.find_one({}, tel_proj, sort=[("timestamp", -1)]))
        f_subs = pool.submit(_safe_subs)
        kptcl_doc = f_kptcl.result()
        weather_doc = f_wx.result()
        latest_tel = f_tel.result()
        sub_docs = f_subs.result()

    state_demand_mw: float | None = None
    state_generation_mw: float | None = None
    bescom_mw: float | None = None
    grid_freq_hz: float | None = None
    ncep_renewables_mw: float | None = None
    pavagada_solar_mw: float | None = None
    cgs_mw: float | None = None
    ui_deviation_mw: float | None = None
    escoms: dict[str, float] = {}
    avg_ambient_c: float | None = None
    avg_humidity_pct: float | None = None
    avg_wind_speed_kmh: float | None = None
    weather_by_substation: dict[str, dict[str, Any]] = {}
    kptcl_status = "CACHED"
    weather_status = "CACHED"
    kptcl_timestamp: datetime | None = None
    weather_timestamp: datetime | None = None
    ambient_source = "OPEN-METEO"
    feed_status = "CACHED"
    data_origin = "LIVE_KPTCL_HYBRID"

    if kptcl_doc and isinstance(kptcl_doc.get("payload"), dict):
        p = kptcl_doc["payload"]
        state_demand_mw = float(p["state_demand_mw"]) if p.get("state_demand_mw") is not None else None
        state_generation_mw = float(p["state_generation_mw"]) if p.get("state_generation_mw") is not None else None
        bescom_mw = float(p["bescom_mw"]) if p.get("bescom_mw") is not None else None
        grid_freq_hz = float(p["grid_freq_hz"]) if p.get("grid_freq_hz") is not None else None
        ncep_renewables_mw = float(p["ncep_renewables_mw"]) if p.get("ncep_renewables_mw") is not None else None
        pavagada_solar_mw = float(p["pavagada_solar_mw"]) if p.get("pavagada_solar_mw") is not None else None
        cgs_mw = float(p["cgs_mw"]) if p.get("cgs_mw") is not None else None
        ui_deviation_mw = float(p["ui_deviation_mw"]) if p.get("ui_deviation_mw") is not None else None
        if isinstance(p.get("escoms"), dict):
            escoms = {str(k): round(float(v), 1) for k, v in p["escoms"].items() if v is not None}
        kptcl_status = str(kptcl_doc.get("status", "CACHED")).upper()
        kptcl_timestamp = kptcl_doc.get("timestamp") if isinstance(kptcl_doc.get("timestamp"), datetime) else None
        feed_status = "LIVE" if kptcl_status == "LIVE" else "CACHED"

    if weather_doc and isinstance(weather_doc.get("payload"), dict):
        wp = weather_doc["payload"]
        avg_ambient_c = float(wp["avg_ambient_c"]) if wp.get("avg_ambient_c") is not None else None
        avg_humidity_pct = float(wp["avg_humidity_pct"]) if wp.get("avg_humidity_pct") is not None else None
        avg_wind_speed_kmh = float(wp["avg_wind_speed_kmh"]) if wp.get("avg_wind_speed_kmh") is not None else None
        if isinstance(wp.get("substations"), dict):
            weather_by_substation = dict(wp["substations"])
        weather_status = str(weather_doc.get("status", "CACHED")).upper()
        weather_timestamp = weather_doc.get("timestamp") if isinstance(weather_doc.get("timestamp"), datetime) else None
        ambient_source = "OPEN-METEO"
        if weather_status == "LIVE" and feed_status != "LIVE":
            feed_status = "LIVE"

    if latest_tel:
        ext_ctx = latest_tel.get("external_context") if isinstance(latest_tel.get("external_context"), dict) else {}
        if state_demand_mw is None:
            raw_sd = ext_ctx.get("state_demand_mw", latest_tel.get("karnataka_demand_mw"))
            if raw_sd is not None:
                state_demand_mw = float(raw_sd)
        if state_generation_mw is None and ext_ctx.get("state_generation_mw") is not None:
            state_generation_mw = float(ext_ctx["state_generation_mw"])
        if bescom_mw is None:
            raw_b = ext_ctx.get("bescom_mw", latest_tel.get("bescom_mw"))
            if raw_b is not None:
                bescom_mw = float(raw_b)
        if grid_freq_hz is None:
            raw_f = ext_ctx.get("grid_freq_hz") or latest_tel.get("grid_freq_hz") or latest_tel.get("frequency_hz")
            if raw_f is not None:
                grid_freq_hz = float(raw_f)
        if ncep_renewables_mw is None and ext_ctx.get("ncep_renewables_mw") is not None:
            ncep_renewables_mw = float(ext_ctx["ncep_renewables_mw"])
        if pavagada_solar_mw is None and ext_ctx.get("pavagada_solar_mw") is not None:
            pavagada_solar_mw = float(ext_ctx["pavagada_solar_mw"])
        if ui_deviation_mw is None and ext_ctx.get("ui_deviation_mw") is not None:
            ui_deviation_mw = float(ext_ctx["ui_deviation_mw"])
        if avg_ambient_c is None:
            raw_a = ext_ctx.get("ambient_temp_c", latest_tel.get("ambient_temp_c"))
            if raw_a is not None:
                avg_ambient_c = float(raw_a)
        if latest_tel.get("ambient_source"):
            ambient_source = "OPEN-METEO" if "open-meteo" in str(latest_tel["ambient_source"]).lower() else "FALLBACK"
        if latest_tel.get("data_origin"):
            data_origin = str(latest_tel["data_origin"])
        if ext_ctx.get("feed_status") == "LIVE":
            feed_status = "LIVE"

    topology_source_label = "OSM BENGALURU (KPTCL/BESCOM)"
    substation_names: dict[str, str] = {}
    if sub_docs:
        has_osm = any(str(sdoc.get("topology_source", "")).lower().startswith("osm") for sdoc in sub_docs)
        if not has_osm:
            topology_source_label = "BENGALURU GRID MODEL (KPTCL/BESCOM)"
        for sdoc in sub_docs:
            if sdoc.get("asset_id"):
                substation_names[str(sdoc["asset_id"])] = str(sdoc.get("name") or sdoc["asset_id"])

    latest_feed_ts = max(
        (ts for ts in (kptcl_timestamp, weather_timestamp) if ts is not None),
        default=None,
    )

    return {
        "state_demand_mw": round(state_demand_mw, 1) if state_demand_mw is not None else None,
        "state_generation_mw": round(state_generation_mw, 1) if state_generation_mw is not None else None,
        "bescom_mw": round(bescom_mw, 1) if bescom_mw is not None else None,
        "grid_freq_hz": round(grid_freq_hz, 2) if grid_freq_hz is not None else 50.0,
        "ncep_renewables_mw": round(ncep_renewables_mw, 1) if ncep_renewables_mw is not None else None,
        "pavagada_solar_mw": round(pavagada_solar_mw, 1) if pavagada_solar_mw is not None else None,
        "cgs_mw": round(cgs_mw, 1) if cgs_mw is not None else None,
        "ui_deviation_mw": round(ui_deviation_mw, 1) if ui_deviation_mw is not None else None,
        "escoms": escoms,
        "avg_ambient_c": round(avg_ambient_c, 1) if avg_ambient_c is not None else None,
        "avg_humidity_pct": round(avg_humidity_pct, 1) if avg_humidity_pct is not None else None,
        "avg_wind_speed_kmh": round(avg_wind_speed_kmh, 1) if avg_wind_speed_kmh is not None else None,
        "weather_by_substation": weather_by_substation,
        "substation_names": substation_names,
        "kptcl_status": kptcl_status,
        "weather_status": weather_status,
        "kptcl_timestamp": kptcl_timestamp,
        "weather_timestamp": weather_timestamp,
        "latest_feed_timestamp": latest_feed_ts,
        "ambient_source": ambient_source,
        "feed_status": feed_status,
        "topology_source_label": topology_source_label,
        "data_origin": data_origin,
    }


def trigger_risk_pipeline_safe(
    db: Any,
    settings: GridSettings,
    *,
    window_minutes: int = 90,
    fault_profile: FaultProfile = "mixed_stress",
    seed_if_empty: bool = True,
) -> dict[str, Any]:
    """Safely trigger risk assessment (or full end-to-end seed+ingest+assess if telemetry is empty)."""
    try:
        status = get_cold_start_status(db, settings)
        if status["needs_telemetry"] and seed_if_empty:
            pipeline_report = run_end_to_end_pipeline(
                db=db,
                settings=settings,
                duration_minutes=max(30, min(window_minutes, 60)),
                interval_seconds=60,
                fault_profile=fault_profile,
                agg_mode="auto",
                verify_idempotency=False,
            )
            risk_report = run_risk_pipeline(
                db=db,
                window_minutes=window_minutes,
                as_of="latest",
                mode="auto",
                settings=settings,
            )
            _safe_propagate_cascading(db, settings)
            return {
                "ok": True,
                "mode": "full_seed_and_assess",
                "message": (
                    f"Seeded {pipeline_report['topology']['total_assets']} assets, ingested "
                    f"{pipeline_report['ingestion']['inserted_docs']:,} telemetry docs, and scored "
                    f"{risk_report['snapshots_written']} assets "
                    f"(P1 CRITICAL={risk_report['risk_level_counts'].get('CRITICAL', 0)}, "
                    f"P2 HIGH={risk_report['risk_level_counts'].get('HIGH', 0)})."
                ),
                "summary": risk_report,
            }

        risk_report = run_risk_pipeline(
            db=db,
            window_minutes=window_minutes,
            as_of="latest",
            mode="auto",
            settings=settings,
        )
        casc_res = _safe_propagate_cascading(db, settings)
        return {
            "ok": True,
            "mode": "risk_assessment",
            "message": (
                f"Risk pipeline completed ({risk_report['mode']}): "
                f"{risk_report['snapshots_written']} snapshots updated "
                f"[P1 CRITICAL={risk_report['risk_level_counts'].get('CRITICAL', 0)}, "
                f"P2 HIGH={risk_report['risk_level_counts'].get('HIGH', 0)}, "
                f"P3 WATCH={risk_report['risk_level_counts'].get('WATCH', 0)}, "
                f"Cascading={casc_res.get('elevated_upstream_assets', 0)}]."
            ),
            "summary": risk_report,
        }
    except Exception as exc:
        logger.exception("Dashboard risk pipeline trigger failed")
        return {
            "ok": False,
            "mode": "error",
            "message": f"Risk pipeline failed: {type(exc).__name__}: {exc}",
            "summary": None,
        }


def _normalize_risk_doc(doc: dict[str, Any], topo: dict[str, Any] | None = None) -> dict[str, Any]:
    """Normalize snapshots from either windowed or standard risk runs safely."""
    t = topo or {}
    coords = (t.get("location") or {}).get("coordinates") or [None, None]
    ratings = doc.get("ratings") or {}
    metrics = doc.get("window_metrics") or {}
    factors = doc.get("factors") or {}

    risk_level = doc.get("risk_level") or _TIER_TO_LEVEL.get(str(doc.get("risk_tier", "LOW")), "NORMAL")
    risk_tier = doc.get("risk_tier") or (
        "CRITICAL"
        if risk_level == "CRITICAL"
        else "HIGH"
        if risk_level == "HIGH"
        else "MODERATE"
        if risk_level == "WATCH"
        else "LOW"
    )

    load_ratio = doc.get("load_utilization_ratio")
    if load_ratio is None:
        load_ratio = float(doc.get("max_utilization_pct", 0.0)) / 100.0
    max_util_pct = round(float(doc.get("max_utilization_pct", float(load_ratio) * 100.0)), 1)

    oil_temp = doc.get("max_oil_temp_c")
    if oil_temp is None and isinstance(metrics, dict):
        oil_temp = metrics.get("max_oil_temp_c")

    load_subscore = round(
        min(100.0, max(0.0, float(factors.get("thermal_score", min(100.0, max_util_pct * 0.9))))),
        1,
    )
    thermal_stress = round(
        min(100.0, max(0.0, float(doc.get("thermal_stress_index", factors.get("temperature_score", 0.0))))),
        1,
    )
    pq_penalty = round(
        min(
            100.0,
            max(
                0.0,
                float(
                    doc.get(
                        "power_quality_penalty",
                        max(
                            float(factors.get("voltage_score", 0.0)),
                            float(factors.get("frequency_score", 0.0)),
                            float(factors.get("breaker_trip_score", 0.0)),
                        ),
                    )
                ),
            ),
        ),
        1,
    )

    raw_reasons = doc.get("triggered_reasons")
    if isinstance(raw_reasons, list) and raw_reasons:
        reasons_list = [str(x) for x in raw_reasons]
    elif isinstance(raw_reasons, str) and raw_reasons.strip():
        reasons_list = [raw_reasons.strip()]
    else:
        driver = str(doc.get("dominant_driver", "nominal"))
        reasons_list = (
            ["All monitored electrical and thermal parameters within nominal operating limits"]
            if driver == "nominal"
            else [f"Primary risk driver: {driver} (max utilization {max_util_pct:.1f}%)"]
        )

    action = doc.get("recommended_action")
    if not action:
        if risk_level == "CRITICAL":
            action = "Dispatch field crew, inspect protection relays, and initiate immediate load transfer."
        elif risk_level == "HIGH":
            action = "Prepare tie-switch load shifting and inspect transformer cooling systems."
        elif risk_level == "WATCH":
            action = "Increase SCADA monitoring cadence and track 15-minute thermal/load trends."
        else:
            action = "Continue standard automated SCADA monitoring; no operator action required."

    base_score = round(float(doc.get("risk_score", 0.0)), 2)
    casc_score = round(float(doc.get("cascading_risk_score", base_score)), 2)
    casc_delta = round(float(doc.get("cascading_delta", max(0.0, casc_score - base_score))), 2)
    raw_contribs = doc.get("cascading_contributors")
    contribs_list = raw_contribs if isinstance(raw_contribs, list) else []

    return {
        "asset_id": str(doc["asset_id"]),
        "asset_name": str(doc.get("asset_name", t.get("name", doc["asset_id"]))),
        "asset_type": str(doc.get("asset_type", t.get("asset_type", "unknown"))),
        "zone_type": str(doc.get("zone_type", t.get("zone_type", "unknown"))),
        "substation_id": str(doc.get("substation_id", t.get("substation_id", "UNKNOWN"))),
        "feeder_id": str(doc.get("feeder_id", t.get("feeder_id", "UNKNOWN"))),
        "risk_score": base_score,
        "local_risk_score": round(float(doc.get("local_risk_score", base_score)), 2),
        "cascading_risk_score": casc_score,
        "cascading_delta": casc_delta,
        "cascading_contributors": contribs_list,
        "risk_level": str(risk_level),
        "risk_badge": format_risk_badge(str(risk_level)),
        "risk_tier": str(risk_tier),
        "dominant_driver": str(doc.get("dominant_driver", "nominal")),
        "load_utilization_ratio": round(float(load_ratio), 4),
        "avg_utilization_pct": round(float(doc.get("avg_utilization_pct", 0.0)), 1),
        "max_utilization_pct": max_util_pct,
        "load_subscore": load_subscore,
        "thermal_stress_index": thermal_stress,
        "power_quality_penalty": pq_penalty,
        "max_current_a": round(float(doc.get("max_current_a", metrics.get("peak_current_a", 0.0))), 2),
        "max_oil_temp_c": round(float(oil_temp), 2) if oil_temp is not None else None,
        "max_voltage_dev_pu": round(float(doc.get("max_voltage_dev_pu", metrics.get("max_voltage_dev_pu", 0.0))), 4),
        "max_freq_dev_hz": round(float(doc.get("max_freq_dev_hz", 0.0)), 4),
        "breaker_trips": int(doc.get("breaker_trips", metrics.get("breaker_trip_count", 0))),
        "rated_kva": float(ratings.get("rated_kva", t.get("rated_kva", 1000.0))),
        "max_oil_temp_limit_c": float(ratings.get("max_oil_temp_c", t.get("max_oil_temp_c", 95.0))),
        "triggered_reasons": "; ".join(reasons_list),
        "triggered_reasons_list": reasons_list,
        "recommended_action": str(action),
        "window_end": doc.get("window_end"),
        "operator": str(t.get("operator") or "BESCOM/KPTCL"),
        "upstream_feeder_id": t.get("upstream_feeder_id"),
        "voltage_kv": float(t["voltage_kv"]) if t.get("voltage_kv") is not None else None,
        "osm_id": str(t["osm_id"]) if t.get("osm_id") else None,
        "topology_source": str(t.get("topology_source") or "synthetic_model"),
        "lon": coords[0],
        "lat": coords[1],
    }


def _load_dashboard_frames(db: Any, settings: GridSettings, zone_type: str | None = None) -> dict[str, Any]:
    """Load normalized topology, latest risk_snapshots, and grid_incidents DataFrames safely."""
    from concurrent.futures import ThreadPoolExecutor
    import pandas as pd

    zone_filter: dict[str, Any] = (
        {"zone_type": zone_type} if zone_type and zone_type != "ALL" else {}
    )
    risk_coll = get_risk_snapshots_collection(db, settings)

    def _fetch_topology() -> list[dict[str, Any]]:
        return list(get_topology_collection(db, settings).find(zone_filter, {"_id": 0}))

    def _fetch_latest_window_risk() -> list[dict[str, Any]]:
        latest_win_doc = risk_coll.find_one(
            zone_filter,
            {"window_end": 1, "_id": 0},
            sort=[("window_end", -1)],
        )
        if latest_win_doc and latest_win_doc.get("window_end") is not None:
            return list(
                risk_coll.find(
                    {**zone_filter, "window_end": latest_win_doc["window_end"]},
                    {"_id": 0},
                ).sort("risk_score", -1)
            )
        return []

    def _fetch_incidents() -> list[dict[str, Any]]:
        return list(
            get_incidents_collection(db, settings)
            .find(zone_filter, {"_id": 0})
            .sort([("risk_score", -1), ("updated_at", -1)])
        )

    with ThreadPoolExecutor(max_workers=3) as pool:
        f_topo = pool.submit(_fetch_topology)
        f_risk = pool.submit(_fetch_latest_window_risk)
        f_inc = pool.submit(_fetch_incidents)
        topology_docs = f_topo.result()
        risk_docs = f_risk.result()
        incident_docs = f_inc.result()

    topo_map = {d["asset_id"]: d for d in topology_docs if "asset_id" in d}

    # If the latest window only scored a subset of assets, supplement from a bounded recent slice
    if len(risk_docs) < len(topo_map):
        recent_cap = max(len(topo_map) * 4, 300)
        risk_docs = list(
            risk_coll.find(zone_filter, {"_id": 0})
            .sort([("window_end", -1), ("risk_score", -1)])
            .limit(recent_cap)
        )
    latest_rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    for doc in risk_docs:
        aid = doc.get("asset_id")
        if aid and aid not in seen:
            seen.add(aid)
            latest_rows.append(_normalize_risk_doc(doc, topo_map.get(aid)))

    normalized_incidents: list[dict[str, Any]] = []
    for inc in incident_docs:
        inc_copy = dict(inc)
        if "risk_level" not in inc_copy:
            inc_copy["risk_level"] = _TIER_TO_LEVEL.get(str(inc_copy.get("risk_tier", "LOW")), "NORMAL")
        auto_ver = bool(inc_copy.get("auto_verified", False))
        inc_copy["auto_verified"] = auto_ver
        inc_copy["risk_badge"] = format_risk_badge(str(inc_copy["risk_level"]))
        inc_copy["status_badge"] = format_incident_badge(
            str(inc_copy.get("status", "OPEN")), auto_verified=auto_ver
        )
        reasons = inc_copy.get("triggered_reasons")
        if isinstance(reasons, list):
            inc_copy["triggered_reasons"] = "; ".join(str(r) for r in reasons)
        elif not reasons:
            inc_copy["triggered_reasons"] = str(inc_copy.get("summary") or inc_copy.get("dominant_driver", ""))
        if not inc_copy.get("recommended_action"):
            inc_copy["recommended_action"] = (
                "Inspect asset telemetry, verify relay logs, and prepare feeder load transfer."
            )
        inc_copy["escalation_level"] = int(inc_copy.get("escalation_level", 1))
        inc_copy["tier_label"] = f"Tier {inc_copy['escalation_level']}"
        norm_cnt = int(inc_copy.get("consecutive_normal_windows", 0))
        inc_copy["consecutive_normal_windows"] = norm_cnt
        inc_copy["verification_progress"] = f"{norm_cnt}/{settings.verify_consecutive_windows} windows"
        normalized_incidents.append(inc_copy)

    return {
        "topology_df": pd.DataFrame(topology_docs),
        "risk_df": pd.DataFrame(latest_rows),
        "incidents_df": pd.DataFrame(normalized_incidents),
    }


def compute_kpis(risk_df: Any, incidents_df: Any) -> dict[str, Any]:
    """Compute top-level ADMS KPIs, strictly separating latest-window assets from open alarm queue."""
    total_assets = int(len(risk_df))
    if not incidents_df.empty and "status" in incidents_df.columns:
        status_col = incidents_df["status"]
        open_incidents = int(status_col.isin(list(ACTIVE_INCIDENT_STATUSES)).sum())
        escalated_incidents = int((status_col == "ESCALATED").sum())
        verifying_incidents = int((status_col == "VERIFYING").sum())
    else:
        open_incidents = 0
        escalated_incidents = 0
        verifying_incidents = 0

    if risk_df.empty:
        return {
            "total_assets": 0,
            "active_critical": 0,
            "active_high": 0,
            "active_watch": 0,
            "critical_high_assets": 0,
            "open_incidents": open_incidents,
            "escalated_incidents": escalated_incidents,
            "verifying_incidents": verifying_incidents,
            "active_total_alerts": open_incidents,
            "peak_feeder_load_pct": 0.0,
            "avg_oil_temp_c": None,
            "max_oil_temp_c": None,
            "mean_risk_score": 0.0,
            "max_risk_score": 0.0,
        }

    critical_cnt = int((risk_df["risk_level"] == "CRITICAL").sum())
    high_cnt = int((risk_df["risk_level"] == "HIGH").sum())
    watch_cnt = int((risk_df["risk_level"] == "WATCH").sum())
    peak_load = float(risk_df["max_utilization_pct"].max())
    oil_vals = risk_df["max_oil_temp_c"].dropna()
    avg_oil = float(oil_vals.mean()) if not oil_vals.empty else None
    max_oil = float(oil_vals.max()) if not oil_vals.empty else None
    mean_risk = float(risk_df["risk_score"].mean())
    max_risk = float(risk_df["risk_score"].max())

    return {
        "total_assets": total_assets,
        "active_critical": critical_cnt,
        "active_high": high_cnt,
        "active_watch": watch_cnt,
        "critical_high_assets": critical_cnt + high_cnt,
        "open_incidents": open_incidents,
        "escalated_incidents": escalated_incidents,
        "verifying_incidents": verifying_incidents,
        "active_total_alerts": open_incidents,
        "peak_feeder_load_pct": round(peak_load, 1),
        "avg_oil_temp_c": round(avg_oil, 1) if avg_oil is not None else None,
        "max_oil_temp_c": round(max_oil, 1) if max_oil is not None else None,
        "mean_risk_score": round(mean_risk, 1),
        "max_risk_score": round(max_risk, 1),
    }


def build_feeder_rollup_df(risk_df: Any) -> Any:
    """Aggregate asset risk snapshots to feeder level with worst priority, reasons, and actions."""
    import pandas as pd

    if risk_df.empty:
        return pd.DataFrame()

    rows: list[dict[str, Any]] = []
    for feeder_id, grp in risk_df.groupby("feeder_id", sort=False):
        ordered = grp.sort_values("risk_score", ascending=False)
        worst = ordered.iloc[0]
        rows.append(
            {
                "feeder_id": feeder_id,
                "substation_id": worst["substation_id"],
                "zone_type": str(worst["zone_type"]).title(),
                "assets": len(grp),
                "critical_assets": int((grp["risk_level"] == "CRITICAL").sum()),
                "high_assets": int((grp["risk_level"] == "HIGH").sum()),
                "risk_level": worst["risk_level"],
                "risk_badge": format_risk_badge(str(worst["risk_level"])),
                "max_risk_score": round(float(ordered["risk_score"].max()), 1),
                "peak_load_pct": round(float(grp["max_utilization_pct"].max()), 1),
                "triggered_reasons": worst["triggered_reasons"],
                "recommended_action": worst["recommended_action"],
            }
        )
    return pd.DataFrame(rows).sort_values("max_risk_score", ascending=False)


def load_asset_telemetry_df(
    db: Any,
    settings: GridSettings,
    asset_id: str,
    *,
    lookback_minutes: int = 90,
    limit: int = 1500,
) -> Any:
    """Load telemetry strictly anchored to the asset's latest timestamp (no multi-day gaps)."""
    import pandas as pd

    coll = get_telemetry_collection(db, settings)
    latest_doc = coll.find_one(
        {"metadata.asset_id": asset_id},
        {"timestamp": 1, "_id": 0},
        sort=[("timestamp", -1)],
    )
    if not latest_doc or latest_doc.get("timestamp") is None:
        return pd.DataFrame()

    latest_ts = latest_doc["timestamp"]
    window_start = latest_ts - timedelta(minutes=max(1, int(lookback_minutes)))

    docs = list(
        coll.find(
            {
                "metadata.asset_id": asset_id,
                "timestamp": {"$gte": window_start, "$lte": latest_ts},
            },
            {"_id": 0},
        )
        .sort("timestamp", -1)
        .limit(limit)
    )
    if not docs:
        return pd.DataFrame()
    docs.reverse()

    rows = []
    for d in docs:
        load_kw = d.get("active_power_kw")
        if load_kw is None:
            load_kw = float(d.get("load_mw", 0.0)) * 1000.0
        pf = d.get("power_factor")
        freq = d.get("frequency_hz")
        rows.append(
            {
                "timestamp": d["timestamp"],
                "load_kw": round(float(load_kw), 2),
                "utilization_pct": float(d.get("utilization_pct", 0.0)),
                "oil_temp_c": float(d["oil_temp_c"]) if d.get("oil_temp_c") is not None else None,
                "ambient_temp_c": (
                    float(d["ambient_temp_c"]) if d.get("ambient_temp_c") is not None else None
                ),
                "voltage_pu": float(d.get("voltage_pu", 0.0)),
                "power_factor": float(pf) if pf is not None else None,
                "frequency_hz": float(freq) if freq is not None else None,
                "event_flag": str(d.get("event_flag", "NONE")),
            }
        )

    df = pd.DataFrame(rows)
    df = df.sort_values("timestamp").drop_duplicates(subset=["timestamp"], keep="last").reset_index(drop=True)
    if df["oil_temp_c"].notna().any():
        if df["ambient_temp_c"].notna().any():
            df["ambient_temp_c"] = df["ambient_temp_c"].ffill().bfill()
        else:
            fallback_amb = 31.0
            try:
                sid = str(((docs[-1].get("metadata") or {}).get("substation_id")) or "")
                wx_doc = get_external_feeds_collection(db, settings).find_one(
                    {"source": "open_meteo"}, {"_id": 0}, sort=[("timestamp", -1)]
                )
                if wx_doc and isinstance(wx_doc.get("payload"), dict):
                    wp = wx_doc["payload"]
                    sub_wx = (wp.get("substations") or {}).get(sid) or {}
                    if sub_wx.get("temperature_c") is not None:
                        fallback_amb = round(float(sub_wx["temperature_c"]), 2)
                    elif wp.get("avg_ambient_c") is not None:
                        fallback_amb = round(float(wp["avg_ambient_c"]), 2)
            except Exception:
                pass
            df["ambient_temp_c"] = fallback_amb
    return df


def execute_control_action(
    db: Any,
    settings: GridSettings,
    *,
    scenario_mode: str,
    target_feeder: str | None,
    operator_name: str,
    offline_only: bool = False,
    kptcl_collector: KptclSldcCollector | None = None,
    weather_collector: OpenMeteoWeatherCollector | None = None,
) -> dict[str, Any]:
    """Persist grid_control_state and run one fast live_hybrid cycle using cached live external context."""
    set_control_state(
        db,
        scenario_mode=scenario_mode,  # type: ignore[arg-type]
        target_feeder_id=target_feeder,
        updated_by=operator_name,
        settings=settings,
    )
    assets = ensure_realtime_bootstrap(db, settings)
    # Reuse cached live KPTCL + Open-Meteo readings from MongoDB/collector so operator dispatch never stalls on HTTP
    has_cached_feeds = (
        settings.external_feeds_collection in set(db.list_collection_names())
        and get_external_feeds_collection(db, settings).count_documents({}) > 0
    )
    cycle = run_realtime_cycle(
        db,
        assets,
        settings=settings,
        window_minutes=1,
        mode="live_hybrid",
        kptcl_collector=kptcl_collector,
        weather_collector=weather_collector,
        offline_only=True if has_cached_feeds else offline_only,
    )
    _safe_propagate_cascading(db, settings)
    return cycle


def compact_historical_snapshots(
    db: Any,
    settings: GridSettings,
    *,
    keep_latest_windows: int = 20,
) -> dict[str, Any]:
    """Prune old risk_snapshots beyond the latest N windows to keep Atlas M0 storage lean."""
    try:
        risk_coll = get_risk_snapshots_collection(db, settings)
        distinct_wins = sorted(
            {
                d["window_end"]
                for d in risk_coll.find({}, {"window_end": 1, "_id": 0})
                .sort("window_end", -1)
                .limit(max(500, int(keep_latest_windows) * 80))
                if d.get("window_end") is not None
            },
            reverse=True,
        )
        if len(distinct_wins) <= keep_latest_windows:
            return {
                "ok": True,
                "deleted_docs": 0,
                "retained_windows": len(distinct_wins),
                "message": f"Already compact ({len(distinct_wins)} windows retained).",
            }
        cutoff = distinct_wins[keep_latest_windows - 1]
        res = risk_coll.delete_many({"window_end": {"$lt": cutoff}})
        deleted = int(getattr(res, "deleted_count", 0))
        return {
            "ok": True,
            "deleted_docs": deleted,
            "retained_windows": keep_latest_windows,
            "cutoff_utc": cutoff.isoformat() if isinstance(cutoff, datetime) else str(cutoff),
            "message": f"Compacted {deleted:,} stale snapshots older than {cutoff}.",
        }
    except Exception as exc:
        return {"ok": False, "deleted_docs": 0, "error": f"{type(exc).__name__}: {exc}"}


def run_system_health_diagnostics(db: Any, settings: GridSettings) -> dict[str, Any]:
    """Verify all connections, dual-write mirror parity, live feeds, risk pipeline, and alerting end-to-end."""
    import time

    now_utc = datetime.now(timezone.utc)
    checks: list[dict[str, Any]] = []

    # 1. MongoDB Atlas Primary connectivity & ping latency
    t0 = time.perf_counter()
    primary_ok = False
    primary_detail = "Unconfigured (RAM Backup Only)"
    primary_rtt_ms: float | None = None
    has_primary = bool(getattr(db, "has_primary", True))
    if has_primary:
        try:
            ping_target = getattr(db, "primary_db", db)
            ping_target.command("ping")
            primary_rtt_ms = round((time.perf_counter() - t0) * 1000.0, 1)
            hello = ping_target.command("hello")
            rs_name = hello.get("setName") or "standalone"
            primary_ok = True
            primary_detail = f"Connected ({rs_name}) | RTT {primary_rtt_ms:.1f} ms"
        except Exception as exc:
            primary_detail = f"Unreachable ({type(exc).__name__}: {str(exc)[:60]})"
    checks.append(
        {
            "Subsystem": "MongoDB Atlas Primary",
            "Status": "HEALTHY" if primary_ok else ("RAM ONLY" if not has_primary else "FAILOVER"),
            "Latency (ms)": f"{primary_rtt_ms:.1f}" if primary_rtt_ms is not None else "--",
            "Details": primary_detail,
        }
    )

    # 2. In-Memory Hot Backup Mirror & Dual-Write Parity
    if hasattr(db, "mirror_health_summary"):
        ms = db.mirror_health_summary(settings)
        buf_cnt = int(ms.get("pending_failover_buffer", 0))
        m_status = "HEALTHY" if ms["primary_active"] else ("FAILOVER ACTIVE" if ms["has_primary"] else "HEALTHY (RAM)")
        checks.append(
            {
                "Subsystem": "In-Memory Hot Backup",
                "Status": m_status,
                "Latency (ms)": "<1.0",
                "Details": (
                    f"{ms['mode_label']} | RAM Docs: {ms['total_mirror_docs']:,} | "
                    f"Dual-Writes: {ms['dual_writes_total']:,} | Failover Buffer: {buf_cnt}"
                ),
            }
        )

    # 3. KPTCL SLDC Live SCADA Feed Freshness
    prov = load_external_provenance(db, settings)
    k_ts = prov.get("kptcl_timestamp")
    k_age_s: int | None = None
    if isinstance(k_ts, datetime):
        k_ts_utc = k_ts.replace(tzinfo=timezone.utc) if k_ts.tzinfo is None else k_ts.astimezone(timezone.utc)
        k_age_s = max(0, int((now_utc - k_ts_utc).total_seconds()))
    k_status = str(prov.get("kptcl_status", "CACHED")).upper()
    sd_val = prov.get("state_demand_mw")
    f_val = prov.get("grid_freq_hz")
    checks.append(
        {
            "Subsystem": "KPTCL SLDC Feed (60s)",
            "Status": "HEALTHY" if k_status == "LIVE" else "CACHED",
            "Latency (ms)": "--",
            "Details": (
                f"{k_status} | Demand: {sd_val:,.0f} MW | Freq: {f_val:.2f} Hz | "
                f"ESCOMs: {len(prov.get('escoms') or {})}/5 | Age: {k_age_s}s"
                if sd_val is not None and f_val is not None
                else f"{k_status} | Awaiting live poll"
            ),
        }
    )

    # 4. Open-Meteo Bengaluru Weather Freshness
    w_ts = prov.get("weather_timestamp")
    w_age_s: int | None = None
    if isinstance(w_ts, datetime):
        w_ts_utc = w_ts.replace(tzinfo=timezone.utc) if w_ts.tzinfo is None else w_ts.astimezone(timezone.utc)
        w_age_s = max(0, int((now_utc - w_ts_utc).total_seconds()))
    w_status = str(prov.get("weather_status", "CACHED")).upper()
    w_stations = len(prov.get("weather_by_substation") or {})
    amb_val = prov.get("avg_ambient_c")
    checks.append(
        {
            "Subsystem": "Open-Meteo Weather (15m)",
            "Status": "HEALTHY" if w_status == "LIVE" else "CACHED",
            "Latency (ms)": "--",
            "Details": (
                f"{w_status} | Avg: {amb_val:.1f} C | {w_stations} OSM Substations | Age: {w_age_s}s"
                if amb_val is not None
                else f"{w_status} | {w_stations} substations cached"
            ),
        }
    )

    # 5. Risk Pipeline & $graphLookup Cascading Engine
    t1 = time.perf_counter()
    latest_snap = get_risk_snapshots_collection(db, settings).find_one(
        {},
        {"_id": 0, "window_end": 1, "cascading_risk_score": 1},
        sort=[("window_end", -1)],
    )
    q_rtt_ms = round((time.perf_counter() - t1) * 1000.0, 1)
    topo_cnt = get_topology_collection(db, settings).count_documents({})
    snap_ok = latest_snap is not None
    has_casc = bool(latest_snap and latest_snap.get("cascading_risk_score") is not None)
    from src.ui.styles import ensure_ist, now_ist_str

    we_ist = ensure_ist(latest_snap["window_end"]) if (latest_snap and isinstance(latest_snap.get("window_end"), datetime)) else None
    we_str = we_ist.strftime("%H:%M:%S IST") if we_ist is not None else "none"
    checks.append(
        {
            "Subsystem": "Risk + $graphLookup Pipeline",
            "Status": "HEALTHY" if (snap_ok and has_casc) else "DEGRADED",
            "Latency (ms)": f"{q_rtt_ms:.1f}",
            "Details": f"{topo_cnt} OSM assets | Latest window: {we_str} | Cascading: {'ACTIVE' if has_casc else 'PENDING'}",
        }
    )

    # 6. Closed-Loop Alarm & Verifier Engine
    inc_coll = get_incidents_collection(db, settings)
    active_cnt = inc_coll.count_documents({"status": {"$in": list(ACTIVE_INCIDENT_STATUSES)}})
    resolved_cnt = inc_coll.count_documents({"status": "RESOLVED"})
    oncall_cnt = db[settings.oncall_collection].count_documents({})
    checks.append(
        {
            "Subsystem": "ISA-18.2 Alarm & Verifier",
            "Status": "HEALTHY" if oncall_cnt > 0 else "DEGRADED",
            "Latency (ms)": "--",
            "Details": (
                f"Active: {active_cnt} | Auto-Resolved: {resolved_cnt} | "
                f"On-Call Contacts: {oncall_cnt} | ntfy: {'LIVE' if settings.ntfy_enabled else 'DRY-RUN'}"
            ),
        }
    )

    overall_ok = all(c["Status"].startswith("HEALTHY") or c["Status"] in {"CACHED", "RAM ONLY"} for c in checks)
    return {
        "ok": overall_ok,
        "checked_at_utc": now_ist_str("%H:%M:%S IST"),
        "rows": checks,
    }
