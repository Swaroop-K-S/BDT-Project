"""Real-time closed-loop telemetry streamer, risk pipeline, and incident auto-verifier.

Continuously streams live telemetry ticks into MongoDB ``grid_telemetry`` based on the
current ``grid_control_state`` document (controlled from the Streamlit Crisis Control Panel
or CLI), executes the rolling ``$setWindowFields`` risk pipeline, runs hysteresis
auto-verification & SLA escalation (``src.alerts.verifier``), and dispatches Telegram
notifications (live or dry-run).
"""

from __future__ import annotations

import argparse
import json
import random
import signal
import time
from datetime import datetime, timezone
from typing import Any, Literal

from pymongo.database import Database

from scripts.seed_topology import (
    generate_hierarchical_topology,
    generate_oncall_contacts,
    seed_oncall_contacts,
    seed_topology,
)
from src.alerts.notifiers import CompositeAlertDispatcher
from src.alerts.telegram_bot import TelegramAlertDispatcher
from src.alerts.verifier import verify_active_incidents
from src.config import GridSettings, get_settings
from src.db.collections import initialize_collections
from src.db.connection import (
    close_mongo_client,
    get_control_state_collection,
    get_database,
    get_incidents_collection,
    get_oncall_contacts_collection,
    get_telemetry_collection,
    get_topology_collection,
)
from src.ingest.live_feeds import (
    HybridExternalContext,
    KptclSldcClient,
    OpenMeteoWeatherClient,
    fetch_live_hybrid_context,
)
from src.ingest.live_grid_feeds import (
    KptclSldcCollector,
    LiveGridFeedBundle,
    OpenMeteoWeatherCollector,
    collect_live_grid_feeds,
)
from src.ingest.simulator import generate_hybrid_telemetry_tick, group_batch_by_metafield
from src.logging_utils import configure_logging, get_logger
from src.models import AssetType, BreakerState, EventFlag, GridAsset, GridControlState
from src.risk.risk_runner import run_risk_pipeline

logger = get_logger(__name__)

LiveScenarioMode = Literal["normal", "overload_fault", "crew_repair"]
RealtimeMode = Literal["live_hybrid", "synthetic"]
CONTROL_STATE_ID = "live_sim"


def get_control_state(
    db: Database[dict[str, Any]],
    settings: GridSettings | None = None,
) -> dict[str, Any]:
    """Read the current live_sim document from grid_control_state (defaulting to normal)."""
    cfg = settings or get_settings()
    doc = get_control_state_collection(db=db, settings=cfg).find_one(
        {"state_id": CONTROL_STATE_ID}, {"_id": 0}
    )
    if doc is not None:
        return doc
    default = GridControlState(state_id=CONTROL_STATE_ID, scenario_mode="normal").to_mongo_doc()
    return default


def set_control_state(
    db: Database[dict[str, Any]],
    *,
    scenario_mode: LiveScenarioMode,
    target_feeder_id: str | None = None,
    target_substation_id: str | None = None,
    updated_by: str = "control-room",
    settings: GridSettings | None = None,
) -> dict[str, Any]:
    """Upsert the live_sim control state document in grid_control_state."""
    cfg = settings or get_settings()
    state = GridControlState(
        state_id=CONTROL_STATE_ID,
        scenario_mode=scenario_mode,
        target_feeder_id=target_feeder_id,
        target_substation_id=target_substation_id,
        updated_by=updated_by,
        updated_at=datetime.now(timezone.utc),
    )
    doc = state.to_mongo_doc()
    get_control_state_collection(db=db, settings=cfg).replace_one(
        {"state_id": CONTROL_STATE_ID}, doc, upsert=True
    )
    logger.info("Updated live grid control state", extra=doc)
    return doc


def _select_fault_asset_ids(
    assets: list[GridAsset],
    control_state: dict[str, Any],
) -> set[str]:
    if control_state.get("scenario_mode") != "overload_fault":
        return set()
    target_fdr = control_state.get("target_feeder_id")
    target_sub = control_state.get("target_substation_id")

    if target_fdr:
        matched = {a.asset_id for a in assets if a.feeder_id == target_fdr or a.asset_id == target_fdr}
        if matched:
            return matched
    if target_sub:
        matched = {a.asset_id for a in assets if a.substation_id == target_sub}
        if matched:
            return matched

    # Default target: first 11kV residential feeder and its downstream transformers
    feeders = sorted(
        a.feeder_id for a in assets if a.asset_type == AssetType.TRANSFORMER
    )
    default_feeder = feeders[0] if feeders else None
    if default_feeder:
        return {a.asset_id for a in assets if a.feeder_id == default_feeder or a.asset_id == default_feeder}
    return {assets[0].asset_id} if assets else set()


def generate_live_telemetry_tick(
    assets: list[GridAsset],
    *,
    timestamp: datetime,
    control_state: dict[str, Any],
    nominal_frequency_hz: float = 50.0,
    rng: random.Random | None = None,
) -> list[dict[str, Any]]:
    """Generate one metaField-grouped live telemetry tick reflecting grid_control_state."""
    gen = rng or random.Random()
    ts = timestamp.astimezone(timezone.utc).replace(microsecond=0)
    fault_ids = _select_fault_asset_ids(assets, control_state)
    mode = str(control_state.get("scenario_mode", "normal"))

    raw_docs: list[dict[str, Any]] = []
    for asset in assets:
        is_faulted = asset.asset_id in fault_ids
        has_oil = asset.asset_type in {AssetType.TRANSFORMER, AssetType.SUBSTATION}
        ambient_c = round(31.5 + gen.uniform(-0.8, 0.8), 2)

        if is_faulted:
            util_pct = round(122.0 + gen.uniform(-3.0, 8.0), 2)
            pf = round(0.84 + gen.uniform(-0.02, 0.02), 3)
            v_pu = round(0.905 + gen.uniform(-0.012, 0.008), 4)
            freq_hz = round(nominal_frequency_hz - 0.12 + gen.uniform(-0.03, 0.03), 4)
            oil_c = round(asset.max_oil_temp_c + 9.5 + gen.uniform(-1.0, 2.5), 2) if has_oil else None
            event_flag = EventFlag.VOLTAGE_SAG.value
            breaker_status = BreakerState.CLOSED.value
            if asset.asset_type == AssetType.TRANSFORMER and util_pct >= 126.0:
                event_flag = EventFlag.BREAKER_TRIP.value
                breaker_status = BreakerState.TRIPPED.value
            thd_pct = round(6.8 + gen.uniform(0.0, 1.5), 2)
        else:
            # Normal or crew_repair state -> healthy low-risk operation (risk_score < 25)
            base_util = 48.0 if mode == "crew_repair" else 54.0
            util_pct = round(base_util + gen.uniform(-4.0, 4.0), 2)
            pf = round(0.96 + gen.uniform(-0.01, 0.01), 3)
            v_pu = round(1.0 + gen.uniform(-0.01, 0.01), 4)
            freq_hz = round(nominal_frequency_hz + gen.uniform(-0.02, 0.02), 4)
            oil_c = round(ambient_c + 24.0 + gen.uniform(-1.5, 1.5), 2) if has_oil else None
            event_flag = EventFlag.NONE.value
            breaker_status = BreakerState.CLOSED.value
            thd_pct = round(1.8 + gen.uniform(0.0, 0.4), 2)

        apparent_kva = asset.rated_kva * (util_pct / 100.0)
        active_kw = round(apparent_kva * pf, 2)
        reactive_kvar = round(apparent_kva * ((1.0 - pf * pf) ** 0.5), 2)
        current_a = round(asset.max_current_a * (util_pct / 100.0), 2)
        voltage_v = round((415.0 if asset.asset_type == AssetType.TRANSFORMER else asset.voltage_kv * 1000.0) * v_pu, 2)

        raw_docs.append(
            {
                "timestamp": ts,
                "metadata": {
                    "asset_id": asset.asset_id,
                    "feeder_id": asset.feeder_id,
                    "substation_id": asset.substation_id,
                    "zone_type": asset.zone_type.value,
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
                "frequency_hz": freq_hz,
                "thd_pct": thd_pct,
                "breaker_status": breaker_status,
                "event_flag": event_flag,
            }
        )

    return group_batch_by_metafield(raw_docs)


def ensure_realtime_bootstrap(
    db: Database[dict[str, Any]],
    settings: GridSettings,
    *,
    seed: int = 42,
) -> list[GridAsset]:
    """Ensure collections, topology, on-call contacts, and initial control state exist."""
    initialize_collections(db, settings)
    topo_coll = get_topology_collection(db=db, settings=settings)
    docs = list(topo_coll.find({}, {"_id": 0}))
    if docs:
        assets = [GridAsset.model_validate(d) for d in docs]
    else:
        assets = generate_hierarchical_topology(seed=seed)
        seed_topology(db, assets, settings)

    if get_oncall_contacts_collection(db=db, settings=settings).count_documents({}) == 0:
        contacts = generate_oncall_contacts(assets, settings)
        seed_oncall_contacts(db, contacts, settings)

    ctrl_coll = get_control_state_collection(db=db, settings=settings)
    if ctrl_coll.count_documents({"state_id": CONTROL_STATE_ID}) == 0:
        set_control_state(db, scenario_mode="normal", updated_by="bootstrap", settings=settings)

    return assets


def run_realtime_cycle(
    db: Database[dict[str, Any]],
    assets: list[GridAsset],
    *,
    settings: GridSettings | None = None,
    tick_time: datetime | None = None,
    window_minutes: int = 1,
    mode: RealtimeMode = "live_hybrid",
    external_context: LiveGridFeedBundle | HybridExternalContext | None = None,
    kptcl_collector: KptclSldcCollector | None = None,
    weather_collector: OpenMeteoWeatherCollector | None = None,
    weather_client: OpenMeteoWeatherClient | None = None,
    sldc_client: KptclSldcClient | None = None,
    offline_only: bool | None = None,
    dispatcher: TelegramAlertDispatcher | None = None,
    notifier_dispatcher: CompositeAlertDispatcher | None = None,
    rng: random.Random | None = None,
) -> dict[str, Any]:
    """Execute one closed-loop tick: read control state -> ingest -> risk -> verify -> notify."""
    cfg = settings or get_settings()
    ts = (tick_time or datetime.now(timezone.utc)).astimezone(timezone.utc).replace(microsecond=0)
    control_state = get_control_state(db, cfg)

    # 1. Stream live telemetry tick grouped by metaField (live_hybrid or synthetic)
    hybrid_ctx: LiveGridFeedBundle | HybridExternalContext | None = None
    if mode == "live_hybrid":
        if external_context is not None:
            hybrid_ctx = external_context
        elif weather_client is not None or sldc_client is not None:
            hybrid_ctx = fetch_live_hybrid_context(
                db,
                assets,
                settings=cfg,
                weather_client=weather_client,
                sldc_client=sldc_client,
                now=ts,
                offline_only=bool(offline_only),
            )
        else:
            effective_offline = (
                offline_only
                if offline_only is not None
                else (
                    kptcl_collector is None
                    and weather_collector is None
                    and type(db).__module__.startswith("mongomock")
                )
            )
            hybrid_ctx = collect_live_grid_feeds(
                db,
                assets,
                settings=cfg,
                kptcl_collector=kptcl_collector,
                weather_collector=weather_collector,
                now=ts,
                offline_only=effective_offline,
            )
        fault_ids = _select_fault_asset_ids(assets, control_state)
        batch = generate_hybrid_telemetry_tick(
            assets,
            timestamp=ts,
            control_state=control_state,
            external_context=hybrid_ctx,
            fault_asset_ids=fault_ids,
            nominal_frequency_hz=cfg.nominal_frequency_hz,
            rng=rng,
        )
    else:
        batch = generate_live_telemetry_tick(
            assets,
            timestamp=ts,
            control_state=control_state,
            nominal_frequency_hz=cfg.nominal_frequency_hz,
            rng=rng,
        )
    get_telemetry_collection(db=db, settings=cfg).insert_many(batch, ordered=False)

    # 2. Run rolling risk assessment (deferring resolution to hysteresis verifier)
    risk_summary = run_risk_pipeline(
        db,
        window_minutes=max(1, window_minutes),
        as_of=ts,
        rolling_window_minutes=max(1, min(5, window_minutes)),
        mode="auto",
        settings=cfg,
        auto_resolve_recovered=False,
    )

    # 3. Dispatch initial alerts (ntfy/Email/Console + optional Telegram) for newly OPEN incidents
    new_open_dispatched = 0
    if dispatcher is not None or notifier_dispatcher is not None:
        inc_coll = get_incidents_collection(db=db, settings=cfg)
        for inc in inc_coll.find(
            {"status": "OPEN", "telegram_message_refs": {"$size": 0}},
            {"_id": 0},
        ):
            if notifier_dispatcher is not None:
                sent_n = notifier_dispatcher.dispatch_incident_alert(inc, event_type="open")
                new_open_dispatched += len(sent_n)
            if dispatcher is not None:
                sent = dispatcher.dispatch_incident_alert(inc, event_type="open")
                new_open_dispatched += len(sent)

    def _on_verify_transition(ev: dict[str, Any]) -> None:
        if notifier_dispatcher is not None:
            notifier_dispatcher.dispatch_verification_followup(ev)
        if dispatcher is not None:
            dispatcher.dispatch_verification_followup(ev)

    # 4. Run hysteresis auto-verification & SLA escalation (dispatches follow-up notifications)
    verify_summary = verify_active_incidents(
        db,
        settings=cfg,
        now=ts,
        on_transition=_on_verify_transition if (dispatcher or notifier_dispatcher) else None,
    )

    origins: dict[str, int] = {}
    for d in batch:
        origin = str(d.get("data_origin", "SYNTHETIC"))
        origins[origin] = origins.get(origin, 0) + 1

    cycle_report: dict[str, Any] = {
        "timestamp": ts.isoformat(),
        "mode": mode,
        "scenario_mode": control_state.get("scenario_mode", "normal"),
        "target_feeder_id": control_state.get("target_feeder_id"),
        "telemetry_ingested": len(batch),
        "data_origins": origins,
        "risk_level_counts": risk_summary["risk_level_counts"],
        "new_open_alerts_dispatched": new_open_dispatched,
        "verification": verify_summary,
    }
    if hybrid_ctx is not None:
        if hasattr(hybrid_ctx, "kptcl"):
            k = hybrid_ctx.kptcl
            cycle_report["external_feeds"] = {
                "state_demand_mw": k.state_demand_mw,
                "bescom_mw": k.bescom_mw,
                "ncep_renewables_mw": k.ncep_renewables_mw,
                "pavagada_solar_mw": k.pavagada_solar_mw,
                "grid_freq_hz": k.grid_freq_hz,
                "ui_deviation_mw": k.ui_deviation_mw,
                "feed_status": hybrid_ctx.overall_status,
                "avg_ambient_c": hybrid_ctx.avg_ambient_c,
                "weather_status": hybrid_ctx.weather_status,
            }
        else:
            cycle_report["external_feeds"] = {
                "bescom_mw": hybrid_ctx.sldc.bescom_mw,
                "karnataka_demand_mw": hybrid_ctx.sldc.karnataka_demand_mw,
                "grid_freq_hz": hybrid_ctx.sldc.grid_freq_hz,
                "sldc_source": hybrid_ctx.sldc.source,
                "avg_ambient_c": hybrid_ctx.avg_ambient_c,
                "weather_source": hybrid_ctx.weather_source,
            }
    logger.info(
        "Real-time closed-loop cycle completed",
        extra={
            "mode": mode,
            "scenario_mode": cycle_report["scenario_mode"],
            "data_origins": origins,
            "risk_level_counts": cycle_report["risk_level_counts"],
            "auto_resolved": verify_summary["auto_resolved_count"],
            "escalated": verify_summary["escalated_count"],
        },
    )
    return cycle_report


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run continuous real-time telemetry streaming, risk assessment, and incident verification."
    )
    parser.add_argument(
        "--interval-seconds",
        type=float,
        default=5.0,
        help="Seconds between streaming/assessment cycles (default: 5.0).",
    )
    parser.add_argument(
        "--window-minutes",
        type=int,
        default=1,
        help="Rolling lookback window in minutes (default: 1 for crisp live crisis demos).",
    )
    parser.add_argument(
        "--max-cycles",
        type=int,
        default=None,
        help="Stop after N cycles (omit to run continuously until Ctrl+C).",
    )
    parser.add_argument(
        "--mode",
        choices=["live_hybrid", "synthetic"],
        default="live_hybrid",
        help="Telemetry generation mode: live_hybrid (BESCOM/KPTCL + Open-Meteo + IEEE C57.91) or synthetic.",
    )
    parser.add_argument(
        "--offline-only",
        action="store_true",
        help="Skip live external HTTP calls in live_hybrid mode and use cached/fallback feeds.",
    )
    parser.add_argument(
        "--scenario",
        choices=["normal", "overload_fault", "crew_repair"],
        default=None,
        help="Optional initial scenario_mode written to grid_control_state on startup.",
    )
    parser.add_argument(
        "--target-feeder-id",
        type=str,
        default=None,
        help="Optional feeder_id targeted when scenario_mode=overload_fault.",
    )
    parser.add_argument("--no-telegram", action="store_true", help="Disable Telegram dispatching.")
    parser.add_argument("--telegram-dry-run", action="store_true", help="Force Telegram dry-run mode.")
    parser.add_argument("--no-ntfy", action="store_true", help="Disable ntfy/Email/Console multi-channel notifier.")
    parser.add_argument("--dry-run", action="store_true", help="Force Console dry-run mode for ntfy & email notifiers.")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed.")
    parser.add_argument("--in-memory", action="store_true", help="Run against in-memory mongomock.")
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)

    stop_requested = False

    def _handle_sig(signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        logger.info("Shutdown signal received; stopping real-time runner", extra={"signal": signum})
        stop_requested = True

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, _handle_sig)
        except (ValueError, OSError):
            pass

    mock_client: Any = None
    try:
        if args.in_memory:
            import mongomock

            mock_client = mongomock.MongoClient(tz_aware=True)
            db = mock_client[settings.mongodb_db]
        else:
            db = get_database(settings)

        assets = ensure_realtime_bootstrap(db, settings, seed=args.seed)
        if args.scenario is not None:
            set_control_state(
                db,
                scenario_mode=args.scenario,
                target_feeder_id=args.target_feeder_id,
                updated_by="cli",
                settings=settings,
            )

        dispatcher = (
            None
            if args.no_telegram
            else TelegramAlertDispatcher(
                db,
                settings=settings,
                dry_run=True if (args.telegram_dry_run or args.dry_run) else None,
            )
        )
        notifier_dispatcher = (
            None
            if args.no_ntfy
            else CompositeAlertDispatcher(
                db,
                settings=settings,
                dry_run=True if args.dry_run else None,
            )
        )
        rng = random.Random(args.seed)
        weather_client = OpenMeteoWeatherClient(offline_only=args.offline_only or args.in_memory)
        sldc_client = KptclSldcClient(offline_only=args.offline_only or args.in_memory)
        cycles_run = 0
        last_report: dict[str, Any] = {}

        while not stop_requested:
            last_report = run_realtime_cycle(
                db,
                assets,
                settings=settings,
                window_minutes=args.window_minutes,
                mode=args.mode,
                weather_client=weather_client,
                sldc_client=sldc_client,
                offline_only=args.offline_only or args.in_memory,
                dispatcher=dispatcher,
                notifier_dispatcher=notifier_dispatcher,
                rng=rng,
            )
            cycles_run += 1
            if args.max_cycles is not None and cycles_run >= args.max_cycles:
                break
            time.sleep(max(0.1, args.interval_seconds))

        print(json.dumps({"cycles_run": cycles_run, "last_cycle": last_report}, indent=2, default=str))
        return 0
    finally:
        if mock_client is not None:
            mock_client.close()
        else:
            close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
