"""Streamlit ADMS / SCADA Control Room entrypoint (ISA-101 / ISA-18.2, zero emojis).

Launch with:
    streamlit run src/ui/dashboard.py
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# Ensure repository root is importable when launched via `streamlit run src/ui/dashboard.py`
_PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from src.config import GridSettings
from src.db.connection import check_connection
from src.ingest.simulator import FaultProfile, load_or_seed_topology, run_simulation_ingest
from src.logging_utils import configure_logging, get_logger
from src.risk.risk_runner import run_risk_pipeline
from src.ui.components import (
    render_adms_header,
    render_cold_start_guide,
    render_sidebar_brand,
    render_sidebar_storage_card,
)
from src.ui.data import (
    UNIFIED_STORAGE_MODE,
    _load_dashboard_frames,
    bootstrap_live_atlas_database,
    build_demo_database,
    build_feeder_rollup_df,
    can_trigger_live_actions,
    compact_historical_snapshots,
    compute_kpis,
    create_live_feed_collectors,
    create_unified_mirrored_database,
    get_cold_start_status,
    get_live_collection_stats,
    is_mongodb_uri_configured,
    load_asset_telemetry_df,
    load_benchmark_report_json,
    load_benchmark_report_markdown,
    load_external_provenance,
    load_kptcl_history_df,
    reset_demo_state,
    run_live_atlas_explain_profiler,
    run_system_health_diagnostics,
    send_test_ntfy_alert,
    sync_live_grid_feeds_now,
    trigger_risk_pipeline_safe,
)
from src.ui.styles import (
    ISA101_SCADA_CSS,
    RISK_LEVEL_COLORS,
    RISK_LEVEL_ORDER,
    ensure_ist,
    ensure_utc,
    format_incident_badge,
    format_risk_badge,
    now_ist_str,
)
from src.ui.tabs import (
    render_tab_l1_overview,
    render_tab_l2_diagnostics,
    render_tab_l3_alarms,
    render_tab_l4_engine,
)

logger = get_logger(__name__)

__all__ = [
    "RISK_LEVEL_COLORS",
    "RISK_LEVEL_ORDER",
    "UNIFIED_STORAGE_MODE",
    "_load_dashboard_frames",
    "bootstrap_live_atlas_database",
    "build_demo_database",
    "build_feeder_rollup_df",
    "can_trigger_live_actions",
    "compact_historical_snapshots",
    "compute_kpis",
    "create_live_feed_collectors",
    "create_unified_mirrored_database",
    "format_incident_badge",
    "format_risk_badge",
    "get_cold_start_status",
    "get_live_collection_stats",
    "is_mongodb_uri_configured",
    "load_asset_telemetry_df",
    "load_benchmark_report_json",
    "load_benchmark_report_markdown",
    "load_external_provenance",
    "load_kptcl_history_df",
    "render_streamlit_app",
    "reset_demo_state",
    "run_live_atlas_explain_profiler",
    "run_system_health_diagnostics",
    "send_test_ntfy_alert",
    "sync_live_grid_feeds_now",
    "trigger_risk_pipeline_safe",
]


def _filter_frames(
    risk_df: Any,
    incidents_df: Any,
    *,
    sel_zones: list[str],
    sel_subs: list[str],
    sel_feeders: list[str],
    sel_levels: list[str],
) -> tuple[Any, Any]:
    filtered_risk = risk_df.copy()
    if sel_zones:
        filtered_risk = filtered_risk[filtered_risk["zone_type"].isin(sel_zones)]
    if sel_subs:
        filtered_risk = filtered_risk[filtered_risk["substation_id"].isin(sel_subs)]
    if sel_feeders:
        filtered_risk = filtered_risk[filtered_risk["feeder_id"].isin(sel_feeders)]
    if sel_levels:
        filtered_risk = filtered_risk[filtered_risk["risk_level"].isin(sel_levels)]

    filtered_incidents = incidents_df.copy()
    if not filtered_incidents.empty:
        if sel_zones and "zone_type" in filtered_incidents.columns:
            filtered_incidents = filtered_incidents[filtered_incidents["zone_type"].isin(sel_zones)]
        if sel_subs and "substation_id" in filtered_incidents.columns:
            filtered_incidents = filtered_incidents[filtered_incidents["substation_id"].isin(sel_subs)]
        if sel_feeders and "feeder_id" in filtered_incidents.columns:
            filtered_incidents = filtered_incidents[filtered_incidents["feeder_id"].isin(sel_feeders)]
        if sel_levels and "risk_level" in filtered_incidents.columns:
            filtered_incidents = filtered_incidents[filtered_incidents["risk_level"].isin(sel_levels)]
    return filtered_risk, filtered_incidents


def _sync_streamlit_secrets_to_env(st_module: Any) -> None:
    """Mirror top-level scalar Streamlit Cloud secrets into os.environ without overriding existing env vars."""
    try:
        secrets = st_module.secrets
        for key, value in secrets.items():
            if isinstance(key, str) and isinstance(value, (str, int, float, bool)):
                os.environ.setdefault(key, str(value))
    except Exception:
        # No secrets.toml configured (normal in local dev and CI)
        return


def _probe_mongodb_cached(
    st_module: Any,
    settings: GridSettings,
    *,
    force_demo: bool,
    ttl_seconds: float = 30.0,
) -> tuple[bool, str]:
    """Check MongoDB reachability with session caching and a fast localhost probe timeout."""
    if force_demo:
        return False, ""

    now_ts = datetime.now(timezone.utc).timestamp()
    cache_key = (
        is_mongodb_uri_configured(settings),
        settings.mongodb_host,
        settings.mongodb_port,
        settings.mongodb_db,
    )
    cached = st_module.session_state.get("_mongo_probe_cache")
    if (
        isinstance(cached, dict)
        and cached.get("key") == cache_key
        and (now_ts - float(cached.get("ts", 0.0))) < ttl_seconds
    ):
        return bool(cached["reachable"]), str(cached["error"])

    probe_settings = (
        settings
        if is_mongodb_uri_configured(settings)
        else settings.model_copy(update={"mongodb_timeout_ms": min(settings.mongodb_timeout_ms, 1000)})
    )
    live_reachable = False
    live_error = ""
    try:
        check_connection(probe_settings)
        live_reachable = True
    except Exception as exc:
        live_error = str(exc)

    st_module.session_state["_mongo_probe_cache"] = {
        "key": cache_key,
        "ts": now_ts,
        "reachable": live_reachable,
        "error": live_error,
    }
    return live_reachable, live_error


_SHARED_ATLAS_DB_CACHE: dict[tuple[str, bool, bool], Any] = {}


def _acquire_shared_atlas_mirrored_db(
    st_module: Any,
    db_name: str,
    real_osm: bool,
    live_feeds: bool,
    *,
    settings: GridSettings,
    fault_profile: FaultProfile,
    kptcl_collector: Any,
    weather_collector: Any,
) -> Any:
    """Return a single process-wide Atlas + RAM MirroredDatabase so tabs share one bounded hot backup."""
    _ = st_module
    key = (db_name, bool(real_osm), bool(live_feeds))
    cached = _SHARED_ATLAS_DB_CACHE.get(key)
    if cached is not None:
        return cached
    db = create_unified_mirrored_database(
        settings,
        live_reachable=True,
        fault_profile=fault_profile,
        use_real_osm=real_osm,
        use_live_feeds=live_feeds,
        kptcl_collector=kptcl_collector,
        weather_collector=weather_collector,
    )
    _SHARED_ATLAS_DB_CACHE[key] = db
    return db


def render_streamlit_app() -> None:
    """Orchestrate sidebar controls and fragment-refreshed ISA-101 4-level ADMS body."""
    import streamlit as st

    st.set_page_config(
        page_title="Grid Risk Engine // ADMS Control Room",
        layout="wide",
        initial_sidebar_state="expanded",
    )
    st.markdown(ISA101_SCADA_CSS, unsafe_allow_html=True)

    _sync_streamlit_secrets_to_env(st)
    settings = GridSettings()
    force_demo = os.environ.get("GRID_UI_DEMO_ONLY", "").strip().lower() in {"1", "true", "yes"}
    force_offline = os.environ.get("GRID_UI_OFFLINE_ONLY", "").strip().lower() in {"1", "true", "yes"}
    live_reachable, _live_error = _probe_mongodb_cached(st, settings, force_demo=force_demo)
    source_mode = UNIFIED_STORAGE_MODE

    # Sidebar — Brand Lockup, Unified Storage Card & Streamlined Session Controls
    with st.sidebar:
        brand_slot = st.empty()
        storage_slot = st.empty()
        reconnect_slot = st.empty()

        st.markdown('<div class="adms-section-hdr">LIVE FEEDS &amp; CADENCE</div>', unsafe_allow_html=True)
        live_feeds_enabled = st.toggle(
            "Live External Feeds (KPTCL + Weather)",
            value=not force_offline,
            help="Poll live Karnataka KPTCL SLDC demand/frequency/ESCOMs and Open-Meteo Bengaluru substation weather.",
        )
        auto_refresh = st.toggle(
            "Auto-Sync (KPTCL 60s Cadence)",
            value=True,
            help="Automatically polls KPTCL SLDC on its real 60-second SCADA web publish cycle (Open-Meteo refreshes every 15 min).",
        )

        with st.expander("Session & Topology Settings", expanded=False):
            use_real_osm = st.toggle(
                "Real Bengaluru OSM Substations",
                value=True,
                help="Anchor grid hierarchy to real KPTCL/BESCOM substation GPS coordinates from OpenStreetMap.",
            )
            fault_profile: FaultProfile = st.selectbox(
                "Simulation Fault Profile",
                options=["mixed_stress", "extreme_storm", "normal"],
                index=0,
            )
            operator_name = st.text_input("Operator ID", value="shift-lead-01")
            refresh_interval_s = st.select_slider(
                "Upstream Poll Cadence (s)",
                options=[60, 120, 300],
                value=60,
                disabled=not auto_refresh,
                help="Matches KPTCL SLDC's authentic 60s refresh schedule (no synthetic 1s interpolation).",
            )

    collector_key = f"_live_collectors_offline{int(not live_feeds_enabled)}"
    if collector_key not in st.session_state:
        st.session_state[collector_key] = create_live_feed_collectors(offline_only=not live_feeds_enabled)
    kptcl_collector, weather_collector = st.session_state[collector_key]

    # Single Unified Dual-Write Storage Engine: MongoDB Atlas Primary + Always-Warm In-Memory Hot Backup
    if live_reachable:
        db_cache_key = f"_unified_atlas_db_{settings.mongodb_db}"
        with st.spinner("Connecting MongoDB Atlas Primary & hydrating In-Memory Hot Backup..."):
            db = _acquire_shared_atlas_mirrored_db(
                st,
                settings.mongodb_db,
                use_real_osm,
                live_feeds_enabled,
                settings=settings,
                fault_profile=fault_profile,
                kptcl_collector=kptcl_collector,
                weather_collector=weather_collector,
            )
        if "_last_auto_tick_ts" not in st.session_state:
            st.session_state["_last_auto_tick_ts"] = datetime.now(timezone.utc).timestamp()
    else:
        db_cache_key = f"_unified_ram_db_{fault_profile}_osm{int(use_real_osm)}_live{int(live_feeds_enabled)}"
        if db_cache_key not in st.session_state:
            spinner_txt = (
                "Initializing In-Memory Hot Backup & polling live KPTCL SLDC (60s) + Open-Meteo (15m)..."
                if live_feeds_enabled
                else "Initializing In-Memory Hot Backup digital twin..."
            )
            with st.spinner(spinner_txt):
                st.session_state[db_cache_key] = create_unified_mirrored_database(
                    settings,
                    live_reachable=False,
                    fault_profile=fault_profile,
                    use_real_osm=use_real_osm,
                    use_live_feeds=live_feeds_enabled,
                    kptcl_collector=kptcl_collector,
                    weather_collector=weather_collector,
                )
                st.session_state["_last_auto_tick_ts"] = datetime.now(timezone.utc).timestamp()
        db = st.session_state[db_cache_key]
    now_mono = datetime.now(timezone.utc).timestamp()
    ms_sig = (
        db_cache_key,
        int(getattr(db, "dual_writes_total", 0)),
        int(getattr(db, "mirror_only_writes", 0)),
        bool(getattr(db, "failover_active", False)),
    )
    cached_ms = st.session_state.get("_cached_mirror_summary")
    if (
        isinstance(cached_ms, dict)
        and cached_ms.get("sig") == ms_sig
        and (now_mono - float(cached_ms.get("ts", 0.0))) < 25.0
    ):
        mirror_summary = cached_ms["data"]
    else:
        mirror_summary = db.mirror_health_summary(settings)
        st.session_state["_cached_mirror_summary"] = {"sig": ms_sig, "ts": now_mono, "data": mirror_summary}
    mirror_status = str(mirror_summary["mode_label"])

    render_sidebar_brand(
        brand_slot,
        source_mode=source_mode,
        live_reachable=bool(db.is_primary_active),
        live_feeds_active=live_feeds_enabled,
        mirror_status=mirror_status,
    )
    with storage_slot.container():
        render_sidebar_storage_card(mirror_summary)

    if db.failover_active and db.has_primary:
        with reconnect_slot.container():
            if st.button("Reconnect Atlas & Resync Backup", key="btn_sidebar_reconnect", width="stretch"):
                resync_res = db.resync_mirror_to_primary(settings)
                if resync_res.get("ok"):
                    st.session_state.pop("_cached_mirror_summary", None)
                    st.success(f"Reconnected Atlas & resynced {resync_res['total_pushed']} docs.")
                    st.rerun()
                else:
                    st.warning(f"Atlas still unreachable: {resync_res.get('reason', 'timeout')}")

    can_trigger = can_trigger_live_actions(source_mode, live_reachable)

    # Sidebar — Pipeline & Baseline Controls (immediately accessible above the fold)
    with st.sidebar:
        st.markdown('<div class="adms-section-hdr">PIPELINE &amp; BASELINE</div>', unsafe_allow_html=True)
        window_minutes = st.slider("Risk Lookback Window (min)", min_value=30, max_value=240, value=90, step=15)
        if st.button(
            "Sync Live Feeds (KPTCL + Weather)",
            key="btn_sidebar_sync_live",
            disabled=not can_trigger,
            width="stretch",
        ):
            with st.spinner("Polling KPTCL SLDC + Open-Meteo Bengaluru weather (Dual-Write)..."):
                sres = sync_live_grid_feeds_now(
                    db,
                    settings,
                    offline_only=not live_feeds_enabled,
                    kptcl_collector=kptcl_collector,
                    weather_collector=weather_collector,
                    force_refresh=True,
                )
            if sres.get("ok"):
                st.session_state["_last_auto_tick_ts"] = datetime.now(timezone.utc).timestamp()
                st.session_state.pop("_cached_mirror_summary", None)
                sd_txt = f"{sres['state_demand_mw']:,.0f} MW" if sres.get("state_demand_mw") is not None else "n/a"
                f_txt = f"{sres['grid_freq_hz']:.2f} Hz" if sres.get("grid_freq_hz") is not None else "n/a"
                st.success(f"Dual-Write Sync [{sres['feed_status']}]: {sd_txt} | {f_txt}")
                st.rerun()
            else:
                st.error(sres.get("error", "Live feed sync failed."))

        if st.button("Run Risk Pipeline", type="primary", disabled=not can_trigger, width="stretch"):
            with st.spinner("Executing unified MongoDB + RAM backup risk pipeline..."):
                outcome = trigger_risk_pipeline_safe(
                    db, settings, window_minutes=window_minutes, fault_profile=fault_profile
                )
            if outcome["ok"]:
                st.session_state.pop("_cached_mirror_summary", None)
                st.success(outcome["message"])
                st.rerun()
            else:
                st.error(outcome["message"])

        with st.expander("Batch Stress Simulation", expanded=False):
            sim_scenario = st.selectbox("Scenario", options=["evening_peak_heatwave", "baseline"])
            sim_records = st.number_input("Records to Ingest", min_value=570, max_value=25000, value=3420, step=570)
            if st.button("Simulate Stress + Assess", disabled=not can_trigger, width="stretch"):
                with st.spinner(f"Ingesting {int(sim_records):,} {sim_scenario} readings (Dual-Write)..."):
                    try:
                        assets = load_or_seed_topology(db, settings)
                        run = run_simulation_ingest(
                            db,
                            settings,
                            assets,
                            records=int(sim_records),
                            days=1.0,
                            interval_sec=60,
                            batch_size=1000,
                            scenario=sim_scenario,
                            validate_sample=100,
                        )
                        res = run_risk_pipeline(
                            db,
                            window_minutes=window_minutes,
                            as_of="latest",
                            rolling_window_minutes=15,
                            mode="auto",
                            settings=settings,
                        )
                        st.session_state.pop("_cached_mirror_summary", None)
                        st.success(
                            f"Ingested {run.stats.inserted:,} docs ({sim_scenario}); scored "
                            f"{res['snapshots_written']} assets "
                            f"(P1={res['risk_level_counts'].get('CRITICAL', 0)}, "
                            f"P2={res['risk_level_counts'].get('HIGH', 0)})."
                        )
                        st.rerun()
                    except Exception as exc:
                        st.error(f"Stress simulation failed: {type(exc).__name__}: {exc}")

        with st.expander("Reset Demo Baseline", expanded=False):
            st.caption(
                "Clears stale historical incidents and snapshots in both Atlas and RAM Backup, refreshes "
                "Bengaluru substation coordinates, resets control state to normal, and scores a clean baseline."
            )
            confirm_reset = st.checkbox("Confirm baseline reset", value=False, key="confirm_reset_demo_baseline")
            if st.button("Reset Demo Baseline", disabled=(not can_trigger) or (not confirm_reset), width="stretch"):
                with st.spinner("Resetting unified Atlas + RAM backup to clean baseline..."):
                    res = reset_demo_state(
                        db,
                        settings,
                        fault_profile="normal",
                        duration_minutes=30,
                        updated_by=operator_name,
                        use_real_osm=use_real_osm,
                        use_live_feeds=live_feeds_enabled,
                        kptcl_collector=kptcl_collector,
                        weather_collector=weather_collector,
                    )
                st.session_state["_last_auto_tick_ts"] = datetime.now(timezone.utc).timestamp()
                st.session_state.pop("_cached_mirror_summary", None)
                st.success(
                    f"Baseline restored: cleared {res['incidents_cleared']} incidents and "
                    f"{res['snapshots_cleared']} snapshots; refreshed {res['assets_refreshed']} assets."
                )
                st.rerun()

    # Derive cold-start status from mirror_summary directly (0 extra Atlas RPCs!)
    ms_counts = {
        r["Collection"]: int(
            r["MongoDB Atlas"] if (mirror_summary.get("primary_active") and r.get("MongoDB Atlas") is not None) else r["In-Memory Backup"]
        )
        for r in mirror_summary.get("collections", [])
    }
    cold_start = {
        "counts": {
            "grid_topology": ms_counts.get(settings.topology_collection, 0),
            "grid_telemetry": ms_counts.get(settings.telemetry_collection, 0),
            "risk_snapshots": ms_counts.get(settings.risk_collection, 0),
            "grid_incidents": ms_counts.get(settings.incidents_collection, 0),
        },
        "needs_topology": ms_counts.get(settings.topology_collection, 0) == 0,
        "needs_telemetry": ms_counts.get(settings.telemetry_collection, 0) == 0,
        "needs_risk": ms_counts.get(settings.risk_collection, 0) == 0,
        "is_cold_start": ms_counts.get(settings.risk_collection, 0) == 0,
    }
    if cold_start["is_cold_start"]:
        render_adms_header(
            kpis=None,
            operator_name=operator_name,
            sync_utc_str="COLD START",
            source_mode=source_mode,
            mirror_status=mirror_status,
        )
        if db.is_primary_active:
            with st.container(border=True):
                st.markdown("#### ONE-CLICK LIVE MONGODB ATLAS + RAM BACKUP INITIALIZATION")
                st.caption(
                    "Creates native MongoDB Time Series collection (`grid_telemetry`) & compound indexes, "
                    "seeds 6 real Bengaluru OSM KPTCL/BESCOM substations (60 assets), polls live KPTCL SLDC "
                    "(60s) + Open-Meteo Bengaluru weather (15m), executes native `$setWindowFields` + `$merge`, "
                    "computes `$graphLookup` cascading risk, and mirrors every document into the RAM hot backup."
                )
                if st.button(
                    "Initialize Unified Atlas + RAM Backup (OSM Bengaluru + Live KPTCL + Time Series)",
                    type="primary",
                    key="btn_cold_start_atlas_init",
                ):
                    with st.spinner(
                        "Initializing native MongoDB Time Series, seeding real Bengaluru OSM substations, "
                        "polling live KPTCL SLDC + Open-Meteo, and mirroring into RAM hot backup..."
                    ):
                        boot = bootstrap_live_atlas_database(
                            db,
                            settings,
                            fault_profile=fault_profile,
                            duration_minutes=30,
                            use_real_osm=use_real_osm,
                            use_live_feeds=live_feeds_enabled,
                            updated_by=operator_name,
                            kptcl_collector=kptcl_collector,
                            weather_collector=weather_collector,
                        )
                    if boot.get("ok"):
                        st.session_state["_last_auto_tick_ts"] = datetime.now(timezone.utc).timestamp()
                        st.session_state.pop("_cached_mirror_summary", None)
                        st.success(
                            f"Unified Atlas + RAM Ready ({boot['risk_mode']}, native_ts={boot['timeseries_native']}): "
                            f"seeded {boot['assets_seeded']} Bengaluru assets, ingested {boot['telemetry_inserted']:,} docs, "
                            f"scored {boot['snapshots_written']} snapshots ({boot['elevated_upstream_assets']} cascading upstream)."
                        )
                        st.rerun()
                    else:
                        st.error(f"Atlas initialization failed: {boot.get('error', 'unknown error')}")
        render_cold_start_guide(cold_start, source_mode)
        return

    initial_frames = _load_dashboard_frames(db, settings, zone_type=None)
    initial_risk_df = initial_frames["risk_df"]
    if initial_risk_df.empty:
        render_adms_header(
            kpis=None,
            operator_name=operator_name,
            sync_utc_str="NO SNAPSHOTS",
            source_mode=source_mode,
            mirror_status=mirror_status,
        )
        render_cold_start_guide(cold_start, source_mode)
        return

    with st.sidebar:
        st.space("small")
        zone_opts = sorted(initial_risk_df["zone_type"].dropna().unique().tolist())
        all_sub_opts = sorted(initial_risk_df["substation_id"].dropna().unique().tolist())
        all_fdr_opts = sorted(initial_risk_df["feeder_id"].dropna().unique().tolist())
        lvl_opts = [lvl for lvl in RISK_LEVEL_ORDER if lvl in set(initial_risk_df["risk_level"])]

        with st.expander(
            f"Topology Filters ({len(all_sub_opts)} Subs / {len(all_fdr_opts)} Feeders)",
            expanded=False,
        ):
            sel_zones = st.multiselect("Zone Type", options=zone_opts, default=zone_opts)
            sub_pool = initial_risk_df[initial_risk_df["zone_type"].isin(sel_zones)] if sel_zones else initial_risk_df
            sub_opts = sorted(sub_pool["substation_id"].dropna().unique().tolist())
            sel_subs = st.multiselect("Substation ID", options=sub_opts, default=sub_opts)

            fdr_pool = sub_pool[sub_pool["substation_id"].isin(sel_subs)] if sel_subs else sub_pool
            fdr_opts = sorted(fdr_pool["feeder_id"].dropna().unique().tolist())
            sel_feeders = st.multiselect("Feeder ID", options=fdr_opts, default=fdr_opts)

            sel_levels = st.multiselect(
                "Priority Tier",
                options=lvl_opts,
                default=lvl_opts,
                format_func=format_risk_badge,
            )

    # Fragment-scoped live telemetry/KPI/tab body: polls on KPTCL SLDC's real 60s cadence without sidebar flicker
    run_every = refresh_interval_s if auto_refresh else None
    _fresh_frames_holder: dict[str, Any] = {"frames": initial_frames}

    @st.fragment(run_every=run_every)
    def _render_live_control_room_body() -> None:
        if auto_refresh and can_trigger:
            now_ts = datetime.now(timezone.utc).timestamp()
            last_tick = float(st.session_state.get("_last_auto_tick_ts", now_ts))
            if "_last_auto_tick_ts" not in st.session_state:
                st.session_state["_last_auto_tick_ts"] = now_ts
            elif (now_ts - last_tick) >= max(55.0, float(refresh_interval_s) - 2.0):
                # Stamp BEFORE polling so overlapping fragment ticks never trigger a rerun storm
                st.session_state["_last_auto_tick_ts"] = now_ts
                sync_live_grid_feeds_now(
                    db,
                    settings,
                    offline_only=not live_feeds_enabled,
                    kptcl_collector=kptcl_collector,
                    weather_collector=weather_collector,
                    force_refresh=False,
                )
                st.session_state["_last_auto_tick_ts"] = datetime.now(timezone.utc).timestamp()
                st.session_state.pop("_cached_mirror_summary", None)
                st.rerun()

        frames = _fresh_frames_holder.pop("frames", None) or _load_dashboard_frames(db, settings, zone_type=None)
        risk_df = frames["risk_df"]
        incidents_df = frames["incidents_df"]

        filtered_risk, filtered_incidents = _filter_frames(
            risk_df,
            incidents_df,
            sel_zones=sel_zones,
            sel_subs=sel_subs,
            sel_feeders=sel_feeders,
            sel_levels=sel_levels,
        )
        active_mirror_status = mirror_status
        if filtered_risk.empty:
            render_adms_header(
                kpis=None,
                operator_name=operator_name,
                sync_utc_str="FILTERED EMPTY",
                source_mode=source_mode,
                mirror_status=active_mirror_status,
            )
            st.warning("No grid assets match the active topology filters.")
            return

        kpis = compute_kpis(filtered_risk, filtered_incidents)
        ordered_risk = filtered_risk.sort_values("risk_score", ascending=False).reset_index(drop=True)
        latest_ts = (
            ensure_ist(ordered_risk["window_end"].dropna().max())
            if not ordered_risk["window_end"].dropna().empty
            else None
        )
        sync_utc_str = (
            latest_ts.strftime("%Y-%m-%d %H:%M IST")
            if latest_ts
            else now_ist_str("%Y-%m-%d %H:%M IST")
        )
        provenance = load_external_provenance(db, settings)

        render_adms_header(
            kpis=kpis,
            operator_name=operator_name,
            sync_utc_str=sync_utc_str,
            source_mode=source_mode,
            feed_status=str(provenance.get("feed_status", "")),
            mirror_status=active_mirror_status,
        )

        tab_l1, tab_l2, tab_l3, tab_l4 = st.tabs(
            [
                "L1 // SYSTEM OVERVIEW",
                "L2 // FEEDER & ASSET DIAGNOSTICS",
                "L3 // ALARM LEDGER & VERIFICATION",
                "L4 // MONGODB DATA ENGINE & BENCHMARKS",
            ]
        )
        with tab_l1:
            render_tab_l1_overview(
                db=db,
                settings=settings,
                risk_df=risk_df,
                filtered_risk=filtered_risk,
                ordered_risk=ordered_risk,
                kpis=kpis,
                provenance=provenance,
                operator_name=operator_name,
                source_mode=source_mode,
                can_trigger=can_trigger,
                live_feeds_enabled=live_feeds_enabled,
                kptcl_collector=kptcl_collector,
                weather_collector=weather_collector,
            )
        with tab_l2:
            render_tab_l2_diagnostics(
                db=db,
                settings=settings,
                ordered_risk=ordered_risk,
                window_minutes=window_minutes,
                provenance=provenance,
            )
        with tab_l3:
            render_tab_l3_alarms(
                db=db,
                settings=settings,
                filtered_incidents=filtered_incidents,
                operator_name=operator_name,
            )
        with tab_l4:
            render_tab_l4_engine(db=db, settings=settings, mirror_summary=mirror_summary)

    _render_live_control_room_body()


def _is_running_in_streamlit() -> bool:
    try:
        from streamlit.runtime import exists

        if exists():
            return True
    except Exception:
        pass
    try:
        from streamlit.runtime.scriptrunner import get_script_run_ctx

        return get_script_run_ctx() is not None
    except Exception:
        return False


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Grid Risk Engine ADMS / SCADA Control Room launcher & health checker."
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Run a self-check building demo dashboard data frames without launching a web server.",
    )
    parser.add_argument(
        "--fault-profile",
        choices=["normal", "mixed_stress", "extreme_storm"],
        default="mixed_stress",
        help="Fault profile for --check demo validation.",
    )
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)
    if args.check:
        db, meta = build_demo_database(fault_profile=args.fault_profile, settings=settings)
        frames = _load_dashboard_frames(db, settings, zone_type=None)
        kpis = compute_kpis(frames["risk_df"], frames["incidents_df"])
        feeder_rollup = build_feeder_rollup_df(frames["risk_df"])
        summary = {
            "status": "ok",
            "assets_loaded": len(frames["risk_df"]),
            "incidents_loaded": len(frames["incidents_df"]),
            "feeder_rollup_rows": len(feeder_rollup),
            "kpis": kpis,
            "pipeline": meta,
        }
        logger.info("Dashboard self-check succeeded", extra=summary)
        print(json.dumps(summary, indent=2, default=str))
        return 0

    print("Launch the ADMS Control Room dashboard with:\n  streamlit run src/ui/dashboard.py")
    return 0


if _is_running_in_streamlit():
    render_streamlit_app()
elif __name__ == "__main__":
    raise SystemExit(main())
