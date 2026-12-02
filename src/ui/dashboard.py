"""Streamlit Control Room Dashboard for Grid Risk Engine (Live MongoDB + Demo Mode).

Launch with:
    streamlit run src/ui/dashboard.py
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

# Ensure repository root is importable when launched via `streamlit run src/ui/dashboard.py`
_PROJECT_ROOT = str(Path(__file__).resolve().parents[2])
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from scripts.run_pipeline import run_end_to_end_pipeline
from scripts.run_realtime import (
    ensure_realtime_bootstrap,
    get_control_state,
    run_realtime_cycle,
    set_control_state,
)
from scripts.seed_topology import generate_hierarchical_topology, seed_topology
from src.alerts.incident_manager import (
    ACTIVE_INCIDENT_STATUSES,
    acknowledge_incident,
    escalate_incident,
    mark_fix_applied,
)
from src.alerts.verifier import verify_active_incidents
from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.connection import (
    check_connection,
    get_database,
    get_incidents_collection,
    get_risk_snapshots_collection,
    get_telemetry_collection,
    get_topology_collection,
)
from src.ingest.simulator import (
    FaultProfile,
    generate_telemetry_readings,
    ingest_telemetry_batches,
    load_or_seed_topology,
    run_simulation_ingest,
)
from src.logging_utils import configure_logging, get_logger
from src.risk.risk_runner import run_risk_pipeline

logger = get_logger(__name__)

RISK_LEVEL_ORDER: tuple[str, ...] = ("CRITICAL", "HIGH", "WATCH", "NORMAL")
RISK_LEVEL_COLORS: dict[str, str] = {
    "CRITICAL": "#ef4444",
    "HIGH": "#f97316",
    "WATCH": "#eab308",
    "NORMAL": "#22c55e",
}
_TIER_TO_LEVEL: dict[str, str] = {
    "CRITICAL": "CRITICAL",
    "HIGH": "HIGH",
    "MODERATE": "WATCH",
    "LOW": "NORMAL",
}


def is_mongodb_uri_configured(settings: GridSettings) -> bool:
    """Return True when MONGODB_URI (or GRID_MONGO_URI) is explicitly configured in env/.env."""
    return bool(settings.mongodb_uri is not None and settings.mongodb_uri.get_secret_value().strip())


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


def build_demo_database(
    fault_profile: FaultProfile = "mixed_stress",
    duration_minutes: int = 30,
    seed: int = 42,
    settings: GridSettings | None = None,
) -> tuple[Any, dict[str, Any]]:
    """Spin up an in-memory mongomock database populated with a full risk pipeline run."""
    import mongomock

    cfg = settings or GridSettings()
    client = mongomock.MongoClient(tz_aware=True)
    db = client[cfg.mongodb_db]
    initialize_collections(db, cfg)

    end_time = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    assets = generate_hierarchical_topology(seed=seed, as_of=end_time)
    seed_topology(db, assets, cfg)

    readings = generate_telemetry_readings(
        assets=assets,
        duration_minutes=duration_minutes,
        interval_seconds=60,
        end_time=end_time,
        fault_profile=fault_profile,
        nominal_frequency_hz=cfg.nominal_frequency_hz,
        seed=seed,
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
    return db, {
        "aggregation": risk_summary,
        "incidents": risk_summary.get("incidents", {}),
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
            return {
                "ok": True,
                "mode": "full_seed_and_assess",
                "message": (
                    f"Seeded {pipeline_report['topology']['total_assets']} assets, ingested "
                    f"{pipeline_report['ingestion']['inserted_docs']:,} telemetry docs, and scored "
                    f"{risk_report['snapshots_written']} assets "
                    f"(CRITICAL={risk_report['risk_level_counts'].get('CRITICAL', 0)}, "
                    f"HIGH={risk_report['risk_level_counts'].get('HIGH', 0)})."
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
        return {
            "ok": True,
            "mode": "risk_assessment",
            "message": (
                f"Risk pipeline completed ({risk_report['mode']}): "
                f"{risk_report['snapshots_written']} snapshots updated "
                f"[CRITICAL={risk_report['risk_level_counts'].get('CRITICAL', 0)}, "
                f"HIGH={risk_report['risk_level_counts'].get('HIGH', 0)}, "
                f"WATCH={risk_report['risk_level_counts'].get('WATCH', 0)}]."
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

    risk_level = doc.get("risk_level") or _TIER_TO_LEVEL.get(str(doc.get("risk_tier", "LOW")), "NORMAL")
    risk_tier = doc.get("risk_tier") or (
        "CRITICAL" if risk_level == "CRITICAL" else "HIGH" if risk_level == "HIGH" else "MODERATE" if risk_level == "WATCH" else "LOW"
    )

    load_ratio = doc.get("load_utilization_ratio")
    if load_ratio is None:
        load_ratio = float(doc.get("max_utilization_pct", 0.0)) / 100.0
    max_util_pct = round(float(doc.get("max_utilization_pct", float(load_ratio) * 100.0)), 1)

    oil_temp = doc.get("max_oil_temp_c")
    if oil_temp is None and isinstance(metrics, dict):
        oil_temp = metrics.get("max_oil_temp_c")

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

    return {
        "asset_id": str(doc["asset_id"]),
        "asset_name": str(doc.get("asset_name", t.get("name", doc["asset_id"]))),
        "asset_type": str(doc.get("asset_type", t.get("asset_type", "unknown"))),
        "zone_type": str(doc.get("zone_type", t.get("zone_type", "unknown"))),
        "substation_id": str(doc.get("substation_id", t.get("substation_id", "UNKNOWN"))),
        "feeder_id": str(doc.get("feeder_id", t.get("feeder_id", "UNKNOWN"))),
        "risk_score": round(float(doc.get("risk_score", 0.0)), 2),
        "risk_level": str(risk_level),
        "risk_tier": str(risk_tier),
        "dominant_driver": str(doc.get("dominant_driver", "nominal")),
        "load_utilization_ratio": round(float(load_ratio), 4),
        "avg_utilization_pct": round(float(doc.get("avg_utilization_pct", 0.0)), 1),
        "max_utilization_pct": max_util_pct,
        "thermal_stress_index": round(float(doc.get("thermal_stress_index", 0.0)), 1),
        "power_quality_penalty": round(float(doc.get("power_quality_penalty", 0.0)), 1),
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
        "lon": coords[0],
        "lat": coords[1],
    }


def _load_dashboard_frames(db: Any, settings: GridSettings, zone_type: str | None = None) -> dict[str, Any]:
    """Load normalized topology, latest risk_snapshots, and grid_incidents DataFrames safely."""
    import pandas as pd

    zone_filter: dict[str, Any] = (
        {"zone_type": zone_type} if zone_type and zone_type != "ALL" else {}
    )
    topology_docs = list(get_topology_collection(db, settings).find(zone_filter, {"_id": 0}))
    topo_map = {d["asset_id"]: d for d in topology_docs if "asset_id" in d}

    risk_docs = list(
        get_risk_snapshots_collection(db, settings)
        .find(zone_filter, {"_id": 0})
        .sort([("window_end", -1), ("risk_score", -1)])
    )
    latest_rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    for doc in risk_docs:
        aid = doc.get("asset_id")
        if aid and aid not in seen:
            seen.add(aid)
            latest_rows.append(_normalize_risk_doc(doc, topo_map.get(aid)))

    incident_docs = list(
        get_incidents_collection(db, settings)
        .find(zone_filter, {"_id": 0})
        .sort([("risk_score", -1), ("updated_at", -1)])
    )
    normalized_incidents: list[dict[str, Any]] = []
    for inc in incident_docs:
        inc_copy = dict(inc)
        if "risk_level" not in inc_copy:
            inc_copy["risk_level"] = _TIER_TO_LEVEL.get(str(inc_copy.get("risk_tier", "LOW")), "NORMAL")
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
        inc_copy["auto_verified"] = bool(inc_copy.get("auto_verified", False))
        norm_cnt = int(inc_copy.get("consecutive_normal_windows", 0))
        inc_copy["consecutive_normal_windows"] = norm_cnt
        inc_copy["verification_progress"] = f"{norm_cnt}/{settings.verify_consecutive_windows}"
        normalized_incidents.append(inc_copy)

    return {
        "topology_df": pd.DataFrame(topology_docs),
        "risk_df": pd.DataFrame(latest_rows),
        "incidents_df": pd.DataFrame(normalized_incidents),
    }


def compute_kpis(risk_df: Any, incidents_df: Any) -> dict[str, Any]:
    """Compute top-level control-room KPI metrics from filtered DataFrames."""
    total_assets = int(len(risk_df))
    if risk_df.empty:
        return {
            "total_assets": 0,
            "active_critical": 0,
            "active_high": 0,
            "active_total_alerts": 0,
            "peak_feeder_load_pct": 0.0,
            "avg_oil_temp_c": None,
            "mean_risk_score": 0.0,
        }

    critical_cnt = int((risk_df["risk_level"] == "CRITICAL").sum())
    high_cnt = int((risk_df["risk_level"] == "HIGH").sum())
    if not incidents_df.empty and "status" in incidents_df.columns:
        active_inc = incidents_df[incidents_df["status"].isin(list(ACTIVE_INCIDENT_STATUSES))]
        open_inc_cnt = int(len(active_inc))
    else:
        open_inc_cnt = critical_cnt + high_cnt

    peak_load = float(risk_df["max_utilization_pct"].max())
    oil_vals = risk_df["max_oil_temp_c"].dropna()
    avg_oil = float(oil_vals.mean()) if not oil_vals.empty else None
    mean_risk = float(risk_df["risk_score"].mean())

    return {
        "total_assets": total_assets,
        "active_critical": critical_cnt,
        "active_high": high_cnt,
        "active_total_alerts": open_inc_cnt,
        "peak_feeder_load_pct": round(peak_load, 1),
        "avg_oil_temp_c": round(avg_oil, 1) if avg_oil is not None else None,
        "mean_risk_score": round(mean_risk, 1),
    }


def build_feeder_rollup_df(risk_df: Any) -> Any:
    """Aggregate asset risk snapshots to feeder level with worst risk_level, reasons, and actions."""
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
                "zone_type": worst["zone_type"],
                "assets": len(grp),
                "critical_assets": int((grp["risk_level"] == "CRITICAL").sum()),
                "high_assets": int((grp["risk_level"] == "HIGH").sum()),
                "risk_level": worst["risk_level"],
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
    limit: int = 1500,
) -> Any:
    """Load recent telemetry for one asset, normalizing load (kW) and oil_temp_c across schemas."""
    import pandas as pd

    docs = list(
        get_telemetry_collection(db, settings)
        .find({"metadata.asset_id": asset_id}, {"_id": 0})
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
                "event_flag": str(d.get("event_flag", "NONE")),
            }
        )
    return pd.DataFrame(rows)


def _render_cold_start_guide(cold_start: dict[str, Any], source_mode: str) -> None:
    import streamlit as st

    counts = cold_start["counts"]
    st.info(
        "**Cold-Start Detected — Collections Need Initialization / Data**\n\n"
        f"Current counts: `grid_topology={counts['grid_topology']:,}`, "
        f"`grid_telemetry={counts['grid_telemetry']:,}`, "
        f"`risk_snapshots={counts['risk_snapshots']:,}`, "
        f"`grid_incidents={counts['grid_incidents']:,}`."
    )
    st.markdown(
        """
### Quick Setup Steps
1. **Start MongoDB** (local replica set via Docker or configure `MONGODB_URI` in `.env`):
   ```powershell
   copy .env.example .env
   docker compose up -d
   ```
2. **Initialize collections & seed power grid topology**:
   ```powershell
   python -m src.db.collections --init --list-indexes
   python -m scripts.seed_topology --init-collections --verify-idempotency
   ```
3. **Ingest telemetry & compute risk snapshots**:
   ```powershell
   python -m src.ingest.simulator --records 5000 --scenario evening_peak_heatwave
   python -m scripts.run_pipeline --mode assess-only --window-minutes 90 --verify-idempotency
   ```
   *(Or run `python -m scripts.run_pipeline --verify-idempotency`, or switch Data Source to **In-Memory Demo** in the sidebar.)*
"""
    )
    if source_mode == "Live MongoDB":
        st.caption(
            "Tip: If `MONGODB_URI` is configured in `.env`, you can also click **Run Risk Pipeline** "
            "in the sidebar to populate and score data directly from the dashboard."
        )


def render_streamlit_app() -> None:
    """Render the polished Streamlit Control Room UI for live demos."""
    import pandas as pd
    import plotly.express as px
    import plotly.graph_objects as go
    import streamlit as st

    st.set_page_config(
        page_title="Grid Risk Engine — Control Room",
        page_icon="⚡",
        layout="wide",
    )

    settings = GridSettings()
    st.title("⚡ Power Grid Risk Engine — Control Room")
    st.caption(
        "Large-Scale Energy & Power Grid Data Processing and Risk Assessment backed by MongoDB."
    )

    force_demo = os.environ.get("GRID_UI_DEMO_ONLY", "").strip().lower() in {"1", "true", "yes"}
    live_reachable = False
    live_error = ""
    if not force_demo:
        try:
            check_connection(settings)
            live_reachable = True
        except Exception as exc:
            live_error = str(exc)

    with st.sidebar:
        st.header("Control Room Settings")
        source_mode = st.radio(
            "Data Source",
            options=["Live MongoDB", "In-Memory Demo"],
            index=0 if (live_reachable and not force_demo) else 1,
        )
        fault_profile: FaultProfile = st.selectbox(
            "Simulation Fault Profile",
            options=["mixed_stress", "extreme_storm", "normal"],
            index=0,
        )
        operator_name = st.text_input("Operator ID", value="shift-lead-01")
        auto_refresh = st.toggle("Live Auto-Refresh", value=False)
        refresh_interval_s = st.select_slider(
            "Refresh Interval (s)",
            options=[3, 5, 10, 15],
            value=5,
            disabled=not auto_refresh,
        )

    if auto_refresh:

        @st.fragment(run_every=refresh_interval_s)
        def _auto_refresh_tick() -> None:
            st.caption(f"Live auto-refresh active every {refresh_interval_s}s.")
            st.rerun()

        _auto_refresh_tick()

    if source_mode == "Live MongoDB" and not live_reachable:
        st.error(
            f"Could not connect to MongoDB (`{settings.redacted_summary()['mongodb_host']}`): {live_error}"
        )
        st.info(
            "Start local MongoDB (`docker compose up -d`), configure `MONGODB_URI` in `.env`, "
            "or switch **Data Source** to **In-Memory Demo** in the sidebar."
        )
        return

    if source_mode == "In-Memory Demo":
        cache_key = f"demo_db_{fault_profile}"
        if cache_key not in st.session_state:
            demo_db, _ = build_demo_database(fault_profile=fault_profile, settings=settings)
            st.session_state[cache_key] = demo_db
        db = st.session_state[cache_key]
    else:
        db = get_database(settings)

    # Safe "Run Risk Pipeline" trigger in sidebar
    uri_configured = is_mongodb_uri_configured(settings)
    with st.sidebar:
        st.divider()
        st.header("Pipeline Control")
        window_minutes = st.slider("Risk Window (minutes)", min_value=30, max_value=240, value=90, step=15)
        can_trigger = (source_mode == "In-Memory Demo") or uri_configured
        if not can_trigger:
            st.caption(
                "Set `MONGODB_URI` in `.env` to enable live **Run Risk Pipeline** execution from the UI."
            )
        if st.button(
            "Run Risk Pipeline",
            type="primary",
            disabled=not can_trigger,
            width="stretch",
        ):
            with st.spinner("Running MongoDB risk assessment pipeline..."):
                outcome = trigger_risk_pipeline_safe(
                    db,
                    settings,
                    window_minutes=window_minutes,
                    fault_profile=fault_profile,
                )
            if outcome["ok"]:
                st.success(outcome["message"])
            else:
                st.error(outcome["message"])

        with st.expander("Stress Simulation Trigger", expanded=False):
            sim_scenario = st.selectbox("Scenario", options=["evening_peak_heatwave", "baseline"])
            sim_records = st.number_input("Records to Ingest", min_value=570, max_value=25000, value=3420, step=570)
            if st.button("Simulate Stress + Assess", disabled=not can_trigger, width="stretch"):
                with st.spinner(f"Ingesting {int(sim_records):,} {sim_scenario} readings and scoring..."):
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
                        st.success(
                            f"Ingested {run.stats.inserted:,} docs ({sim_scenario}) & scored "
                            f"{res['snapshots_written']} assets "
                            f"(CRITICAL={res['risk_level_counts'].get('CRITICAL', 0)}, "
                            f"HIGH={res['risk_level_counts'].get('HIGH', 0)})."
                        )
                    except Exception as exc:
                        st.error(f"Stress simulation failed: {type(exc).__name__}: {exc}")

    # Cold-start check
    cold_start = get_cold_start_status(db, settings)
    if cold_start["is_cold_start"]:
        _render_cold_start_guide(cold_start, source_mode)
        return

    frames = _load_dashboard_frames(db, settings, zone_type=None)
    risk_df: pd.DataFrame = frames["risk_df"]
    incidents_df: pd.DataFrame = frames["incidents_df"]

    if risk_df.empty:
        _render_cold_start_guide(cold_start, source_mode)
        return

    # Cascading Sidebar Filters: zone_type, substation_id, feeder_id, risk_level
    with st.sidebar:
        st.divider()
        st.header("Grid Filters")
        zone_opts = sorted(risk_df["zone_type"].dropna().unique().tolist())
        sel_zones = st.multiselect("Zone Type", options=zone_opts, default=zone_opts)

        sub_pool = risk_df[risk_df["zone_type"].isin(sel_zones)] if sel_zones else risk_df
        sub_opts = sorted(sub_pool["substation_id"].dropna().unique().tolist())
        sel_subs = st.multiselect("Substation ID", options=sub_opts, default=sub_opts)

        fdr_pool = sub_pool[sub_pool["substation_id"].isin(sel_subs)] if sel_subs else sub_pool
        fdr_opts = sorted(fdr_pool["feeder_id"].dropna().unique().tolist())
        sel_feeders = st.multiselect("Feeder ID", options=fdr_opts, default=fdr_opts)

        lvl_opts = [lvl for lvl in RISK_LEVEL_ORDER if lvl in set(risk_df["risk_level"])]
        sel_levels = st.multiselect("Risk Level", options=lvl_opts, default=lvl_opts)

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

    if filtered_risk.empty:
        st.warning("No assets match the selected filters. Adjust the sidebar filters to inspect data.")
        return

    # Live Crisis Control Panel (writes to grid_control_state consumed by scripts/run_realtime.py)
    ctrl_state = get_control_state(db, settings)
    current_mode = str(ctrl_state.get("scenario_mode", "normal"))
    feeder_choices = sorted(risk_df["feeder_id"].dropna().unique().tolist())
    default_target = ctrl_state.get("target_feeder_id")
    default_idx = feeder_choices.index(default_target) if default_target in feeder_choices else 0

    with st.container(border=True):
        st.subheader("Live Crisis Control Panel (Closed-Loop `grid_control_state`)")
        cc_info, cc_fdr, cc_b1, cc_b2, cc_b3, cc_b4 = st.columns([1.4, 1.8, 1.3, 1.3, 1.2, 1.2])
        mode_badge = (
            "🔴 OVERLOAD FAULT"
            if current_mode == "overload_fault"
            else "🔧 CREW REPAIR"
            if current_mode == "crew_repair"
            else "🟢 NORMAL"
        )
        cc_info.markdown(f"**Stream Mode:**\n\n{mode_badge}")
        target_feeder = cc_fdr.selectbox(
            "Target Feeder",
            options=feeder_choices or ["FDR11-RES-01-01-01"],
            index=default_idx if feeder_choices else 0,
            label_visibility="collapsed",
        )
        if cc_b1.button("🔥 Inject Feeder Overload", disabled=not can_trigger, width="stretch"):
            set_control_state(
                db,
                scenario_mode="overload_fault",
                target_feeder_id=target_feeder,
                updated_by=operator_name,
                settings=settings,
            )
            if source_mode == "In-Memory Demo":
                demo_assets = ensure_realtime_bootstrap(db, settings)
                run_realtime_cycle(db, demo_assets, settings=settings, window_minutes=1)
            st.warning(f"Injected feeder overload on `{target_feeder}` (`grid_control_state` updated).")
            st.rerun()

        if cc_b2.button("🔧 Apply Load Mitigation", disabled=not can_trigger, width="stretch"):
            set_control_state(
                db,
                scenario_mode="crew_repair",
                target_feeder_id=target_feeder,
                updated_by=operator_name,
                settings=settings,
            )
            if source_mode == "In-Memory Demo":
                demo_assets = ensure_realtime_bootstrap(db, settings)
                run_realtime_cycle(db, demo_assets, settings=settings, window_minutes=1)
            st.info("Applied load mitigation (`crew_repair`) — watch auto-verification confirm recovery.")
            st.rerun()

        if cc_b3.button("✅ Normal Baseline", disabled=not can_trigger, width="stretch"):
            set_control_state(
                db,
                scenario_mode="normal",
                target_feeder_id=None,
                updated_by=operator_name,
                settings=settings,
            )
            st.success("Reset `grid_control_state` to `normal`.")
            st.rerun()

        if cc_b4.button("🔎 Run Verifier", disabled=not can_trigger, width="stretch"):
            vres = verify_active_incidents(db, settings=settings)
            st.info(
                f"Verified {vres['checked_active']} active incidents: "
                f"auto-resolved={vres['auto_resolved_count']}, escalated={vres['escalated_count']}."
            )
            st.rerun()

    # KPI Cards
    kpis = compute_kpis(filtered_risk, filtered_incidents)
    critical_cnt = kpis["active_critical"]
    high_cnt = kpis["active_high"]

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Monitored Assets", f"{kpis['total_assets']:,}")
    c2.metric(
        "Active CRITICAL / HIGH",
        f"{kpis['active_total_alerts']:,}",
        delta=f"{critical_cnt} CRIT / {high_cnt} HIGH",
        delta_color="inverse" if (critical_cnt + high_cnt) > 0 else "off",
    )
    c3.metric("Peak Feeder Load %", f"{kpis['peak_feeder_load_pct']:.1f}%")
    c4.metric(
        "Average Oil Temp",
        f"{kpis['avg_oil_temp_c']:.1f} °C" if kpis["avg_oil_temp_c"] is not None else "n/a",
    )
    c5.metric("Fleet Mean Risk", f"{kpis['mean_risk_score']:.1f} / 100")

    # Map & Regional/Zonal Risk Overview
    col_map, col_bar = st.columns([3, 2])
    with col_map:
        st.subheader("Geospatial Asset Risk Map")
        map_df = filtered_risk.dropna(subset=["lat", "lon"]).copy()
        if not map_df.empty:
            map_df["marker_size"] = map_df["risk_score"].clip(lower=10.0)
            fig_map = px.scatter_map(
                map_df,
                lat="lat",
                lon="lon",
                color="risk_level",
                size="marker_size",
                hover_name="asset_name",
                hover_data=["asset_id", "feeder_id", "zone_type", "risk_score", "recommended_action"],
                color_discrete_map=RISK_LEVEL_COLORS,
                zoom=10,
            )
            fig_map.update_layout(margin=dict(l=0, r=0, t=10, b=0), height=350)
            st.plotly_chart(fig_map, width="stretch")

    with col_bar:
        st.subheader("Zone Risk Summary")
        zonal = (
            filtered_risk.groupby("zone_type", as_index=False)
            .agg(mean_risk=("risk_score", "mean"), max_risk=("risk_score", "max"))
            .sort_values("max_risk", ascending=False)
        )
        fig_bar = px.bar(
            zonal,
            x="zone_type",
            y=["mean_risk", "max_risk"],
            barmode="group",
            labels={"value": "Risk Score", "variable": "Metric"},
        )
        fig_bar.update_layout(margin=dict(l=0, r=0, t=10, b=0), height=350)
        st.plotly_chart(fig_bar, width="stretch")

    # Feeder Rollup & Asset Risk Leaderboard with Triggered Reasons & Recommended Action
    st.subheader("Feeder & Asset Risk Tables (Operator Guidance)")
    display_cols = [
        "asset_id",
        "asset_type",
        "zone_type",
        "substation_id",
        "feeder_id",
        "risk_level",
        "risk_score",
        "max_utilization_pct",
        "max_oil_temp_c",
        "breaker_trips",
        "triggered_reasons",
        "recommended_action",
    ]
    ordered_risk = filtered_risk.sort_values("risk_score", ascending=False)
    feeder_rollup = build_feeder_rollup_df(ordered_risk)
    tab_assets, tab_feeders = st.tabs(["Asset Risk Leaderboard", "Feeder Risk Rollup"])
    with tab_assets:
        st.dataframe(ordered_risk[display_cols], width="stretch", hide_index=True)
    with tab_feeders:
        st.dataframe(feeder_rollup, width="stretch", hide_index=True)

    # Telemetry Drilldown: Load (kW) & Oil Temp (°C) vs Thresholds + Asset Guidance Card
    st.subheader("Asset Telemetry Drilldown (Load kW & Oil Temperature vs. Thresholds)")
    selected_asset = st.selectbox("Select Asset to Inspect", options=ordered_risk["asset_id"].tolist())
    asset_info = ordered_risk[ordered_risk["asset_id"] == selected_asset].iloc[0]

    info_c1, info_c2 = st.columns(2)
    with info_c1:
        st.markdown(f"**Triggered Reasons ({asset_info['risk_level']} — {asset_info['risk_score']:.1f}/100)**")
        for reason in asset_info["triggered_reasons_list"]:
            st.markdown(f"- {reason}")
    with info_c2:
        st.markdown("**Recommended Operator Action**")
        if asset_info["risk_level"] in ("CRITICAL", "HIGH"):
            st.warning(asset_info["recommended_action"])
        else:
            st.success(asset_info["recommended_action"])

    tdf = load_asset_telemetry_df(db, settings, selected_asset)
    if tdf.empty:
        st.info(f"No telemetry readings found in `grid_telemetry` for `{selected_asset}`.")
    else:
        t_col1, t_col2 = st.columns(2)
        with t_col1:
            rated_kva = float(asset_info["rated_kva"])
            fig_load = go.Figure()
            fig_load.add_trace(
                go.Scatter(
                    x=tdf["timestamp"],
                    y=tdf["load_kw"],
                    mode="lines",
                    name="Active Load (kW)",
                    line=dict(color="#3b82f6", width=2),
                )
            )
            trips = tdf[tdf["event_flag"] == "BREAKER_TRIP"]
            if not trips.empty:
                fig_load.add_trace(
                    go.Scatter(
                        x=trips["timestamp"],
                        y=trips["load_kw"],
                        mode="markers",
                        name="BREAKER_TRIP",
                        marker=dict(color="#ef4444", size=9, symbol="x"),
                    )
                )
            fig_load.add_hline(
                y=rated_kva,
                line_dash="dash",
                line_color="#ef4444",
                annotation_text=f"100% Rated ({rated_kva:.0f} kVA)",
            )
            fig_load.add_hline(
                y=0.85 * rated_kva,
                line_dash="dot",
                line_color="#f59e0b",
                annotation_text=f"85% Warning ({0.85 * rated_kva:.0f} kVA)",
            )
            fig_load.update_layout(
                title=f"{selected_asset} — Load (kW) vs. Rated Capacity",
                xaxis_title="Timestamp (UTC)",
                yaxis_title="Load (kW)",
                height=350,
                margin=dict(l=10, r=10, t=40, b=10),
            )
            st.plotly_chart(fig_load, width="stretch")

        with t_col2:
            oil_limit = float(asset_info["max_oil_temp_limit_c"])
            if tdf["oil_temp_c"].dropna().empty:
                st.info(
                    f"`{selected_asset}` is a `{asset_info['asset_type']}` without a transformer oil sensor. "
                    "Select a transformer or substation to inspect `oil_temp_c` trends."
                )
            else:
                fig_oil = go.Figure()
                fig_oil.add_trace(
                    go.Scatter(
                        x=tdf["timestamp"],
                        y=tdf["oil_temp_c"],
                        mode="lines",
                        name="Oil Temp (°C)",
                        line=dict(color="#f97316", width=2),
                    )
                )
                if tdf["ambient_temp_c"].notna().any():
                    fig_oil.add_trace(
                        go.Scatter(
                            x=tdf["timestamp"],
                            y=tdf["ambient_temp_c"],
                            mode="lines",
                            name="Ambient Temp (°C)",
                            line=dict(color="#94a3b8", width=1.5, dash="dot"),
                        )
                    )
                fig_oil.add_hline(
                    y=oil_limit,
                    line_dash="dash",
                    line_color="#ef4444",
                    annotation_text=f"Max Oil Limit ({oil_limit:.0f} °C)",
                )
                fig_oil.add_hline(
                    y=0.85 * oil_limit,
                    line_dash="dot",
                    line_color="#f59e0b",
                    annotation_text=f"85% Watch ({0.85 * oil_limit:.1f} °C)",
                )
                fig_oil.update_layout(
                    title=f"{selected_asset} — Oil Temperature (°C) vs. Limit",
                    xaxis_title="Timestamp (UTC)",
                    yaxis_title="Temperature (°C)",
                    height=350,
                    margin=dict(l=10, r=10, t=40, b=10),
                )
                st.plotly_chart(fig_oil, width="stretch")

    # Active Incident Verification Tracker (OPEN -> ACKNOWLEDGED -> VERIFYING -> RESOLVED / ESCALATED)
    st.subheader("Active Incident Verification Tracker (`OPEN → ACKNOWLEDGED → VERIFYING → RESOLVED / ESCALATED`)")
    if filtered_incidents.empty:
        st.success("No incidents matching current filters.")
    else:
        status_series = filtered_incidents["status"] if "status" in filtered_incidents.columns else None
        s1, s2, s3, s4, s5 = st.columns(5)
        s1.metric("OPEN", int((status_series == "OPEN").sum()) if status_series is not None else 0)
        s2.metric("ACKNOWLEDGED", int((status_series == "ACKNOWLEDGED").sum()) if status_series is not None else 0)
        s3.metric("VERIFYING", int((status_series == "VERIFYING").sum()) if status_series is not None else 0)
        s4.metric("ESCALATED (Tier 2)", int((status_series == "ESCALATED").sum()) if status_series is not None else 0)
        auto_res = (
            int(((status_series == "RESOLVED") & (filtered_incidents["auto_verified"] == True)).sum())  # noqa: E712
            if status_series is not None and "auto_verified" in filtered_incidents.columns
            else 0
        )
        s5.metric(
            "RESOLVED",
            int((status_series == "RESOLVED").sum()) if status_series is not None else 0,
            delta=f"{auto_res} auto-verified",
        )

        inc_cols = [
            c
            for c in [
                "incident_id",
                "short_id",
                "asset_id",
                "feeder_id",
                "zone_type",
                "risk_level",
                "status",
                "escalation_level",
                "verification_progress",
                "auto_verified",
                "risk_score",
                "assigned_contact_id",
                "acknowledged_by",
                "fix_applied_by",
                "triggered_reasons",
                "recommended_action",
            ]
            if c in filtered_incidents.columns
        ]
        st.dataframe(filtered_incidents[inc_cols], width="stretch", hide_index=True)

        active_ids = (
            filtered_incidents.loc[
                filtered_incidents["status"].isin(list(ACTIVE_INCIDENT_STATUSES)),
                "incident_id",
            ].tolist()
            if "status" in filtered_incidents.columns
            else []
        )
        if active_ids:
            act_sel, act_b1, act_b2, act_b3 = st.columns([3, 1.1, 1.3, 1.1])
            chosen_inc = act_sel.selectbox("Select Active Incident", options=active_ids)
            if act_b1.button("✅ Acknowledge", type="primary", width="stretch"):
                ok = acknowledge_incident(db, chosen_inc, operator_name, settings)
                if ok:
                    st.success(f"Acknowledged `{chosen_inc}` as `{operator_name}`.")
                    st.rerun()
                else:
                    st.info("Incident is already acknowledged or verifying.")
            if act_b2.button("🔧 Mark Fix Applied", width="stretch"):
                ok = mark_fix_applied(db, chosen_inc, operator_name, settings)
                if ok:
                    st.info(f"Marked `{chosen_inc}` as `VERIFYING` — waiting for normal telemetry.")
                    st.rerun()
            if act_b3.button("🚨 Escalate", width="stretch"):
                ok = escalate_incident(
                    db,
                    chosen_inc,
                    operator_name,
                    reason="Escalated from Control Room dashboard",
                    settings=settings,
                )
                if ok:
                    st.warning(f"Escalated `{chosen_inc}` to Tier 2 Control Room Manager.")
                    st.rerun()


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
        description="Grid Risk Engine Streamlit Control Room Dashboard launcher & health checker."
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
    configure_logging(
        level=settings.log_level,
        log_format=args.log_format or settings.log_format,
    )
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

    print("Launch the Control Room dashboard with:\n  streamlit run src/ui/dashboard.py")
    return 0


if _is_running_in_streamlit():
    render_streamlit_app()
elif __name__ == "__main__":
    raise SystemExit(main())
