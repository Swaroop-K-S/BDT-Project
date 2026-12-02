"""Streamlit Control-Room Dashboard for Grid Risk Engine (MongoDB + Demo Mode).

Launch with:
    streamlit run src/ui/app.py
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

# Ensure repository root is importable when launched via `streamlit run src/ui/app.py`
_PROJECT_ROOT = str(Path(__file__).resolve().parents[2])
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from scripts.seed_topology import generate_hierarchical_topology, seed_topology
from src.alerts.incident_manager import acknowledge_incident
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
from src.ingest.simulator import load_or_seed_topology, run_simulation_ingest
from src.logging_utils import configure_logging, get_logger
from src.risk.pipeline import run_risk_pipeline

logger = get_logger(__name__)

RISK_LEVEL_ORDER = ("CRITICAL", "HIGH", "WATCH", "NORMAL")
RISK_LEVEL_COLORS = {
    "CRITICAL": "#ef4444",
    "HIGH": "#f97316",
    "WATCH": "#eab308",
    "NORMAL": "#22c55e",
}
_TIER_TO_LEVEL = {
    "CRITICAL": "CRITICAL",
    "HIGH": "HIGH",
    "MODERATE": "WATCH",
    "LOW": "NORMAL",
}


def build_demo_control_room_db(
    *,
    scenario: str = "evening_peak_heatwave",
    records: int = 3420,
    seed: int = 42,
    settings: GridSettings | None = None,
) -> tuple[Any, dict[str, Any]]:
    """Create a populated in-memory mongomock DB for offline control-room inspection."""
    import mongomock

    cfg = settings or GridSettings()
    client = mongomock.MongoClient(tz_aware=True)
    db = client[cfg.mongodb_db]
    initialize_collections(db, cfg)

    end_dt = datetime(2026, 11, 28, 16, 0, tzinfo=timezone.utc)
    assets = generate_hierarchical_topology(seed=seed, as_of=end_dt)
    seed_topology(db, assets, cfg)
    run_simulation_ingest(
        db,
        cfg,
        assets,
        records=records,
        days=1.0,
        interval_sec=60,
        batch_size=1000,
        scenario=scenario,
        end_time=end_dt,
        seed=seed,
        validate_sample=100,
    )
    risk_summary = run_risk_pipeline(
        db,
        window_minutes=90,
        as_of=end_dt,
        rolling_window_minutes=15,
        mode="python_fallback",
        settings=cfg,
    )
    return db, risk_summary


def normalize_snapshot_row(doc: dict[str, Any], topo: dict[str, Any] | None = None) -> dict[str, Any]:
    """Normalize both new pipeline snapshots and legacy snapshots into a uniform dashboard row."""
    t = topo or {}
    level = doc.get("risk_level") or _TIER_TO_LEVEL.get(str(doc.get("risk_tier", "LOW")), "NORMAL")
    load_ratio = doc.get("load_utilization_ratio")
    if load_ratio is None:
        load_ratio = float(doc.get("max_utilization_pct", 0.0)) / 100.0
    load_pct = round(float(load_ratio) * 100.0, 1)

    metrics = doc.get("window_metrics") or {}
    oil_temp = doc.get("max_oil_temp_c")
    if oil_temp is None and isinstance(metrics, dict):
        oil_temp = metrics.get("max_oil_temp_c")

    reasons = doc.get("triggered_reasons")
    if isinstance(reasons, list):
        reasons_text = "; ".join(str(r) for r in reasons)
    elif reasons:
        reasons_text = str(reasons)
    else:
        reasons_text = str(doc.get("dominant_driver", "nominal"))

    action = doc.get("recommended_action") or "Monitor asset telemetry via SCADA."
    ratings = doc.get("ratings") or {}

    return {
        "asset_id": str(doc["asset_id"]),
        "asset_name": str(doc.get("asset_name", doc["asset_id"])),
        "asset_type": str(doc.get("asset_type", t.get("asset_type", "unknown"))),
        "zone_type": str(doc.get("zone_type", t.get("zone_type", "unknown"))),
        "substation_id": str(doc.get("substation_id", t.get("substation_id", "UNKNOWN"))),
        "feeder_id": str(doc.get("feeder_id", t.get("feeder_id", "UNKNOWN"))),
        "risk_level": str(level),
        "risk_score": float(doc.get("risk_score", 0.0)),
        "load_pct": load_pct,
        "load_utilization_ratio": round(float(load_ratio), 4),
        "thermal_stress_index": float(doc.get("thermal_stress_index", 0.0)),
        "power_quality_penalty": float(doc.get("power_quality_penalty", 0.0)),
        "max_oil_temp_c": float(oil_temp) if oil_temp is not None else None,
        "rated_kva": float(ratings.get("rated_kva", t.get("rated_kva", 1000.0))),
        "max_oil_temp_limit_c": float(ratings.get("max_oil_temp_c", t.get("max_oil_temp_c", 95.0))),
        "breaker_trips": int(doc.get("breaker_trips", metrics.get("breaker_trip_count", 0))),
        "triggered_reasons": reasons_text,
        "recommended_action": str(action),
        "window_end": doc.get("window_end"),
    }


def load_control_room_data(db: Any, settings: GridSettings) -> dict[str, Any]:
    """Fetch latest per-asset risk snapshots, topology metadata, and active incidents."""
    import pandas as pd

    topo_docs = list(get_topology_collection(db, settings).find({}, {"_id": 0}))
    topo_map = {d["asset_id"]: d for d in topo_docs}

    raw_snaps = list(
        get_risk_snapshots_collection(db, settings)
        .find({}, {"_id": 0})
        .sort([("window_end", -1), ("risk_score", -1)])
    )
    latest_rows: list[dict[str, Any]] = []
    seen_assets: set[str] = set()
    for snap in raw_snaps:
        aid = snap.get("asset_id")
        if aid and aid not in seen_assets:
            seen_assets.add(aid)
            latest_rows.append(normalize_snapshot_row(snap, topo_map.get(aid)))

    inc_docs = list(
        get_incidents_collection(db, settings)
        .find({}, {"_id": 0})
        .sort([("risk_score", -1), ("updated_at", -1)])
    )
    for inc in inc_docs:
        if "risk_level" not in inc:
            inc["risk_level"] = _TIER_TO_LEVEL.get(str(inc.get("risk_tier", "LOW")), "NORMAL")

    return {
        "topology_map": topo_map,
        "snapshots_df": pd.DataFrame(latest_rows),
        "incidents_df": pd.DataFrame(inc_docs),
    }


def compute_kpis(snapshots_df: Any, incidents_df: Any) -> dict[str, Any]:
    """Compute top-level control-room KPI cards from filtered DataFrames."""
    total_assets = int(len(snapshots_df))
    if snapshots_df.empty:
        return {
            "total_assets": 0,
            "active_critical": 0,
            "active_high": 0,
            "active_total_alerts": 0,
            "peak_feeder_load_pct": 0.0,
            "avg_oil_temp_c": None,
            "mean_risk_score": 0.0,
        }

    if not incidents_df.empty and "status" in incidents_df.columns:
        active_inc = incidents_df[incidents_df["status"].isin(["OPEN", "ACKNOWLEDGED"])]
        active_critical = int((active_inc["risk_level"] == "CRITICAL").sum())
        active_high = int((active_inc["risk_level"] == "HIGH").sum())
    else:
        active_critical = int((snapshots_df["risk_level"] == "CRITICAL").sum())
        active_high = int((snapshots_df["risk_level"] == "HIGH").sum())

    peak_load = float(snapshots_df["load_pct"].max())
    oil_series = snapshots_df["max_oil_temp_c"].dropna()
    avg_oil = float(oil_series.mean()) if not oil_series.empty else None
    mean_risk = float(snapshots_df["risk_score"].mean())

    return {
        "total_assets": total_assets,
        "active_critical": active_critical,
        "active_high": active_high,
        "active_total_alerts": active_critical + active_high,
        "peak_feeder_load_pct": round(peak_load, 1),
        "avg_oil_temp_c": round(avg_oil, 1) if avg_oil is not None else None,
        "mean_risk_score": round(mean_risk, 1),
    }


def build_feeder_rollup_df(snapshots_df: Any) -> Any:
    """Aggregate asset risk rows to feeder level with worst risk_level, reasons, and actions."""
    import pandas as pd

    if snapshots_df.empty:
        return pd.DataFrame()

    rows: list[dict[str, Any]] = []
    for feeder_id, grp in snapshots_df.groupby("feeder_id", sort=False):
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
                "peak_load_pct": round(float(grp["load_pct"].max()), 1),
                "triggered_reasons": worst["triggered_reasons"],
                "recommended_action": worst["recommended_action"],
            }
        )
    return pd.DataFrame(rows).sort_values("max_risk_score", ascending=False)


def load_asset_timeseries(
    db: Any,
    settings: GridSettings,
    asset_id: str,
    *,
    limit: int = 2000,
) -> Any:
    """Fetch recent telemetry time-series for a single asset normalized for charting."""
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
        power_kw = d.get("active_power_kw")
        if power_kw is None:
            power_kw = float(d.get("load_mw", 0.0)) * 1000.0
        rows.append(
            {
                "timestamp": d["timestamp"],
                "active_power_kw": float(power_kw),
                "current_a": float(d.get("current_a", 0.0)),
                "oil_temp_c": float(d["oil_temp_c"]) if d.get("oil_temp_c") is not None else None,
                "ambient_temp_c": float(d["ambient_temp_c"]) if d.get("ambient_temp_c") is not None else None,
                "voltage_pu": float(d.get("voltage_pu", 0.0)),
                "event_flag": str(d.get("event_flag", "NONE")),
            }
        )
    return pd.DataFrame(rows)


def render_app() -> None:
    """Render the interactive Streamlit Power Grid Control-Room Dashboard."""
    import plotly.graph_objects as go
    import streamlit as st

    st.set_page_config(
        page_title="Grid Risk Engine — Control Room",
        page_icon="⚡",
        layout="wide",
    )

    settings = GridSettings()
    st.title("⚡ Power Grid Risk Control Room")
    st.caption(
        "Real-time MongoDB Time Series telemetry monitoring, $setWindowFields risk assessment, "
        "and operational incident command."
    )

    # Sidebar: connection source, filters, and live operator actions
    with st.sidebar:
        st.header("Data Source")
        force_demo = os.environ.get("GRID_UI_DEMO_ONLY", "").strip().lower() in {"1", "true", "yes"}
        default_source = "In-Memory Demo" if force_demo else "Live MongoDB"
        live_ok = False
        live_err = ""
        if not force_demo:
            try:
                check_connection(settings)
                live_ok = True
            except Exception as exc:
                live_err = str(exc)
                default_source = "In-Memory Demo"

        source = st.radio(
            "Backend",
            options=["Live MongoDB", "In-Memory Demo"],
            index=0 if default_source == "Live MongoDB" else 1,
        )
        if source == "Live MongoDB" and not live_ok:
            st.warning(
                f"Live MongoDB unavailable ({live_err}). Falling back to In-Memory Demo."
            )
            source = "In-Memory Demo"

        if source == "In-Memory Demo":
            if "control_room_demo_db" not in st.session_state:
                demo_db, _ = build_demo_control_room_db(settings=settings)
                st.session_state["control_room_demo_db"] = demo_db
            db = st.session_state["control_room_demo_db"]
        else:
            db = get_database(settings)

        st.divider()
        st.header("Operator Actions")
        window_minutes = st.slider("Assessment Window (min)", min_value=30, max_value=240, value=90, step=15)
        if st.button("Run Fresh Risk Assessment", type="primary", width="stretch"):
            res = run_risk_pipeline(
                db,
                window_minutes=window_minutes,
                as_of="latest",
                rolling_window_minutes=15,
                mode="auto",
                settings=settings,
            )
            st.success(
                f"Assessed {res['snapshots_written']} assets "
                f"(CRITICAL={res['risk_level_counts'].get('CRITICAL', 0)}, "
                f"HIGH={res['risk_level_counts'].get('HIGH', 0)})."
            )

        with st.expander("Stress Simulation Trigger", expanded=False):
            sim_scenario = st.selectbox("Scenario", options=["evening_peak_heatwave", "baseline"])
            sim_records = st.number_input("Records to Ingest", min_value=570, max_value=25000, value=3420, step=570)
            if st.button("Run Stress Simulation + Assess", width="stretch"):
                initialize_collections(db, settings)
                assets = load_or_seed_topology(db, settings)
                sim_end = datetime(2026, 11, 28, 16, 0, tzinfo=timezone.utc)
                sim_run = run_simulation_ingest(
                    db,
                    settings,
                    assets,
                    records=int(sim_records),
                    days=1.0,
                    interval_sec=60,
                    batch_size=2000,
                    scenario=sim_scenario,
                    end_time=sim_end,
                    validate_sample=100,
                )
                run_risk_pipeline(
                    db,
                    window_minutes=window_minutes,
                    as_of=sim_end,
                    rolling_window_minutes=15,
                    mode="auto",
                    settings=settings,
                )
                st.success(
                    f"Ingested {sim_run.stats.inserted:,} docs ({sim_scenario}) & updated risk snapshots."
                )

    # Load data from active DB
    data = load_control_room_data(db, settings)
    snapshots_df = data["snapshots_df"]
    incidents_df = data["incidents_df"]
    topo_map = data["topology_map"]

    if snapshots_df.empty:
        st.info(
            "No `risk_snapshots` found yet. Click **Run Stress Simulation + Assess** in the sidebar "
            "or run `python -m scripts.run_risk_assessment`."
        )
        return

    # Sidebar dynamic filters
    with st.sidebar:
        st.divider()
        st.header("Grid Filters")
        zone_options = sorted(snapshots_df["zone_type"].dropna().unique().tolist())
        selected_zones = st.multiselect("Zone Type", options=zone_options, default=zone_options)

        sub_df = snapshots_df[snapshots_df["zone_type"].isin(selected_zones)] if selected_zones else snapshots_df
        sub_options = sorted(sub_df["substation_id"].dropna().unique().tolist())
        selected_subs = st.multiselect("Substation ID", options=sub_options, default=sub_options)

        fdr_df = sub_df[sub_df["substation_id"].isin(selected_subs)] if selected_subs else sub_df
        feeder_options = sorted(fdr_df["feeder_id"].dropna().unique().tolist())
        selected_feeders = st.multiselect("Feeder ID", options=feeder_options, default=feeder_options)

        level_options = [lvl for lvl in RISK_LEVEL_ORDER if lvl in set(snapshots_df["risk_level"])]
        selected_levels = st.multiselect("Risk Level", options=level_options, default=level_options)

        operator_id = st.text_input("Operator ID", value="grid-ops-01")

    # Apply filters
    filtered_snaps = snapshots_df.copy()
    if selected_zones:
        filtered_snaps = filtered_snaps[filtered_snaps["zone_type"].isin(selected_zones)]
    if selected_subs:
        filtered_snaps = filtered_snaps[filtered_snaps["substation_id"].isin(selected_subs)]
    if selected_feeders:
        filtered_snaps = filtered_snaps[filtered_snaps["feeder_id"].isin(selected_feeders)]
    if selected_levels:
        filtered_snaps = filtered_snaps[filtered_snaps["risk_level"].isin(selected_levels)]

    filtered_incidents = incidents_df.copy()
    if not filtered_incidents.empty:
        if selected_zones and "zone_type" in filtered_incidents.columns:
            filtered_incidents = filtered_incidents[filtered_incidents["zone_type"].isin(selected_zones)]
        if selected_subs and "substation_id" in filtered_incidents.columns:
            filtered_incidents = filtered_incidents[filtered_incidents["substation_id"].isin(selected_subs)]
        if selected_feeders and "feeder_id" in filtered_incidents.columns:
            filtered_incidents = filtered_incidents[filtered_incidents["feeder_id"].isin(selected_feeders)]
        if selected_levels and "risk_level" in filtered_incidents.columns:
            filtered_incidents = filtered_incidents[filtered_incidents["risk_level"].isin(selected_levels)]

    # KPI Cards Row
    kpis = compute_kpis(filtered_snaps, filtered_incidents)
    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Total Monitored Assets", f"{kpis['total_assets']:,}")
    k2.metric(
        "Active CRITICAL / HIGH Alerts",
        f"{kpis['active_total_alerts']:,}",
        delta=f"{kpis['active_critical']} CRIT / {kpis['active_high']} HIGH",
        delta_color="inverse" if kpis["active_total_alerts"] > 0 else "off",
    )
    k3.metric("Peak Feeder Load %", f"{kpis['peak_feeder_load_pct']:.1f}%")
    k4.metric(
        "Average Oil Temp",
        f"{kpis['avg_oil_temp_c']:.1f} °C" if kpis["avg_oil_temp_c"] is not None else "n/a",
    )
    k5.metric("Mean Risk Score", f"{kpis['mean_risk_score']:.1f} / 100")

    if filtered_snaps.empty:
        st.warning("No assets match the selected filter combination.")
        return

    # Feeder Risk Rollup + Asset Risk Table
    st.subheader("Feeder Risk Overview & Operator Guidance")
    feeder_rollup = build_feeder_rollup_df(filtered_snaps)
    st.dataframe(feeder_rollup, width="stretch", hide_index=True)

    st.subheader("Asset Risk Leaderboard (with Triggered Reasons & Recommended Actions)")
    asset_cols = [
        "asset_id",
        "asset_type",
        "feeder_id",
        "substation_id",
        "zone_type",
        "risk_level",
        "risk_score",
        "load_pct",
        "thermal_stress_index",
        "power_quality_penalty",
        "max_oil_temp_c",
        "triggered_reasons",
        "recommended_action",
    ]
    st.dataframe(
        filtered_snaps.sort_values("risk_score", ascending=False)[asset_cols],
        width="stretch",
        hide_index=True,
    )

    # Time-Series Charts Against Thresholds
    st.subheader("Telemetry Time-Series vs. Operational Thresholds")
    sorted_assets = filtered_snaps.sort_values("risk_score", ascending=False)["asset_id"].tolist()
    selected_asset = st.selectbox("Inspect Asset Telemetry", options=sorted_assets, index=0)
    asset_row = filtered_snaps[filtered_snaps["asset_id"] == selected_asset].iloc[0]
    ts_df = load_asset_timeseries(db, settings, selected_asset)

    if ts_df.empty:
        st.info(f"No telemetry documents found for `{selected_asset}`.")
    else:
        chart_col1, chart_col2 = st.columns(2)

        with chart_col1:
            rated_kva = float(asset_row["rated_kva"])
            fig_load = go.Figure()
            fig_load.add_trace(
                go.Scatter(
                    x=ts_df["timestamp"],
                    y=ts_df["active_power_kw"],
                    mode="lines",
                    name="Active Power (kW)",
                    line=dict(color="#3b82f6", width=2),
                )
            )
            trips = ts_df[ts_df["event_flag"] == "BREAKER_TRIP"]
            if not trips.empty:
                fig_load.add_trace(
                    go.Scatter(
                        x=trips["timestamp"],
                        y=trips["active_power_kw"],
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
                yaxis_title="Active Power (kW)",
                height=360,
                margin=dict(l=10, r=10, t=40, b=10),
            )
            st.plotly_chart(fig_load, width="stretch")

        with chart_col2:
            oil_limit = float(asset_row["max_oil_temp_limit_c"])
            oil_valid = ts_df["oil_temp_c"].dropna()
            if oil_valid.empty:
                st.info(
                    f"`{selected_asset}` is a `{asset_row['asset_type']}` without a transformer oil "
                    "temperature sensor. Select a transformer or substation to inspect oil thermal curves."
                )
            else:
                fig_oil = go.Figure()
                fig_oil.add_trace(
                    go.Scatter(
                        x=ts_df["timestamp"],
                        y=ts_df["oil_temp_c"],
                        mode="lines",
                        name="Oil Temp (°C)",
                        line=dict(color="#f97316", width=2),
                    )
                )
                if ts_df["ambient_temp_c"].notna().any():
                    fig_oil.add_trace(
                        go.Scatter(
                            x=ts_df["timestamp"],
                            y=ts_df["ambient_temp_c"],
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
                    annotation_text=f"85% Thermal Watch ({0.85 * oil_limit:.1f} °C)",
                )
                fig_oil.update_layout(
                    title=f"{selected_asset} — Transformer Oil Temperature (°C) vs. Limit",
                    xaxis_title="Timestamp (UTC)",
                    yaxis_title="Temperature (°C)",
                    height=360,
                    margin=dict(l=10, r=10, t=40, b=10),
                )
                st.plotly_chart(fig_oil, width="stretch")

    # Active Incident Queue
    st.subheader("Active Incident Queue (grid_incidents)")
    if filtered_incidents.empty:
        st.success("No incidents matching current filters.")
    else:
        inc_cols = [
            c
            for c in [
                "incident_id",
                "asset_id",
                "feeder_id",
                "zone_type",
                "severity",
                "status",
                "risk_score",
                "recommended_action",
                "acknowledged_by",
            ]
            if c in filtered_incidents.columns
        ]
        st.dataframe(filtered_incidents[inc_cols], width="stretch", hide_index=True)
        open_ids = (
            filtered_incidents.loc[filtered_incidents["status"] == "OPEN", "incident_id"].tolist()
            if "status" in filtered_incidents.columns
            else []
        )
        if open_ids:
            ack_c1, ack_c2 = st.columns([3, 1])
            chosen = ack_c1.selectbox("Acknowledge OPEN Incident", options=open_ids)
            if ack_c2.button("Acknowledge Alert", width="stretch"):
                acknowledge_incident(db, chosen, operator_id, settings)
                st.success(f"Acknowledged `{chosen}` as `{operator_id}`.")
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
        description="Grid Risk Engine Streamlit Control-Room App (launch via `streamlit run src/ui/app.py`)."
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Validate dashboard data loading and KPI computation against an in-memory demo DB.",
    )
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)
    if args.check:
        demo_db, risk_summary = build_demo_control_room_db(records=1140, settings=settings)
        data = load_control_room_data(demo_db, settings)
        kpis = compute_kpis(data["snapshots_df"], data["incidents_df"])
        rollup = build_feeder_rollup_df(data["snapshots_df"])
        result = {
            "status": "ok",
            "kpis": kpis,
            "feeder_rollup_rows": len(rollup),
            "risk_summary": risk_summary,
        }
        print(json.dumps(result, indent=2, default=str))
        return 0

    print("Launch the Grid Risk Control Room with:\n  streamlit run src/ui/app.py")
    return 0


if _is_running_in_streamlit():
    render_app()
elif __name__ == "__main__":
    raise SystemExit(main())
