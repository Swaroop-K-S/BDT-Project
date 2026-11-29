"""Streamlit Control Room Dashboard for Grid Risk Engine (MongoDB + Demo Mode)."""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from typing import Any

from scripts.seed_topology import generate_hierarchical_topology, seed_topology
from src.alerts.incident_manager import acknowledge_incident, evaluate_incidents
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
from src.ingest.telemetry_simulator import (
    FaultProfile,
    generate_telemetry_readings,
    ingest_telemetry_batches,
)
from src.logging_utils import configure_logging, get_logger
from src.risk.aggregator import run_risk_aggregation

logger = get_logger(__name__)

TIER_COLORS = {
    "LOW": "#22c55e",
    "MODERATE": "#eab308",
    "HIGH": "#f97316",
    "CRITICAL": "#ef4444",
}


def build_demo_database(
    fault_profile: FaultProfile = "mixed_stress",
    duration_minutes: int = 30,
    seed: int = 42,
    settings: GridSettings | None = None,
) -> tuple[Any, dict[str, Any]]:
    """Spin up an in-memory mongomock database populated with a full pipeline run."""
    import mongomock

    cfg = settings or GridSettings()
    client = mongomock.MongoClient(tz_aware=True)
    db = client[cfg.mongodb_db]
    initialize_collections(db, cfg)

    end_time = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    start_time = end_time - timedelta(minutes=duration_minutes)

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
    agg_summary = run_risk_aggregation(
        db=db,
        window_start=start_time,
        window_end=end_time,
        settings=cfg,
        mode="bulk_upsert",
    )
    inc_summary = evaluate_incidents(db=db, settings=cfg, window_end=end_time)
    return db, {"aggregation": agg_summary, "incidents": inc_summary}


def _load_dashboard_frames(db: Any, settings: GridSettings, zone_type: str | None) -> dict[str, Any]:
    import pandas as pd

    zone_filter: dict[str, Any] = (
        {"zone_type": zone_type} if zone_type and zone_type != "ALL" else {}
    )
    topology_docs = list(get_topology_collection(db, settings).find(zone_filter, {"_id": 0}))
    risk_docs = list(
        get_risk_snapshots_collection(db, settings)
        .find(zone_filter, {"_id": 0})
        .sort([("window_end", -1), ("risk_score", -1)])
    )
    latest_risk: list[dict[str, Any]] = []
    seen: set[str] = set()
    for doc in risk_docs:
        aid = doc["asset_id"]
        if aid not in seen:
            seen.add(aid)
            latest_risk.append(doc)

    incident_docs = list(
        get_incidents_collection(db, settings)
        .find(zone_filter, {"_id": 0})
        .sort([("updated_at", -1)])
    )

    topo_map = {d["asset_id"]: d for d in topology_docs}
    enriched_rows = []
    for r in latest_risk:
        t = topo_map.get(r["asset_id"], {})
        coords = t.get("location", {}).get("coordinates", [None, None])
        enriched_rows.append(
            {
                "asset_id": r["asset_id"],
                "asset_name": r["asset_name"],
                "asset_type": r["asset_type"],
                "zone_type": r["zone_type"],
                "substation_id": r["substation_id"],
                "feeder_id": r["feeder_id"],
                "risk_score": r["risk_score"],
                "risk_tier": r["risk_tier"],
                "dominant_driver": r["dominant_driver"],
                "avg_utilization_pct": r["avg_utilization_pct"],
                "max_utilization_pct": r["max_utilization_pct"],
                "max_current_a": r["max_current_a"],
                "max_oil_temp_c": r["max_oil_temp_c"],
                "max_voltage_dev_pu": r["max_voltage_dev_pu"],
                "max_freq_dev_hz": r["max_freq_dev_hz"],
                "breaker_trips": r["breaker_trips"],
                "lon": coords[0],
                "lat": coords[1],
            }
        )

    return {
        "topology_df": pd.DataFrame(topology_docs),
        "risk_df": pd.DataFrame(enriched_rows),
        "incidents_df": pd.DataFrame(incident_docs),
    }


def render_streamlit_app() -> None:
    """Render the interactive Streamlit Control Room UI."""
    import pandas as pd
    import plotly.express as px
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

    with st.sidebar:
        st.header("Control Room Settings")
        source_mode = st.radio(
            "Data Source",
            options=["In-Memory Demo", "Live MongoDB"],
            index=0,
        )
        fault_profile: FaultProfile = st.selectbox(
            "Demo Fault Profile",
            options=["mixed_stress", "normal", "extreme_storm"],
            index=0,
            disabled=(source_mode != "In-Memory Demo"),
        )
        zone_filter = st.selectbox(
            "Zone Filter",
            options=["ALL", "industrial", "commercial", "residential"],
            index=0,
        )
        operator_name = st.text_input("Operator ID", value="shift-lead-01")

    db: Any = None
    if source_mode == "In-Memory Demo":
        cache_key = f"demo_db_{fault_profile}"
        if cache_key not in st.session_state:
            demo_db, _ = build_demo_database(fault_profile=fault_profile, settings=settings)
            st.session_state[cache_key] = demo_db
        db = st.session_state[cache_key]
    else:
        try:
            check_connection(settings)
            db = get_database(settings)
        except Exception as exc:
            st.error(
                f"Could not connect to MongoDB ({settings.redacted_summary()['mongodb_host']}): {exc}. "
                "Start MongoDB (`docker compose up -d`) or switch to 'In-Memory Demo'."
            )
            return

    frames = _load_dashboard_frames(db, settings, zone_type=zone_filter)
    risk_df: pd.DataFrame = frames["risk_df"]
    incidents_df: pd.DataFrame = frames["incidents_df"]

    if risk_df.empty:
        st.warning("No risk snapshots found. Run `python -m scripts.run_pipeline` first.")
        return

    critical_cnt = int((risk_df["risk_tier"] == "CRITICAL").sum())
    high_cnt = int((risk_df["risk_tier"] == "HIGH").sum())
    open_inc_cnt = (
        int(incidents_df["status"].isin(["OPEN", "ACKNOWLEDGED"]).sum())
        if not incidents_df.empty
        else 0
    )
    avg_score = float(risk_df["risk_score"].mean())

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Monitored Assets", len(risk_df))
    c2.metric("Critical Risk", critical_cnt)
    c3.metric("High Risk", high_cnt)
    c4.metric("Active Incidents", open_inc_cnt)
    c5.metric("Fleet Mean Risk", f"{avg_score:.1f} / 100")

    col_map, col_bar = st.columns([3, 2])
    with col_map:
        st.subheader("Geospatial Asset Risk Map")
        map_df = risk_df.dropna(subset=["lat", "lon"])
        if not map_df.empty:
            fig_map = px.scatter_map(
                map_df,
                lat="lat",
                lon="lon",
                color="risk_tier",
                size="risk_score",
                hover_name="asset_name",
                hover_data=["asset_id", "feeder_id", "zone_type", "risk_score", "dominant_driver"],
                color_discrete_map=TIER_COLORS,
                zoom=10,
            )
            fig_map.update_layout(margin=dict(l=0, r=0, t=10, b=0), height=360)
            st.plotly_chart(fig_map, use_container_width=True)

    with col_bar:
        st.subheader("Zone Risk Summary")
        zonal = (
            risk_df.groupby("zone_type", as_index=False)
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
        fig_bar.update_layout(margin=dict(l=0, r=0, t=10, b=0), height=360)
        st.plotly_chart(fig_bar, use_container_width=True)

    st.subheader("Asset Risk Leaderboard")
    display_cols = [
        "asset_id",
        "asset_name",
        "zone_type",
        "substation_id",
        "feeder_id",
        "risk_score",
        "risk_tier",
        "dominant_driver",
        "max_utilization_pct",
        "max_oil_temp_c",
        "breaker_trips",
    ]
    st.dataframe(risk_df[display_cols], use_container_width=True, hide_index=True)

    st.subheader("Asset Telemetry Time-Series Drilldown")
    selected_asset = st.selectbox("Select Asset", options=risk_df["asset_id"].tolist())
    telem_docs = list(
        get_telemetry_collection(db, settings)
        .find({"metadata.asset_id": selected_asset}, {"_id": 0})
        .sort("timestamp", 1)
    )
    if telem_docs:
        tdf = pd.DataFrame(telem_docs)
        t_col1, t_col2 = st.columns(2)
        with t_col1:
            fig_load = px.line(
                tdf,
                x="timestamp",
                y=["utilization_pct", "oil_temp_c"],
                title=f"{selected_asset} — Utilization (%) & Oil Temp (°C)",
            )
            st.plotly_chart(fig_load, use_container_width=True)
        with t_col2:
            fig_volt = px.line(
                tdf,
                x="timestamp",
                y="voltage_pu",
                title=f"{selected_asset} — Voltage Profile (p.u.)",
            )
            fig_volt.add_hline(y=0.95, line_dash="dash", line_color="orange")
            fig_volt.add_hline(y=1.05, line_dash="dash", line_color="orange")
            st.plotly_chart(fig_volt, use_container_width=True)

    st.subheader("Operational Incidents (grid_incidents)")
    if incidents_df.empty:
        st.success("No active incidents detected.")
    else:
        st.dataframe(
            incidents_df[
                [
                    "incident_id",
                    "asset_id",
                    "feeder_id",
                    "zone_type",
                    "severity",
                    "status",
                    "risk_score",
                    "dominant_driver",
                    "acknowledged_by",
                    "summary",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )
        open_ids = incidents_df.loc[incidents_df["status"] == "OPEN", "incident_id"].tolist()
        if open_ids:
            ack_col1, ack_col2 = st.columns([3, 1])
            chosen_inc = ack_col1.selectbox("Acknowledge OPEN Incident", options=open_ids)
            if ack_col2.button("Acknowledge", type="primary"):
                acknowledge_incident(db, chosen_inc, operator_name, settings)
                st.success(f"Acknowledged {chosen_inc} as {operator_name}.")
                st.rerun()


def _is_running_in_streamlit() -> bool:
    try:
        from streamlit.runtime import exists

        return bool(exists())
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
        summary = {
            "status": "ok",
            "assets_loaded": len(frames["risk_df"]),
            "incidents_loaded": len(frames["incidents_df"]),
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
