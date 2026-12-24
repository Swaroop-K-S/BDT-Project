"""Focused renderers for the four ISA-101 ADMS Control Room tabs (L1 through L4)."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from scripts.run_realtime import get_control_state
from src.alerts.incident_manager import (
    ACTIVE_INCIDENT_STATUSES,
    acknowledge_incident,
    escalate_incident,
    mark_fix_applied,
)
from src.alerts.verifier import verify_active_incidents
from src.config import GridSettings
from src.ui.components import (
    render_asset_lineage_strip,
    render_equipment_faceplate,
    render_external_telemetry_strip,
    render_feedback_banner,
    render_kpi_grid,
    render_panel_header,
)
from src.ui.data import (
    build_feeder_rollup_df,
    compact_historical_snapshots,
    execute_control_action,
    get_live_collection_stats,
    load_asset_telemetry_df,
    load_benchmark_report_json,
    load_benchmark_report_markdown,
    load_kptcl_history_df,
    run_live_atlas_explain_profiler,
    run_system_health_diagnostics,
    send_test_ntfy_alert,
    sync_live_grid_feeds_now,
)
from src.ui.styles import (
    PLOTLY_CONFIG,
    RISK_LEVEL_COLORS,
    RISK_LEVEL_ORDER,
    apply_isa101_chart_layout,
    ensure_ist,
    human_bytes,
    now_ist_str,
    to_ist_series,
)


def _rerun_control_room(*, full: bool = True) -> None:
    """Rerun the control room so sidebar dual-write card, header, and tabs stay atomically synchronized."""
    import streamlit as st
    from streamlit.errors import StreamlitAPIException

    st.session_state.pop("_cached_mirror_summary", None)
    st.session_state.pop("_cached_l4_stats", None)
    if full:
        st.rerun()
        return
    try:
        st.rerun(scope="fragment")
    except StreamlitAPIException:
        st.rerun()


def render_tab_l1_overview(
    *,
    db: Any,
    settings: GridSettings,
    risk_df: Any,
    filtered_risk: Any,
    ordered_risk: Any,
    kpis: dict[str, Any],
    provenance: dict[str, Any],
    operator_name: str,
    source_mode: str,
    can_trigger: bool,
    live_feeds_enabled: bool = True,
    kptcl_collector: Any = None,
    weather_collector: Any = None,
) -> None:
    """Render L1 // SYSTEM OVERVIEW: external telemetry bar, 6 KPIs, dispatch, map, live grid mix & leaderboard."""
    import pandas as pd
    import plotly.express as px
    import plotly.graph_objects as go
    from plotly.subplots import make_subplots
    import streamlit as st

    render_external_telemetry_strip(provenance)

    n_subs = int(filtered_risk["substation_id"].nunique())
    n_zones = int(filtered_risk["zone_type"].nunique())
    max_oil = kpis["max_oil_temp_c"]
    peak_load = float(kpis["peak_feeder_load_pct"])
    render_kpi_grid(
        [
            {
                "label": "MONITORED ASSETS",
                "value": f"{kpis['total_assets']:,}",
                "sub": f"{n_subs} Substations · {n_zones} Zones",
                "tone": "normal",
                "bar_pct": 100.0,
            },
            {
                "label": "P1 / P2 RISK ASSETS",
                "value": f"{kpis['critical_high_assets']:,}",
                "sub": f"{kpis['active_critical']} CRIT · {kpis['active_high']} HIGH",
                "tone": "critical" if kpis["critical_high_assets"] > 0 else "normal",
                "bar_pct": (100.0 * kpis["critical_high_assets"] / max(1, kpis["total_assets"])),
            },
            {
                "label": "OPEN ALARM QUEUE",
                "value": f"{kpis['open_incidents']:,}",
                "sub": (
                    f"{kpis['escalated_incidents']} Tier-2 · {kpis['verifying_incidents']} Verifying"
                    if kpis["open_incidents"] > 0
                    else "Queue Clear · 0 Active"
                ),
                "tone": "critical" if kpis["open_incidents"] > 0 else "normal",
                "bar_pct": min(100.0, kpis["open_incidents"] * 12.5),
            },
            {
                "label": "PEAK FEEDER UTIL",
                "value": f"{peak_load:.1f}%",
                "sub": "Warn 85% · Rated 100%",
                "tone": "critical" if peak_load >= 100.0 else "watch" if peak_load >= 85.0 else "accent",
                "bar_pct": min(100.0, peak_load),
            },
            {
                "label": "MAX OIL TEMP",
                "value": f"{max_oil:.1f} °C" if max_oil is not None else "n/a",
                "sub": "Limit 85.0 °C",
                "tone": (
                    "critical"
                    if (max_oil is not None and max_oil >= 85.0)
                    else "watch"
                    if (max_oil is not None and max_oil >= 72.0)
                    else "normal"
                ),
                "bar_pct": min(100.0, (max_oil / 110.0) * 100.0) if max_oil is not None else 0.0,
            },
            {
                "label": "FLEET RISK INDEX",
                "value": f"{kpis['mean_risk_score']:.1f}",
                "sub": f"Peak {kpis['max_risk_score']:.1f} / 100",
                "tone": (
                    "critical"
                    if kpis["max_risk_score"] >= 80.0
                    else "high"
                    if kpis["max_risk_score"] >= 65.0
                    else "normal"
                ),
                "bar_pct": min(100.0, float(kpis["mean_risk_score"])),
            },
        ]
    )

    st.space("small")

    # Fault & Mitigation Dispatch Bar (with live KPTCL + Open-Meteo sync)
    ctrl_state = get_control_state(db, settings)
    current_mode = str(ctrl_state.get("scenario_mode", "normal"))
    feeder_choices = sorted(
        risk_df["feeder_id"].dropna().unique().tolist(),
        key=lambda f: (0 if str(f).startswith("FDR11-") else 1 if str(f).startswith("FDR33-") else 2, str(f)),
    )
    default_target = ctrl_state.get("target_feeder_id")
    default_idx = feeder_choices.index(default_target) if default_target in feeder_choices else 0
    use_offline_only = not live_feeds_enabled

    with st.container(border=True):
        dispatch_fb = st.session_state.get("l1_dispatch_feedback")
        if dispatch_fb:
            fb_ts = str(dispatch_fb.get("ts", ""))
            fb_msg = str(dispatch_fb.get("message", ""))
            hdr_meta = f"[{fb_ts}] {fb_msg}" if fb_ts else fb_msg
            hdr_tone = str(dispatch_fb.get("tone", "ok"))
        else:
            hdr_meta = "LIVE HYBRID CONTROL STATE // KPTCL + MONGODB"
            hdr_tone = ""
        render_panel_header("FAULT & MITIGATION DISPATCH", hdr_meta, meta_tone=hdr_tone)
        d_mode, d_sel, d_sync, d_b1, d_b2, d_b3, d_b4 = st.columns([1.15, 1.85, 1.15, 1.05, 1.25, 1.22, 1.03])
        mode_cls = (
            "adms-pill-critical"
            if current_mode == "overload_fault"
            else "adms-pill-watch"
            if current_mode == "crew_repair"
            else "adms-pill-normal"
        )
        mode_lbl = (
            "FAULT ACTIVE"
            if current_mode == "overload_fault"
            else "MITIGATION"
            if current_mode == "crew_repair"
            else "NORMAL"
        )
        d_mode.markdown(
            f'<div class="adms-mode-pill {mode_cls}">MODE: {mode_lbl}</div>',
            unsafe_allow_html=True,
        )
        target_feeder = d_sel.selectbox(
            "Target Bus / Feeder",
            options=feeder_choices or ["FDR11-RES-01-01-01"],
            index=default_idx if feeder_choices else 0,
            label_visibility="collapsed",
        )
        if d_sync.button("Sync Live Feeds", key="btn_sync_live_feeds", disabled=not can_trigger, width="stretch"):
            with st.spinner("Polling KPTCL SLDC + Open-Meteo Bengaluru weather & running hybrid cycle..."):
                sres = sync_live_grid_feeds_now(
                    db,
                    settings,
                    offline_only=use_offline_only,
                    kptcl_collector=kptcl_collector,
                    weather_collector=weather_collector,
                    force_refresh=True,
                )
            if sres.get("ok"):
                sd_txt = f"{sres['state_demand_mw']:,.0f} MW" if sres.get("state_demand_mw") is not None else "n/a"
                f_txt = f"{sres['grid_freq_hz']:.2f} Hz" if sres.get("grid_freq_hz") is not None else "n/a"
                a_txt = f"{sres['avg_ambient_c']:.1f} C" if sres.get("avg_ambient_c") is not None else "n/a"
                st.session_state["l1_dispatch_feedback"] = {
                    "tone": "ok",
                    "ts": now_ist_str(),
                    "message": (
                        f"LIVE SYNC [{sres['feed_status']}] -- Karnataka {sd_txt} | "
                        f"{f_txt} | Bengaluru {a_txt} ({sres['snapshots_written']} assets scored)."
                    ),
                }
            else:
                st.session_state["l1_dispatch_feedback"] = {
                    "tone": "critical",
                    "ts": now_ist_str(),
                    "message": f"LIVE SYNC FAILED -- {sres.get('error', 'unknown error')}",
                }
            _rerun_control_room()

        if d_b1.button("Inject Fault", key="btn_dispatch_fault", disabled=not can_trigger, width="stretch"):
            with st.spinner(f"Injecting overload fault on {target_feeder}..."):
                execute_control_action(
                    db,
                    settings,
                    scenario_mode="overload_fault",
                    target_feeder=target_feeder,
                    operator_name=operator_name,
                    offline_only=use_offline_only,
                    kptcl_collector=kptcl_collector,
                    weather_collector=weather_collector,
                )
            st.session_state["l1_dispatch_feedback"] = {
                "tone": "critical",
                "ts": now_ist_str(),
                "message": f"FAULT INJECTED on {target_feeder} -- overload telemetry and alarms updated.",
            }
            _rerun_control_room()

        if d_b2.button("Apply Mitigation", key="btn_dispatch_mitigate", disabled=not can_trigger, width="stretch"):
            with st.spinner(f"Applying load transfer mitigation on {target_feeder}..."):
                execute_control_action(
                    db,
                    settings,
                    scenario_mode="crew_repair",
                    target_feeder=target_feeder,
                    operator_name=operator_name,
                    offline_only=use_offline_only,
                    kptcl_collector=kptcl_collector,
                    weather_collector=weather_collector,
                )
            st.session_state["l1_dispatch_feedback"] = {
                "tone": "ok",
                "ts": now_ist_str(),
                "message": f"MITIGATION APPLIED on {target_feeder} -- awaiting consecutive normal verification windows.",
            }
            _rerun_control_room()

        if d_b3.button("Restore Baseline", key="btn_dispatch_baseline", disabled=not can_trigger, width="stretch"):
            with st.spinner("Restoring normal baseline dispatch..."):
                execute_control_action(
                    db,
                    settings,
                    scenario_mode="normal",
                    target_feeder=None,
                    operator_name=operator_name,
                    offline_only=use_offline_only,
                    kptcl_collector=kptcl_collector,
                    weather_collector=weather_collector,
                )
            st.session_state["l1_dispatch_feedback"] = {
                "tone": "ok",
                "ts": now_ist_str(),
                "message": "BASELINE RESTORED -- grid_control_state set to normal.",
            }
            _rerun_control_room()

        if d_b4.button("Run Verifier", key="btn_dispatch_verifier", disabled=not can_trigger, width="stretch"):
            vres = verify_active_incidents(db, settings=settings)
            st.session_state["l1_dispatch_feedback"] = {
                "tone": "watch" if vres["escalated_count"] > 0 else "ok",
                "ts": now_ist_str(),
                "message": (
                    f"VERIFIER COMPLETE -- checked={vres['checked_active']}, "
                    f"auto_resolved={vres['auto_resolved_count']}, escalated={vres['escalated_count']}."
                ),
            }
            _rerun_control_room()

    st.space("small")

    # 60 / 40 Visual Row: Bengaluru Geospatial Map + Zone Load & Risk Distribution
    col_map, col_zone = st.columns([3, 2])
    with col_map:
        with st.container(border=True):
            render_panel_header(
                "GEOSPATIAL SUBSTATION & FEEDER RISK MAP",
                f"BENGALURU // {len(filtered_risk)} ASSETS + LINKS",
            )
            map_df = filtered_risk.dropna(subset=["lat", "lon"]).copy()
            if not map_df.empty:
                map_df["marker_size"] = map_df["risk_score"].clip(lower=14.0)
                if "asset_type" in map_df.columns:
                    map_df.loc[map_df["asset_type"] == "substation", "marker_size"] = (
                        map_df.loc[map_df["asset_type"] == "substation", "marker_size"].clip(lower=24.0)
                    )
                map_df["priority_tag"] = map_df["risk_badge"]
                map_df["oil_display"] = map_df["max_oil_temp_c"].apply(
                    lambda v: f"{v:.1f} C" if pd.notna(v) else "N/A"
                )
                map_colors = {
                    "CRITICAL": "#EF4444",
                    "HIGH": "#F97316",
                    "WATCH": "#EAB308",
                    "NORMAL": "#38BDF8",
                }
                fig_map = px.scatter_map(
                    map_df,
                    lat="lat",
                    lon="lon",
                    color="risk_level",
                    size="marker_size",
                    size_max=22,
                    opacity=0.92,
                    hover_name="asset_id",
                    hover_data={
                        "asset_name": True,
                        "priority_tag": True,
                        "operator": True,
                        "substation_id": True,
                        "feeder_id": True,
                        "max_utilization_pct": ":.1f",
                        "oil_display": True,
                        "risk_score": ":.1f",
                        "lat": False,
                        "lon": False,
                        "marker_size": False,
                        "risk_level": False,
                    },
                    labels={
                        "asset_name": "Station / Name",
                        "priority_tag": "Priority",
                        "operator": "Operator",
                        "substation_id": "Substation",
                        "feeder_id": "Feeder",
                        "max_utilization_pct": "Load (%)",
                        "oil_display": "Oil Temp",
                        "risk_score": "Risk Score",
                        "risk_level": "State",
                    },
                    color_discrete_map=map_colors,
                    category_orders={"risk_level": list(RISK_LEVEL_ORDER)},
                    map_style="carto-darkmatter",
                    center={"lat": float(map_df["lat"].mean()), "lon": float(map_df["lon"].mean())},
                    zoom=10.6,
                )

                # Overlay clear hierarchical feeder-to-substation network links
                coord_lookup = {
                    str(r["asset_id"]): (float(r["lat"]), float(r["lon"]))
                    for _, r in map_df.iterrows()
                }
                edge_lats: list[float | None] = []
                edge_lons: list[float | None] = []
                for _, r in map_df.iterrows():
                    aid = str(r["asset_id"])
                    parent_id = None
                    up = r.get("upstream_feeder_id")
                    fdr = str(r.get("feeder_id", ""))
                    sid = str(r.get("substation_id", ""))
                    if fdr and fdr != aid and fdr in coord_lookup:
                        parent_id = fdr
                    elif up and str(up) != aid and str(up) in coord_lookup:
                        parent_id = str(up)
                    elif sid and sid != aid and sid in coord_lookup:
                        parent_id = sid
                    if parent_id is not None:
                        plat, plon = coord_lookup[parent_id]
                        edge_lats.extend([plat, float(r["lat"]), None])
                        edge_lons.extend([plon, float(r["lon"]), None])

                if edge_lats:
                    line_trace = go.Scattermap(
                        lat=edge_lats,
                        lon=edge_lons,
                        mode="lines",
                        line=dict(width=1.8, color="rgba(56, 189, 248, 0.45)"),
                        name="Feeder Links",
                        hoverinfo="skip",
                        showlegend=False,
                    )
                    fig_map.add_trace(line_trace)
                    fig_map.data = (fig_map.data[-1],) + fig_map.data[:-1]

                fig_map.update_layout(
                    template="plotly_dark",
                    title=None,
                    font=dict(family="IBM Plex Mono, monospace", size=11, color="#C9D1D9"),
                    paper_bgcolor="rgba(0,0,0,0)",
                    margin=dict(l=0, r=0, t=28, b=0),
                    height=390,
                    legend=dict(
                        orientation="h",
                        yanchor="bottom",
                        y=1.01,
                        xanchor="left",
                        x=0.0,
                        title_text="",
                        bgcolor="rgba(0,0,0,0)",
                    ),
                )
                st.plotly_chart(fig_map, width="stretch", config=PLOTLY_CONFIG)
            else:
                st.info("No valid substation/feeder coordinates available for active filters.")

    with col_zone:
        with st.container(border=True):
            render_panel_header("ZONE LOAD & RISK DISTRIBUTION", "SCORE & UTIL %")
            zonal = (
                filtered_risk.groupby("zone_type", as_index=False)
                .agg(
                    mean_risk=("risk_score", "mean"),
                    max_risk=("risk_score", "max"),
                    peak_load=("max_utilization_pct", "max"),
                )
                .sort_values("max_risk", ascending=False)
            )
            zonal["zone_label"] = zonal["zone_type"].str.upper()
            fig_zone = go.Figure()
            fig_zone.add_trace(
                go.Bar(
                    x=zonal["zone_label"],
                    y=zonal["mean_risk"].round(1),
                    name="Mean Risk",
                    marker_color="#64748B",
                    text=zonal["mean_risk"].apply(lambda v: f"{v:.1f}"),
                    textposition="outside",
                    textfont=dict(size=10),
                    cliponaxis=False,
                )
            )
            fig_zone.add_trace(
                go.Bar(
                    x=zonal["zone_label"],
                    y=zonal["max_risk"].round(1),
                    name="Peak Risk",
                    marker_color="#EA580C",
                    text=zonal["max_risk"].apply(lambda v: f"{v:.1f}"),
                    textposition="outside",
                    textfont=dict(size=10),
                    cliponaxis=False,
                )
            )
            fig_zone.add_trace(
                go.Bar(
                    x=zonal["zone_label"],
                    y=zonal["peak_load"].round(1),
                    name="Peak Load %",
                    marker_color="#38BDF8",
                    text=zonal["peak_load"].apply(lambda v: f"{v:.0f}%"),
                    textposition="outside",
                    textfont=dict(size=10),
                    cliponaxis=False,
                )
            )
            max_z = max(100.0, float(zonal["peak_load"].max()) if not zonal.empty else 100.0)
            fig_zone.add_hline(
                y=85,
                line_dash="dot",
                line_color="#CA8A04",
                annotation_text="85% Warn",
                annotation_position="top left",
                annotation_font=dict(size=10, color="#FDE047"),
            )
            fig_zone.add_hline(
                y=80,
                line_dash="dash",
                line_color="#DC2626",
                annotation_text="P1 Crit (80)",
                annotation_position="bottom left",
                annotation_font=dict(size=10, color="#FCA5A5"),
            )
            fig_zone.update_layout(barmode="group", bargap=0.26, bargroupgap=0.14)
            apply_isa101_chart_layout(
                fig_zone,
                xaxis_title="Distribution Zone",
                yaxis_title="Score / Utilization (%)",
                height=390,
            )
            fig_zone.update_yaxes(range=[0, max(108.0, max_z * 1.15)])
            st.plotly_chart(fig_zone, width="stretch", config=PLOTLY_CONFIG)

    # Live Karnataka 5-ESCOM Load Breakdown & Bengaluru Substation Micro-Weather Row
    escoms = provenance.get("escoms") or {}
    wx_by_sub = provenance.get("weather_by_substation") or {}
    sub_names = provenance.get("substation_names") or {}
    if escoms or wx_by_sub:
        st.space("small")
        col_escom, col_wx = st.columns(2)

        with col_escom:
            with st.container(border=True):
                pav_txt = (
                    f"PAVAGADA SOLAR: {provenance['pavagada_solar_mw']:,.0f} MW"
                    if provenance.get("pavagada_solar_mw") is not None
                    else f"KPTCL // {str(provenance.get('kptcl_status', 'CACHED')).upper()}"
                )
                render_panel_header("KARNATAKA 5-ESCOM LIVE LOAD BREAKDOWN", pav_txt)
                if escoms:
                    escom_items = sorted(escoms.items(), key=lambda kv: float(kv[1]), reverse=False)
                    es_names = [k for k, _ in escom_items]
                    es_vals = [float(v) for _, v in escom_items]
                    es_colors = ["#38BDF8" if k == "BESCOM" else "#475569" for k in es_names]
                    total_escom = sum(es_vals) or 1.0
                    es_text = [f"{v:,.0f} MW ({(100.0 * v / total_escom):.1f}%)" for v in es_vals]
                    fig_es = go.Figure(
                        go.Bar(
                            x=es_vals,
                            y=es_names,
                            orientation="h",
                            marker_color=es_colors,
                            text=es_text,
                            textposition="outside",
                            textfont=dict(size=10),
                            cliponaxis=False,
                        )
                    )
                    max_es = max(es_vals) if es_vals else 1000.0
                    apply_isa101_chart_layout(
                        fig_es,
                        xaxis_title="Active Utility Load (MW) -- BESCOM Highlighted",
                        yaxis_title="",
                        height=285,
                        show_legend=False,
                    )
                    fig_es.update_xaxes(range=[0, max_es * 1.46])
                    fig_es.update_layout(margin=dict(l=12, r=28, t=14, b=40))
                    st.plotly_chart(fig_es, width="stretch", config=PLOTLY_CONFIG)
                else:
                    st.info("Click Sync Live Feeds to load KPTCL SLDC 5-ESCOM live utility loads.")

        with col_wx:
            with st.container(border=True):
                wx_meta = f"OPEN-METEO // {len(wx_by_sub)} STNS"
                render_panel_header("BENGALURU SUBSTATION WEATHER VS. THERMAL", wx_meta)
                if wx_by_sub:
                    sub_oil_peak = (
                        filtered_risk.dropna(subset=["max_oil_temp_c"])
                        .groupby("substation_id")["max_oil_temp_c"]
                        .max()
                        .to_dict()
                        if not filtered_risk.empty
                        else {}
                    )
                    wx_rows = []
                    for sid, winfo in sorted(wx_by_sub.items()):
                        if not isinstance(winfo, dict) or winfo.get("temperature_c") is None:
                            continue
                        raw_name = sub_names.get(sid, sid)
                        short_lbl = raw_name.split(" 220")[0].split(" 66")[0].split(" 33")[0][:18]
                        wx_rows.append(
                            {
                                "station": short_lbl,
                                "substation_id": sid,
                                "ambient_c": round(float(winfo["temperature_c"]), 1),
                                "peak_oil_c": round(float(sub_oil_peak[sid]), 1) if sid in sub_oil_peak else None,
                                "wind_kmh": round(float(winfo.get("wind_speed_kmh", 0.0)), 1),
                                "humidity_pct": round(float(winfo.get("relative_humidity_pct", 0.0)), 0),
                            }
                        )
                    if wx_rows:
                        wx_df = pd.DataFrame(wx_rows)
                        fig_wx = go.Figure()
                        fig_wx.add_trace(
                            go.Bar(
                                x=wx_df["station"],
                                y=wx_df["ambient_c"],
                                name="Live Ambient (°C)",
                                marker_color="#38BDF8",
                                text=wx_df["ambient_c"].apply(lambda v: f"{v:.1f}"),
                                textposition="outside",
                                textfont=dict(size=10),
                                cliponaxis=False,
                                customdata=wx_df[["humidity_pct", "wind_kmh"]],
                                hovertemplate=(
                                    "<b>%{x}</b><br>Ambient: %{y:.1f} °C<br>"
                                    "Humidity: %{customdata[0]:.0f}%<br>Wind: %{customdata[1]:.1f} km/h<extra></extra>"
                                ),
                            )
                        )
                        if wx_df["peak_oil_c"].notna().any():
                            fig_wx.add_trace(
                                go.Bar(
                                    x=wx_df["station"],
                                    y=wx_df["peak_oil_c"],
                                    name="Peak Top-Oil (°C)",
                                    marker_color="#EA580C",
                                    text=wx_df["peak_oil_c"].apply(lambda v: f"{v:.1f}" if pd.notna(v) else ""),
                                    textposition="outside",
                                    textfont=dict(size=10),
                                    cliponaxis=False,
                                )
                            )
                        fig_wx.add_hline(
                            y=85.0,
                            line_dash="dash",
                            line_color="#DC2626",
                            annotation_text="85 C Limit",
                            annotation_position="top right",
                            annotation_font=dict(size=10, color="#FCA5A5"),
                        )
                        fig_wx.update_layout(barmode="group", bargap=0.22, bargroupgap=0.10)
                        apply_isa101_chart_layout(
                            fig_wx,
                            xaxis_title="Bengaluru Substation (OSM GPS)",
                            yaxis_title="Temperature (°C)",
                            height=285,
                        )
                        fig_wx.update_yaxes(range=[0, 102])
                        st.plotly_chart(fig_wx, width="stretch", config=PLOTLY_CONFIG)
                    else:
                        st.info("No per-substation weather points available yet.")
                else:
                    st.info("Click Sync Live Feeds to fetch live Open-Meteo Bengaluru substation temperatures.")

        kptcl_hist = load_kptcl_history_df(db, settings, limit=120)
        if len(kptcl_hist) >= 2:
            st.space("small")
            with st.container(border=True):
                render_panel_header(
                    "LIVE KPTCL SLDC UPSTREAM TREND (60S POLLS)",
                    f"{len(kptcl_hist)} GENUINE POLLS // AUTHENTIC CADENCE",
                )
                fig_kh = make_subplots(specs=[[{"secondary_y": True}]])
                kptcl_x = to_ist_series(kptcl_hist["timestamp"])
                if kptcl_hist["state_demand_mw"].notna().any():
                    fig_kh.add_trace(
                        go.Scatter(
                            x=kptcl_x,
                            y=kptcl_hist["state_demand_mw"],
                            mode="lines+markers",
                            name="Karnataka Demand (MW)",
                            line=dict(color="#38BDF8", width=2.2),
                            marker=dict(size=6),
                            fill="tozeroy",
                            fillcolor="rgba(56, 189, 248, 0.06)",
                        ),
                        secondary_y=False,
                    )
                if kptcl_hist["bescom_mw"].notna().any():
                    fig_kh.add_trace(
                        go.Scatter(
                            x=kptcl_x,
                            y=kptcl_hist["bescom_mw"],
                            mode="lines+markers",
                            name="BESCOM Load (MW)",
                            line=dict(color="#EA580C", width=2.0),
                            marker=dict(size=6),
                        ),
                        secondary_y=False,
                    )
                if kptcl_hist["grid_freq_hz"].notna().any():
                    fig_kh.add_trace(
                        go.Scatter(
                            x=kptcl_x,
                            y=kptcl_hist["grid_freq_hz"],
                            mode="lines+markers",
                            name="Grid Frequency (Hz)",
                            line=dict(color="#10B981", width=1.9, dash="dot"),
                            marker=dict(size=5),
                        ),
                        secondary_y=True,
                    )
                    fig_kh.add_hrect(
                        y0=49.90,
                        y1=50.05,
                        fillcolor="rgba(16, 185, 129, 0.07)",
                        line_width=0,
                        secondary_y=True,
                    )
                apply_isa101_chart_layout(fig_kh, yaxis_title="Utility Load (MW)", height=245)
                fig_kh.update_yaxes(title_text="Utility Load (MW)", secondary_y=False, gridcolor="#1E293B")
                fig_kh.update_yaxes(
                    title_text="Frequency (Hz)",
                    range=[49.85, 50.15],
                    dtick=0.05,
                    secondary_y=True,
                    showgrid=False,
                )
                st.plotly_chart(fig_kh, width="stretch", config=PLOTLY_CONFIG)
        else:
            st.caption(
                "Upstream Cadence Policy: KPTCL SLDC publishes real Karnataka SCADA updates every 60s "
                "(meta refresh=60); Open-Meteo updates Bengaluru weather every 15m. "
                "Genuine upstream trend chart populates automatically from poll #2 onward."
            )

    st.space("small")

    # Ranked Risk Leaderboard Table
    with st.container(border=True):
        l_hdr, l_sw, l_dl = st.columns([2.6, 1.4, 0.8])
        with l_hdr:
            render_panel_header("RANKED ASSET RISK LEADERBOARD", f"SORTED DESC // {len(ordered_risk)} ROWS")
        board_view = l_sw.radio(
            "Table Mode",
            options=["Asset Leaderboard", "Feeder Rollup"],
            horizontal=True,
            label_visibility="collapsed",
        )
        if board_view == "Asset Leaderboard":
            tbl = ordered_risk[
                [
                    "asset_id",
                    "asset_name",
                    "zone_type",
                    "risk_badge",
                    "risk_score",
                    "cascading_risk_score",
                    "max_utilization_pct",
                    "max_oil_temp_c",
                    "breaker_trips",
                    "substation_id",
                    "asset_type",
                ]
            ].copy()
            tbl["asset_type"] = tbl["asset_type"].str.title()
            tbl["zone_type"] = tbl["zone_type"].str.title()
            l_dl.download_button(
                "Export CSV",
                data=tbl.to_csv(index=False).encode("utf-8"),
                file_name="grid_risk_leaderboard.csv",
                mime="text/csv",
                width="stretch",
            )
            st.dataframe(
                tbl,
                width="stretch",
                hide_index=True,
                column_config={
                    "asset_id": st.column_config.TextColumn("Asset ID", width="small"),
                    "asset_name": st.column_config.TextColumn("Station / Asset", width="medium"),
                    "zone_type": st.column_config.TextColumn("Zone", width="small"),
                    "risk_badge": st.column_config.TextColumn("Priority", width="small"),
                    "risk_score": st.column_config.ProgressColumn(
                        "Local Risk", min_value=0.0, max_value=100.0, format="%.1f", width="small"
                    ),
                    "cascading_risk_score": st.column_config.ProgressColumn(
                        "Cascading", min_value=0.0, max_value=100.0, format="%.1f", width="small"
                    ),
                    "max_utilization_pct": st.column_config.ProgressColumn(
                        "Load %", min_value=0.0, max_value=150.0, format="%.1f%%", width="small"
                    ),
                    "max_oil_temp_c": st.column_config.NumberColumn("Oil (°C)", format="%.1f", width="small"),
                    "breaker_trips": st.column_config.NumberColumn("Trips", format="%d", width="small"),
                    "substation_id": st.column_config.TextColumn("Substation", width="small"),
                    "asset_type": st.column_config.TextColumn("Type", width="small"),
                },
            )
        else:
            feeder_rollup = build_feeder_rollup_df(ordered_risk)
            ftbl = feeder_rollup[
                [
                    "feeder_id",
                    "substation_id",
                    "zone_type",
                    "risk_badge",
                    "assets",
                    "critical_assets",
                    "high_assets",
                    "max_risk_score",
                    "peak_load_pct",
                ]
            ]
            l_dl.download_button(
                "Export CSV",
                data=ftbl.to_csv(index=False).encode("utf-8"),
                file_name="grid_feeder_rollup.csv",
                mime="text/csv",
                width="stretch",
            )
            st.dataframe(
                ftbl,
                width="stretch",
                hide_index=True,
                column_config={
                    "feeder_id": st.column_config.TextColumn("Feeder ID", width="medium"),
                    "substation_id": st.column_config.TextColumn("Substation", width="small"),
                    "zone_type": st.column_config.TextColumn("Zone", width="small"),
                    "risk_badge": st.column_config.TextColumn("Priority", width="small"),
                    "assets": st.column_config.NumberColumn("Assets", format="%d", width="small"),
                    "critical_assets": st.column_config.NumberColumn("P1 Crit", format="%d", width="small"),
                    "high_assets": st.column_config.NumberColumn("P2 High", format="%d", width="small"),
                    "max_risk_score": st.column_config.ProgressColumn(
                        "Risk Score", min_value=0.0, max_value=100.0, format="%.1f", width="small"
                    ),
                    "peak_load_pct": st.column_config.ProgressColumn(
                        "Peak Load %", min_value=0.0, max_value=150.0, format="%.1f%%", width="small"
                    ),
                },
            )


def render_tab_l2_diagnostics(
    *,
    db: Any,
    settings: GridSettings,
    ordered_risk: Any,
    window_minutes: int,
    provenance: dict[str, Any] | None = None,
) -> None:
    """Render L2 // FEEDER & ASSET DIAGNOSTICS: faceplate, lineage, risk breakdown, synchronized charts."""
    import plotly.graph_objects as go
    from plotly.subplots import make_subplots
    import streamlit as st

    sel_c1, sel_c2 = st.columns([3.2, 1.2])
    asset_options = ordered_risk["asset_id"].tolist()
    asset_labels = {
        row["asset_id"]: (
            f"{row['risk_badge']}  |  {row['asset_id']}  |  {str(row['asset_name'])}  |  Score {row['risk_score']:.1f}"
        )
        for _, row in ordered_risk.iterrows()
    }
    selected_asset = sel_c1.selectbox(
        "Select Grid Asset",
        options=asset_options,
        format_func=lambda aid: asset_labels.get(aid, aid),
    )
    diag_lookback = sel_c2.selectbox(
        "Active Lookback Window",
        options=[30, 60, 90, 180],
        index=[30, 60, 90, 180].index(window_minutes) if window_minutes in {30, 60, 90, 180} else 2,
        format_func=lambda m: f"Last {m} min",
    )
    asset_info = ordered_risk[ordered_risk["asset_id"] == selected_asset].iloc[0]

    with st.container(border=True):
        render_panel_header(f"EQUIPMENT FACEPLATE // {asset_info['asset_id']}", str(asset_info["asset_name"]))
        render_equipment_faceplate(asset_info)
        render_asset_lineage_strip(asset_info, provenance=provenance)

    st.space("small")

    lvl = str(asset_info["risk_level"])
    bd_col, dir_col = st.columns([1.3, 1.0])
    with bd_col:
        with st.container(border=True):
            render_panel_header("EXPLAINABLE RISK SUB-SCORE BREAKDOWN", "SCALE 0-100")
            sub_names = ["Power Quality / Faults", "Thermal Stress", "Load Utilization"]
            sub_vals = [
                float(asset_info["power_quality_penalty"]),
                float(asset_info["thermal_stress_index"]),
                float(asset_info["load_subscore"]),
            ]
            sub_colors = [
                "#DC2626" if v >= 80 else "#EA580C" if v >= 65 else "#CA8A04" if v >= 40 else "#38BDF8"
                for v in sub_vals
            ]
            fig_sub = go.Figure(
                go.Bar(
                    x=sub_vals,
                    y=sub_names,
                    orientation="h",
                    marker_color=sub_colors,
                    text=[f"{v:.1f}" for v in sub_vals],
                    textposition="outside",
                    textfont=dict(size=11),
                    cliponaxis=False,
                )
            )
            fig_sub.add_vline(
                x=80,
                line_dash="dash",
                line_color="#DC2626",
                annotation_text="P1 (80)",
                annotation_position="top right",
                annotation_font=dict(size=10, color="#FCA5A5"),
            )
            fig_sub.add_vline(
                x=65,
                line_dash="dot",
                line_color="#EA580C",
                annotation_text="P2 (65)",
                annotation_position="top left",
                annotation_font=dict(size=10, color="#FDBA74"),
            )
            apply_isa101_chart_layout(
                fig_sub,
                xaxis_title="Sub-Score (0-100)",
                yaxis_title="",
                height=230,
                show_legend=False,
            )
            fig_sub.update_xaxes(range=[0, 114])
            st.plotly_chart(fig_sub, width="stretch", config=PLOTLY_CONFIG)

    with dir_col:
        with st.container(border=True):
            render_panel_header("OPERATOR ACTION DIRECTIVE", str(asset_info["risk_badge"]))
            dir_cls = (
                "adms-directive-critical"
                if lvl == "CRITICAL"
                else "adms-directive-high"
                if lvl == "HIGH"
                else "adms-directive-watch"
                if lvl == "WATCH"
                else ""
            )
            st.markdown(
                f'<div class="adms-directive {dir_cls}"><strong>DIRECTIVE ({asset_info["risk_badge"]}):</strong><br/>{asset_info["recommended_action"]}</div>',
                unsafe_allow_html=True,
            )
            st.space("small")
            st.markdown("**Triggered Telemetry Signals**")
            for reason in asset_info["triggered_reasons_list"]:
                st.markdown(f"- `{reason}`")
            casc_score = float(asset_info.get("cascading_risk_score", asset_info["risk_score"]))
            casc_delta = float(asset_info.get("cascading_delta", 0.0))
            contribs = asset_info.get("cascading_contributors") or []
            if casc_delta > 0.0 or contribs:
                st.markdown(
                    f"**Upstream Cascading Contagion (`$graphLookup`):** "
                    f"`{casc_score:.1f}/100` (`+{casc_delta:.1f}` above local `{asset_info['risk_score']:.1f}`)"
                )
                for c in contribs[:3]:
                    if isinstance(c, dict) and c.get("asset_id"):
                        st.markdown(f"- Downstream contributor `{c['asset_id']}` -> `{c.get('propagated_score', 0):.1f}`")
            else:
                st.caption(
                    f"Graph Contagion ($graphLookup): Cascading Risk {casc_score:.1f}/100 "
                    f"(0.0 upstream elevation above local {asset_info['risk_score']:.1f})."
                )

    st.space("small")

    tdf = load_asset_telemetry_df(db, settings, selected_asset, lookback_minutes=int(diag_lookback))
    if tdf.empty:
        st.info(f"No telemetry readings found in grid_telemetry for {selected_asset}.")
        return

    tdf = tdf.copy()
    tdf["timestamp_ist"] = to_ist_series(tdf["timestamp"])
    x_range = [tdf["timestamp_ist"].min(), tdf["timestamp_ist"].max()]
    t_col1, t_col2 = st.columns(2)

    with t_col1:
        with st.container(border=True):
            render_panel_header("ACTIVE LOAD VS. RATED CAPACITY", f"kW // LAST {diag_lookback}M ({len(tdf)} PTS)")
            rated_kva = float(asset_info["rated_kva"])
            max_load_val = max(rated_kva, float(tdf["load_kw"].max()) if not tdf["load_kw"].dropna().empty else rated_kva)
            fig_load = go.Figure()
            fig_load.add_trace(
                go.Scatter(
                    x=tdf["timestamp_ist"],
                    y=tdf["load_kw"],
                    mode="lines",
                    name="Active Load (kW)",
                    line=dict(color="#38BDF8", width=2.1),
                    fill="tozeroy",
                    fillcolor="rgba(56, 189, 248, 0.09)",
                )
            )
            trips = tdf[tdf["event_flag"] == "BREAKER_TRIP"]
            if not trips.empty:
                fig_load.add_trace(
                    go.Scatter(
                        x=trips["timestamp_ist"],
                        y=trips["load_kw"],
                        mode="markers",
                        name="Breaker Trip",
                        marker=dict(color="#DC2626", size=9, symbol="x"),
                    )
                )
            fig_load.add_hline(
                y=rated_kva,
                line_dash="dash",
                line_color="#DC2626",
                annotation_text=f"100% Rated ({rated_kva:,.0f} kVA)",
                annotation_position="top left",
                annotation_font=dict(size=10, color="#FCA5A5"),
            )
            fig_load.add_hline(
                y=0.85 * rated_kva,
                line_dash="dot",
                line_color="#CA8A04",
                annotation_text=f"85% Warning ({0.85 * rated_kva:,.0f} kVA)",
                annotation_position="bottom left",
                annotation_font=dict(size=10, color="#FDE047"),
            )
            apply_isa101_chart_layout(fig_load, yaxis_title="Load (kW)", height=330, x_range=x_range)
            fig_load.update_yaxes(range=[0, max_load_val * 1.15])
            st.plotly_chart(fig_load, width="stretch", config=PLOTLY_CONFIG)

    with t_col2:
        with st.container(border=True):
            render_panel_header("OIL & AMBIENT TEMPERATURE VS. THERMAL LIMIT", f"DEG C // LAST {diag_lookback}M")
            oil_limit = float(asset_info["max_oil_temp_limit_c"])
            if tdf["oil_temp_c"].dropna().empty:
                st.info(
                    f"Asset {selected_asset} ({asset_info['asset_type']}) has no oil temperature sensor. "
                    "Select a transformer or substation to inspect thermal curves."
                )
            else:
                thermal_df = tdf.dropna(subset=["oil_temp_c"]).copy()
                max_t_val = max(oil_limit, float(thermal_df["oil_temp_c"].max()))
                fig_oil = go.Figure()
                fig_oil.add_trace(
                    go.Scatter(
                        x=thermal_df["timestamp_ist"],
                        y=thermal_df["oil_temp_c"],
                        mode="lines",
                        name="Top-Oil Temp (°C)",
                        line=dict(color="#EA580C", width=2.1),
                        fill="tozeroy",
                        fillcolor="rgba(234, 88, 12, 0.08)",
                    )
                )
                if thermal_df["ambient_temp_c"].notna().any():
                    fig_oil.add_trace(
                        go.Scatter(
                            x=thermal_df["timestamp_ist"],
                            y=thermal_df["ambient_temp_c"],
                            mode="lines",
                            name="Ambient Temp (°C)",
                            line=dict(color="#94A3B8", width=1.6, dash="dot"),
                        )
                    )
                fig_oil.add_hline(
                    y=oil_limit,
                    line_dash="dash",
                    line_color="#DC2626",
                    annotation_text=f"IEC Max Limit ({oil_limit:.0f} C)",
                    annotation_position="top left",
                    annotation_font=dict(size=10, color="#FCA5A5"),
                )
                fig_oil.add_hline(
                    y=0.85 * oil_limit,
                    line_dash="dot",
                    line_color="#CA8A04",
                    annotation_text=f"85% Watch ({0.85 * oil_limit:.1f} C)",
                    annotation_position="bottom left",
                    annotation_font=dict(size=10, color="#FDE047"),
                )
                apply_isa101_chart_layout(fig_oil, yaxis_title="Temperature (°C)", height=330, x_range=x_range)
                fig_oil.update_yaxes(range=[0, max_t_val * 1.15])
                st.plotly_chart(fig_oil, width="stretch", config=PLOTLY_CONFIG)

    st.space("small")

    with st.container(border=True):
        render_panel_header("VOLTAGE PROFILE & POWER FACTOR VS. IEC BANDS", f"P.U. / COS PHI // LAST {diag_lookback}M")
        fig_pq = make_subplots(specs=[[{"secondary_y": True}]])
        fig_pq.add_trace(
            go.Scatter(
                x=tdf["timestamp_ist"],
                y=tdf["voltage_pu"],
                mode="lines",
                name="Voltage (p.u.)",
                line=dict(color="#CBD5E1", width=2.0),
            ),
            secondary_y=False,
        )
        if tdf["power_factor"].notna().any():
            fig_pq.add_trace(
                go.Scatter(
                    x=tdf["timestamp_ist"],
                    y=tdf["power_factor"],
                    mode="lines",
                    name="Power Factor",
                    line=dict(color="#38BDF8", width=1.9, dash="dash"),
                ),
                secondary_y=True,
            )
        fig_pq.add_hrect(y0=0.95, y1=1.05, fillcolor="rgba(100, 116, 139, 0.11)", line_width=0, secondary_y=False)
        fig_pq.add_hline(
            y=0.95,
            line_dash="dot",
            line_color="#CA8A04",
            annotation_text="0.95 p.u. Low",
            annotation_position="bottom left",
            annotation_font=dict(size=10, color="#FDE047"),
            secondary_y=False,
        )
        fig_pq.add_hline(
            y=1.05,
            line_dash="dot",
            line_color="#CA8A04",
            annotation_text="1.05 p.u. High",
            annotation_position="top left",
            annotation_font=dict(size=10, color="#FDE047"),
            secondary_y=False,
        )
        if tdf["power_factor"].notna().any():
            fig_pq.add_hline(
                y=0.85,
                line_dash="dash",
                line_color="#EA580C",
                annotation_text="0.85 PF Limit",
                annotation_position="bottom right",
                annotation_font=dict(size=10, color="#FDBA74"),
                secondary_y=True,
            )
        apply_isa101_chart_layout(fig_pq, yaxis_title="Voltage (p.u.)", height=300, x_range=x_range)
        fig_pq.update_yaxes(title_text="Voltage (p.u.)", range=[0.88, 1.08], dtick=0.05, secondary_y=False, gridcolor="#1E293B")
        fig_pq.update_yaxes(title_text="Power Factor", range=[0.75, 1.02], dtick=0.05, secondary_y=True, showgrid=False)
        st.plotly_chart(fig_pq, width="stretch", config=PLOTLY_CONFIG)

    if tdf["frequency_hz"].notna().any():
        st.space("small")
        with st.container(border=True):
            fh_col, fd_col = st.columns([4.2, 1.0])
            with fh_col:
                render_panel_header(
                    "GRID FREQUENCY STABILITY VS. IEGC BAND (49.90 - 50.05 HZ)",
                    f"NOMINAL {settings.nominal_frequency_hz:.1f} HZ // {selected_asset}",
                )
            fd_col.download_button(
                "Export Telemetry CSV",
                data=tdf.drop(columns=["timestamp_ist"], errors="ignore").to_csv(index=False).encode("utf-8"),
                file_name=f"{selected_asset}_telemetry.csv",
                mime="text/csv",
                width="stretch",
            )
            freq_df = tdf.dropna(subset=["frequency_hz"]).copy()
            fig_freq = go.Figure()
            fig_freq.add_trace(
                go.Scatter(
                    x=freq_df["timestamp_ist"],
                    y=freq_df["frequency_hz"],
                    mode="lines",
                    name="Grid Frequency (Hz)",
                    line=dict(color="#10B981", width=2.1),
                    fill="tozeroy",
                    fillcolor="rgba(16, 185, 129, 0.07)",
                )
            )
            fig_freq.add_hrect(
                y0=49.90,
                y1=50.05,
                fillcolor="rgba(16, 185, 129, 0.09)",
                line_width=0,
            )
            fig_freq.add_hline(
                y=49.90,
                line_dash="dot",
                line_color="#CA8A04",
                annotation_text="49.90 Hz Low",
                annotation_position="bottom right",
                annotation_font=dict(size=10, color="#FDE047"),
            )
            fig_freq.add_hline(
                y=50.05,
                line_dash="dot",
                line_color="#CA8A04",
                annotation_text="50.05 Hz High",
                annotation_position="top right",
                annotation_font=dict(size=10, color="#FDE047"),
            )
            apply_isa101_chart_layout(
                fig_freq,
                yaxis_title="Frequency (Hz)",
                height=245,
                x_range=x_range,
                show_legend=False,
            )
            fig_freq.update_yaxes(range=[49.87, 50.08], dtick=0.05)
            st.plotly_chart(fig_freq, width="stretch", config=PLOTLY_CONFIG)


def render_tab_l3_alarms(
    *,
    db: Any,
    settings: GridSettings,
    filtered_incidents: Any,
    operator_name: str,
) -> None:
    """Render L3 // ALARM LEDGER & VERIFICATION: ISA-18.2 counters, queue, operator actions & ntfy."""
    import streamlit as st

    status_series = (
        filtered_incidents["status"]
        if (not filtered_incidents.empty and "status" in filtered_incidents.columns)
        else None
    )
    open_n = int((status_series == "OPEN").sum()) if status_series is not None else 0
    ack_n = int((status_series == "ACKNOWLEDGED").sum()) if status_series is not None else 0
    ver_n = int((status_series == "VERIFYING").sum()) if status_series is not None else 0
    esc_n = int((status_series == "ESCALATED").sum()) if status_series is not None else 0
    res_n = int((status_series == "RESOLVED").sum()) if status_series is not None else 0
    auto_res = (
        int(((status_series == "RESOLVED") & (filtered_incidents["auto_verified"] == True)).sum())  # noqa: E712
        if status_series is not None and "auto_verified" in filtered_incidents.columns
        else 0
    )

    total_inc = max(1, open_n + ack_n + ver_n + esc_n + res_n)
    render_kpi_grid(
        [
            {
                "label": "OPEN",
                "value": f"{open_n:,}",
                "sub": "Awaiting Operator Ack",
                "tone": "critical" if open_n > 0 else "normal",
                "bar_pct": (100.0 * open_n / total_inc),
            },
            {
                "label": "ACKNOWLEDGED",
                "value": f"{ack_n:,}",
                "sub": "Assigned to Crew / Op",
                "tone": "high" if ack_n > 0 else "normal",
                "bar_pct": (100.0 * ack_n / total_inc),
            },
            {
                "label": "VERIFYING",
                "value": f"{ver_n:,}",
                "sub": f"Target: {settings.verify_consecutive_windows} Normal Windows",
                "tone": "accent" if ver_n > 0 else "normal",
                "bar_pct": (100.0 * ver_n / total_inc),
            },
            {
                "label": "ESCALATED [T2]",
                "value": f"{esc_n:,}",
                "sub": "Control Room Manager" if esc_n > 0 else "No Tier-2 Escalations",
                "tone": "critical" if esc_n > 0 else "normal",
                "bar_pct": (100.0 * esc_n / total_inc),
            },
            {
                "label": "RESOLVED [AUTO]",
                "value": f"{res_n:,}",
                "sub": f"{auto_res} Auto-Verified Closures",
                "tone": "ok" if auto_res > 0 else "normal",
                "bar_pct": (100.0 * res_n / total_inc),
            },
        ]
    )

    st.space("small")

    with st.container(border=True):
        render_panel_header("ISA-18.2 ALARM QUEUE & VERIFICATION LEDGER", f"{len(filtered_incidents)} RECORD(S)")
        if filtered_incidents.empty:
            st.info("No alarm records match the active topology filters.")
        else:
            inc_cols = [
                c
                for c in [
                    "status_badge",
                    "risk_badge",
                    "asset_id",
                    "zone_type",
                    "risk_score",
                    "tier_label",
                    "verification_progress",
                    "auto_verified",
                    "incident_id",
                    "feeder_id",
                    "acknowledged_by",
                    "fix_applied_by",
                    "triggered_reasons",
                ]
                if c in filtered_incidents.columns
            ]
            inc_display = filtered_incidents[inc_cols].copy()
            if "zone_type" in inc_display.columns:
                inc_display["zone_type"] = inc_display["zone_type"].astype(str).str.title()
            st.dataframe(
                inc_display,
                width="stretch",
                hide_index=True,
                column_config={
                    "status_badge": st.column_config.TextColumn("State", width="small"),
                    "risk_badge": st.column_config.TextColumn("Priority", width="small"),
                    "asset_id": st.column_config.TextColumn("Asset ID", width="small"),
                    "zone_type": st.column_config.TextColumn("Zone", width="small"),
                    "risk_score": st.column_config.ProgressColumn(
                        "Risk Score", min_value=0.0, max_value=100.0, format="%.1f", width="small"
                    ),
                    "tier_label": st.column_config.TextColumn("Tier", width="small"),
                    "verification_progress": st.column_config.TextColumn("Verify", width="small"),
                    "auto_verified": st.column_config.CheckboxColumn("Auto", width="small"),
                    "incident_id": st.column_config.TextColumn("Incident ID", width="medium"),
                    "feeder_id": st.column_config.TextColumn("Feeder", width="small"),
                    "acknowledged_by": st.column_config.TextColumn("Ack By", width="small"),
                    "fix_applied_by": st.column_config.TextColumn("Fix By", width="small"),
                    "triggered_reasons": st.column_config.TextColumn("Root Cause", width="large"),
                },
            )

    st.space("small")

    render_feedback_banner(st.session_state.get("l3_action_feedback"))
    resp_col, push_col = st.columns([1.45, 1.0])
    with resp_col:
        with st.container(border=True):
            render_panel_header("OPERATOR RESPONSE PANEL", f"OPERATOR // {operator_name}")
            active_ids = (
                filtered_incidents.loc[
                    filtered_incidents["status"].isin(list(ACTIVE_INCIDENT_STATUSES)),
                    "incident_id",
                ].tolist()
                if (not filtered_incidents.empty and "status" in filtered_incidents.columns)
                else []
            )
            if active_ids:
                chosen_inc = st.selectbox("Select Active Incident", options=active_ids)
                rb1, rb2, rb3, rb4 = st.columns(4)
                if rb1.button("Acknowledge", key="btn_l3_ack", width="stretch"):
                    ok = acknowledge_incident(db, chosen_inc, operator_name, settings)
                    st.session_state["l3_action_feedback"] = {
                        "tone": "ok" if ok else "watch",
                        "ts": now_ist_str(),
                        "message": (
                            f"ACKNOWLEDGED {chosen_inc} by {operator_name}."
                            if ok
                            else f"NO CHANGE -- {chosen_inc} is already acknowledged or verifying."
                        ),
                    }
                    _rerun_control_room()
                if rb2.button("Mark Fix Applied", key="btn_l3_fix", width="stretch"):
                    ok = mark_fix_applied(db, chosen_inc, operator_name, settings)
                    st.session_state["l3_action_feedback"] = {
                        "tone": "ok" if ok else "watch",
                        "ts": now_ist_str(),
                        "message": (
                            f"VERIFYING {chosen_inc} -- fix logged by {operator_name}; awaiting {settings.verify_consecutive_windows} normal windows."
                            if ok
                            else f"NO CHANGE -- {chosen_inc} could not transition to VERIFYING."
                        ),
                    }
                    _rerun_control_room()
                if rb3.button("Escalate to Tier 2", key="btn_l3_escalate", width="stretch"):
                    ok = escalate_incident(
                        db,
                        chosen_inc,
                        operator_name,
                        reason="Manual escalation from ADMS L3 response panel",
                        settings=settings,
                    )
                    st.session_state["l3_action_feedback"] = {
                        "tone": "critical" if ok else "watch",
                        "ts": now_ist_str(),
                        "message": (
                            f"ESCALATED [T2] {chosen_inc} by {operator_name} -- Control Room Manager alerted."
                            if ok
                            else f"NO CHANGE -- {chosen_inc} is already escalated or resolved."
                        ),
                    }
                    _rerun_control_room()
                if rb4.button("Run Verifier", key="btn_l3_verify", width="stretch"):
                    vres = verify_active_incidents(db, settings=settings)
                    st.session_state["l3_action_feedback"] = {
                        "tone": "watch" if vres["escalated_count"] > 0 else "ok",
                        "ts": now_ist_str(),
                        "message": (
                            f"VERIFIER COMPLETE -- checked={vres['checked_active']}, "
                            f"auto_resolved={vres['auto_resolved_count']}, escalated={vres['escalated_count']}."
                        ),
                    }
                    _rerun_control_room()
            else:
                st.info("Alarm Queue Clear -- No active incidents require operator acknowledgement.")
                st.markdown(
                    f"""
                    <div class="adms-policy-grid">
                        <div class="adms-policy-cell">
                            <div class="adms-policy-lbl">QUEUE STATE</div>
                            <div class="adms-policy-val" style="color:#34D399;">STANDBY / CLEAR</div>
                        </div>
                        <div class="adms-policy-cell">
                            <div class="adms-policy-lbl">VERIFY TARGET</div>
                            <div class="adms-policy-val">{settings.verify_consecutive_windows} NORMAL WINDOWS</div>
                        </div>
                        <div class="adms-policy-cell">
                            <div class="adms-policy-lbl">AUTO-CLOSED</div>
                            <div class="adms-policy-val">{auto_res:,} INCIDENT(S)</div>
                        </div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )

    with push_col:
        with st.container(border=True):
            render_panel_header("MOBILE PUSH VERIFICATION (NTFY)", settings.ntfy_base_url)
            ntfy_topic_input = st.text_input(
                "Target ntfy Topic",
                value=settings.ntfy_tier1_topic,
                help=f"Server: {settings.ntfy_base_url}",
            )
            send_live_http = st.toggle("Live HTTP Push (disable for dry-run)", value=settings.ntfy_enabled)
            if st.button("Send Test Phone Alert (ntfy)", key="btn_l3_ntfy", width="stretch"):
                res = send_test_ntfy_alert(settings, topic=ntfy_topic_input, live_push=send_live_http)
                if res.get("delivered"):
                    mode_lbl = "DRY-RUN" if res.get("dry_run") else f"HTTP {res.get('status_code', 200)}"
                    st.session_state["l3_action_feedback"] = {
                        "tone": "ok",
                        "ts": now_ist_str(),
                        "message": (
                            f"NTFY DELIVERED ({mode_lbl}) -> {res['url']} "
                            f"[Priority={res['priority']}, ActionButtons={res['has_actions']}]"
                        ),
                    }
                else:
                    st.session_state["l3_action_feedback"] = {
                        "tone": "critical",
                        "ts": now_ist_str(),
                        "message": f"NTFY FAILED -> {res.get('url')}: {res.get('error', 'unknown error')}",
                    }
                _rerun_control_room()


def render_tab_l4_engine(
    *,
    db: Any,
    settings: GridSettings,
    mirror_summary: dict[str, Any] | None = None,
) -> None:
    """Render L4 // MONGODB DATA ENGINE & BENCHMARKS: unified mirror parity, live collStats, explain, report."""
    import pandas as pd
    import plotly.graph_objects as go
    import streamlit as st

    now_epoch = datetime.now(timezone.utc).timestamp()
    stats_key = (
        id(db),
        int(getattr(db, "dual_writes_total", 0)),
        int(getattr(db, "mirror_only_writes", 0)),
        bool(getattr(db, "failover_active", False)),
    )
    cached_stats = st.session_state.get("_cached_l4_stats")
    if (
        isinstance(cached_stats, dict)
        and cached_stats.get("key") == stats_key
        and (now_epoch - float(cached_stats.get("ts", 0.0))) < 25.0
    ):
        stats = cached_stats["value"]
    else:
        stats = get_live_collection_stats(db, settings)
        st.session_state["_cached_l4_stats"] = {
            "key": stats_key,
            "ts": now_epoch,
            "value": stats,
        }
    ts_stats = stats["telemetry"]
    bench_json = load_benchmark_report_json()
    comparisons = (
        bench_json.get("index_benchmarks", {}).get("comparisons", [])
        if isinstance(bench_json, dict)
        else []
    )
    max_reduction = max((float(q.get("docs_examined_reduction_pct", 0.0)) for q in comparisons), default=0.0)
    best_speedup = max((float(q.get("wall_speedup_x", 1.0)) for q in comparisons), default=1.0)
    peak_ingest = float(bench_json.get("peak_ingest_docs_per_second", 0.0)) if isinstance(bench_json, dict) else 0.0

    mode_note = "LIVE COLLSTATS / DBSTATS" if stats["is_live_collstats"] else "ESTIMATED (IN-MEMORY BACKUP)"
    st.caption(
        f"Server: {stats.get('server_version', 'MongoDB')}  |  Storage Engine: {mode_note}  |  "
        f"Database: {settings.mongodb_db}  |  Stream Mode: {stats['change_stream_status']}  |  "
        f"External Feed Snapshots: {stats.get('external_feeds_count', 0):,}"
    )

    ratio_val = ts_stats.get("compression_ratio")
    b_lbl = (
        f"{ts_stats['bucket_count']:,} TS Buckets"
        if ts_stats.get("bucket_count") is not None
        else "Time Series Storage"
    )
    render_kpi_grid(
        [
            {
                "label": "Telemetry Docs",
                "value": f"{ts_stats.get('documents', 0):,}",
                "sub": b_lbl,
                "tone": "accent",
                "bar_pct": 100.0,
            },
            {
                "label": "Compressed vs. Raw",
                "value": human_bytes(ts_stats.get("storage_size_bytes")),
                "sub": f"Raw: {human_bytes(ts_stats.get('logical_size_bytes'))}",
                "tone": "normal",
                "bar_pct": min(100.0, (100.0 / ratio_val) if (ratio_val and ratio_val > 0) else 50.0),
            },
            {
                "label": "TS Compression",
                "value": f"{ratio_val:.2f}x" if ratio_val is not None else "n/a",
                "sub": f"Indexes: {human_bytes(ts_stats.get('index_size_bytes'))}",
                "tone": "accent" if (ratio_val or 0) >= 1.2 else "normal",
                "bar_pct": min(100.0, (ratio_val or 0.0) * 20.0),
            },
            {
                "label": "IXSCAN Reduction",
                "value": f"{max_reduction:.1f}%" if comparisons else "n/a",
                "sub": f"Speedup {best_speedup:.2f}x (IXSCAN)",
                "tone": "ok" if max_reduction >= 50.0 else "normal",
                "bar_pct": max_reduction,
            },
            {
                "label": "Peak Ingest Rate",
                "value": f"{peak_ingest:,.0f}/s" if peak_ingest > 0 else "n/a",
                "sub": "500k Batch-5000 Scale",
                "tone": "normal",
                "bar_pct": min(100.0, (peak_ingest / 50000.0) * 100.0) if peak_ingest > 0 else 0.0,
            },
            {
                "label": "Indexes & Stream",
                "value": f"{stats['total_active_indexes']:,} IDX",
                "sub": "REPLICA SET" if "NATIVE" in stats["change_stream_status"] else "POLL FALLBACK",
                "tone": "ok" if "NATIVE" in stats["change_stream_status"] else "normal",
                "bar_pct": 100.0,
            },
        ]
    )

    # Unified Dual-Write Parity Panel (MongoDB Atlas Primary + In-Memory Hot Backup)
    if hasattr(db, "mirror_health_summary"):
        st.space("small")
        ms = mirror_summary if isinstance(mirror_summary, dict) else db.mirror_health_summary(settings)
        sync_ts = ms.get("last_sync_utc")
        sync_str = ensure_ist(sync_ts).strftime("%H:%M:%S IST") if isinstance(sync_ts, datetime) else "BOOTSTRAPPED"
        with st.container(border=True):
            mh_col, mb1, mb2, mb3 = st.columns([2.4, 1.05, 1.05, 1.05])
            with mh_col:
                render_panel_header(
                    "UNIFIED DUAL-WRITE // ATLAS + RAM BACKUP",
                    f"{ms['mode_label']} // {sync_str}",
                    meta_tone="ok" if ms["primary_active"] else "watch",
                )
            if mb1.button(
                "Hydrate RAM from Atlas",
                key="btn_l4_hydrate",
                disabled=not ms["primary_active"],
                width="stretch",
            ):
                with st.spinner("Hydrating in-memory hot backup from MongoDB Atlas..."):
                    hres = db.hydrate_mirror_from_primary(settings)
                if hres.get("ok"):
                    st.session_state["l4_mirror_feedback"] = {
                        "tone": "ok",
                        "ts": now_ist_str(),
                        "message": f"HYDRATED RAM BACKUP -- mirrored {hres['total_mirrored']:,} documents from MongoDB Atlas.",
                    }
                else:
                    st.session_state["l4_mirror_feedback"] = {
                        "tone": "watch",
                        "ts": now_ist_str(),
                        "message": f"HYDRATE SKIPPED -- {hres.get('reason', 'primary inactive')}.",
                    }
                _rerun_control_room()
            if mb2.button(
                "Resync RAM -> Atlas",
                key="btn_l4_resync",
                disabled=not ms["has_primary"],
                width="stretch",
            ):
                with st.spinner("Idempotently resyncing in-memory backup back to MongoDB Atlas..."):
                    rres = db.resync_mirror_to_primary(settings)
                if rres.get("ok"):
                    st.session_state["l4_mirror_feedback"] = {
                        "tone": "ok",
                        "ts": now_ist_str(),
                        "message": (
                            f"RESYNCED TO ATLAS -- upserted {rres['total_pushed']:,} docs "
                            f"(replayed {rres.get('replayed_append', 0):,} buffered failover docs)."
                        ),
                    }
                else:
                    st.session_state["l4_mirror_feedback"] = {
                        "tone": "critical",
                        "ts": now_ist_str(),
                        "message": f"RESYNC FAILED -- {rres.get('reason', 'atlas unreachable')}.",
                    }
                _rerun_control_room()
            if mb3.button(
                "Compact Old Snapshots",
                key="btn_l4_compact",
                width="stretch",
            ):
                with st.spinner("Compacting stale historical risk_snapshots (retaining latest 20 windows)..."):
                    cres = compact_historical_snapshots(db, settings, keep_latest_windows=20)
                if cres.get("ok"):
                    st.session_state["l4_mirror_feedback"] = {
                        "tone": "ok",
                        "ts": now_ist_str(),
                        "message": f"STORAGE COMPACTED -- {cres['message']}",
                    }
                else:
                    st.session_state["l4_mirror_feedback"] = {
                        "tone": "critical",
                        "ts": now_ist_str(),
                        "message": f"COMPACT FAILED -- {cres.get('error', 'unknown error')}",
                    }
                _rerun_control_room()

            render_feedback_banner(st.session_state.get("l4_mirror_feedback"))
            st.caption(
                f"Mode: {ms['mode_label']}  |  Primary Docs: {ms['total_primary_docs']:,}  |  "
                f"RAM Backup Docs: {ms['total_mirror_docs']:,}  |  Dual-Writes: {ms['dual_writes_total']:,}  |  "
                f"Failover Buffer: {ms.get('pending_failover_buffer', 0):,}  |  Failovers: {ms['mirror_fallbacks_total']:,}"
            )
            parity_df = pd.DataFrame(ms["collections"])
            if not ms["has_primary"] and "MongoDB Atlas" in parity_df.columns:
                parity_df["MongoDB Atlas"] = "--"
            st.dataframe(parity_df, width="stretch", hide_index=True)

    st.space("small")

    # End-to-End Connection & Pipeline Health Verifier Matrix (on-demand to avoid WAN boot overhead)
    with st.container(border=True):
        hh_col, hb_col = st.columns([3.8, 1.4])
        health_res = st.session_state.get("l4_health_diag")
        with hh_col:
            if isinstance(health_res, dict):
                hdr_meta = f"{'ALL SYSTEMS HEALTHY' if health_res.get('ok') else 'CHECK SUBSYSTEMS'} // {health_res.get('checked_at_utc', '')}"
                hdr_tone = "ok" if health_res.get("ok") else "watch"
            else:
                hdr_meta = "ON-DEMAND PROBE // CLICK TO VERIFY"
                hdr_tone = "normal"
            render_panel_header(
                "END-TO-END CONNECTION & PIPELINE HEALTH MATRIX",
                hdr_meta,
                meta_tone=hdr_tone,
            )
        if hb_col.button("Run Live Health Check", key="btn_l4_health_check", width="stretch"):
            with st.spinner("Probing MongoDB Atlas RTT, RAM backup parity, live feeds, and pipelines..."):
                st.session_state["l4_health_diag"] = run_system_health_diagnostics(db, settings)
            _rerun_control_room()
        health_rows = health_res.get("rows") if isinstance(health_res, dict) else None
        if health_rows:
            st.dataframe(pd.DataFrame(health_rows), width="stretch", hide_index=True)
        else:
            st.caption(
                "Click Run Live Health Check to probe MongoDB Atlas ping RTT, Unified Dual-Write parity, "
                "KPTCL SLDC + Open-Meteo feed freshness, risk pipeline window alignment, and ISA-18.2 alarm sync."
            )

    st.space("small")

    with st.container(border=True):
        render_panel_header("LIVE MONGODB COLLECTION FOOTPRINT", f"DB // {settings.mongodb_db}")
        coll_rows = [
            {
                "Collection": r["collection"],
                "Storage Type": r["kind"],
                "Documents": r["documents"],
                "Raw Logical Size": human_bytes(r["logical_size_bytes"]),
                "Compressed Storage": human_bytes(r["storage_size_bytes"]),
                "Index Size": human_bytes(r["index_size_bytes"]),
                "Indexes": r["index_count"],
                "Compression": f"{r['compression_ratio']:.2f}x" if r["compression_ratio"] else "--",
            }
            for r in stats["collections"]
        ]
        st.dataframe(pd.DataFrame(coll_rows), width="stretch", hide_index=True)

    st.space("small")

    if stats["is_live_collstats"]:
        with st.container(border=True):
            eh_col, eb_col = st.columns([3.8, 1.4])
            with eh_col:
                render_panel_header(
                    "LIVE MONGODB ATLAS QUERY PLAN PROFILER",
                    f"EXPLAIN('EXECUTIONSTATS') // {stats.get('server_version', 'MONGODB')}",
                )
            if eb_col.button("Run Live explain() Profiler", key="btn_l4_live_explain", width="stretch"):
                with st.spinner("Executing live explain('executionStats') against MongoDB Atlas..."):
                    st.session_state["l4_live_explain_result"] = run_live_atlas_explain_profiler(db, settings)
            live_exp = st.session_state.get("l4_live_explain_result")
            if isinstance(live_exp, dict):
                if live_exp.get("ok") and live_exp.get("rows"):
                    st.dataframe(pd.DataFrame(live_exp["rows"]), width="stretch", hide_index=True)
                elif live_exp.get("error"):
                    st.warning(f"Live explain() unavailable: {live_exp['error']}")
            else:
                st.caption(
                    "Click Run Live explain() Profiler to inspect real-time IXSCAN stages, "
                    "docs examined, and execution latency directly on your connected MongoDB cluster."
                )

        st.space("small")

    if comparisons:
        with st.container(border=True):
            render_panel_header(
                "INDEX IMPACT: EXAMINED DOCS / BUCKETS (COLLSCAN VS. IXSCAN)",
                "MONGODB EXPLAIN('EXECUTIONSTATS')",
            )
            qb_rows = []
            for q in comparisons:
                before_ex = q.get("before", {}).get("totalDocsExamined")
                after_ex = q.get("after", {}).get("totalDocsExamined")
                if before_ex is not None and after_ex is not None:
                    qb_rows.append(
                        {
                            "workload": q.get("id", q.get("title", "Query")),
                            "before": int(before_ex),
                            "after": int(after_ex),
                            "reduction_pct": float(q.get("docs_examined_reduction_pct", 0.0)),
                        }
                    )
            if qb_rows:
                qb_df = pd.DataFrame(qb_rows)
                max_before = max(int(qb_df["before"].max()), 100)
                fig_idx = go.Figure()
                fig_idx.add_trace(
                    go.Bar(
                        x=qb_df["workload"],
                        y=qb_df["before"],
                        name="Before Index (COLLSCAN / CLUSTERED)",
                        marker_color="#DC2626",
                        text=qb_df["before"].apply(lambda v: f"{v:,}"),
                        textposition="outside",
                        textfont=dict(size=10),
                        cliponaxis=False,
                    )
                )
                fig_idx.add_trace(
                    go.Bar(
                        x=qb_df["workload"],
                        y=qb_df["after"],
                        name="After Compound Index (IXSCAN)",
                        marker_color="#38BDF8",
                        text=[f"{a:,} (-{r:.0f}%)" for a, r in zip(qb_df["after"], qb_df["reduction_pct"])],
                        textposition="outside",
                        textfont=dict(size=10),
                        cliponaxis=False,
                    )
                )
                fig_idx.update_layout(barmode="group", bargap=0.22, bargroupgap=0.10)
                apply_isa101_chart_layout(
                    fig_idx,
                    xaxis_title="Benchmark Workload",
                    yaxis_title="Docs / Buckets Examined",
                    height=360,
                )
                fig_idx.update_yaxes(range=[0, max_before * 1.24])
                st.plotly_chart(fig_idx, width="stretch", config=PLOTLY_CONFIG)

        st.space("small")

    with st.container(border=True):
        render_panel_header("BIG DATA BENCHMARK REPORT", "reports/benchmark_report.md")
        report_md = load_benchmark_report_markdown()
        if report_md:
            st.markdown(report_md)
        else:
            st.info(
                "Benchmark report not found. Generate it with: "
                "python -m scripts.benchmarks.benchmark_ingest_agg"
            )

    if not stats["is_live_collstats"]:
        st.space("small")
        with st.expander("Attach 24/7 Persistent Cloud Primary (Free MongoDB Atlas M0)", expanded=False):
            st.markdown(
                """
This deployment currently runs on the **In-Memory Hot Backup** with live KPTCL SLDC Karnataka grid telemetry, live Open-Meteo Bengaluru weather, and real OSM KPTCL/BESCOM substations. To enable **Unified Dual-Write (Atlas Primary + In-Memory Backup)** with persistent Time Series buckets and Change Streams for free:

1. Create a free **M0 Sandbox cluster** on MongoDB Atlas and allow network access (`0.0.0.0/0`).
2. In Streamlit Community Cloud, open **App Settings -> Secrets** and configure `MONGODB_URI` (see `.env.example` for the Atlas SRV format):
   ```toml
   MONGODB_URI = "<your-mongodb-atlas-srv-uri>"
   MONGODB_DB = "grid_risk_engine"
   ```
3. Restart the app — it automatically connects to MongoDB Atlas as Primary and mirrors every write to the In-Memory Hot Backup.
"""
            )
