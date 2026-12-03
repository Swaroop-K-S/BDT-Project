"""Reusable zero-emoji ISA-101 UI components for the ADMS Control Room."""

from __future__ import annotations

import html
from typing import Any

from src.ui.styles import RISK_LEVEL_COLORS


def render_sidebar_brand(slot: Any, *, source_mode: str, live_reachable: bool) -> None:
    """Render compact SCADA brand lockup with connection indicator dot."""
    if source_mode == "In-Memory Demo":
        conn_dot = "#CA8A04"
        conn_label = "DEMO MODE"
    elif live_reachable:
        conn_dot = "#10B981"
        conn_label = "CONNECTED: LOCAL REPLICA"
    else:
        conn_dot = "#DC2626"
        conn_label = "DISCONNECTED"

    slot.markdown(
        f"""
        <div class="adms-sidebar-brand">
            <div class="adms-sidebar-kicker">SCADA // ADMS v2.4</div>
            <div class="adms-sidebar-sub">MongoDB Grid Telemetry Engine</div>
            <div class="adms-sidebar-conn">
                <span class="adms-conn-dot" style="background-color:{conn_dot};"></span>
                <span>{conn_label}</span>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_adms_header(
    *,
    kpis: dict[str, Any] | None,
    operator_name: str,
    sync_utc_str: str,
    source_mode: str,
) -> None:
    """Render single-row state-reactive ADMS command header bar."""
    import streamlit as st

    if kpis is None:
        cond_text = "INITIALIZING"
        cond_cls = "adms-pill-normal"
        hdr_cls = "adms-header-normal"
    elif kpis["active_critical"] > 0:
        cond_text = f"CRITICAL ALERT - {kpis['active_critical']} ASSETS"
        cond_cls = "adms-pill-critical"
        hdr_cls = "adms-header-critical"
    elif kpis["active_high"] > 0 or kpis.get("active_watch", 0) > 0:
        elevated = kpis["active_high"] + kpis.get("active_watch", 0)
        cond_text = f"ELEVATED WATCH - {elevated} ASSETS"
        cond_cls = "adms-pill-high" if kpis["active_high"] > 0 else "adms-pill-watch"
        hdr_cls = "adms-header-elevated"
    else:
        cond_text = "SYSTEM NORMAL"
        cond_cls = "adms-pill-normal"
        hdr_cls = "adms-header-normal"

    src_tag = "MONGODB LIVE" if source_mode == "Live MongoDB" else "IN-MEMORY DEMO"
    op_esc = html.escape(operator_name)
    sync_esc = html.escape(sync_utc_str)
    st.markdown(
        f"""
        <div class="adms-header {hdr_cls}">
            <div class="adms-header-left">
                <div class="adms-title">GRID RISK ENGINE // ADMS CONTROL ROOM</div>
                <div class="adms-subtitle">Large-Scale Energy &amp; Power Grid Data Processing and Risk Assessment (MongoDB Time Series)</div>
            </div>
            <div class="adms-status-group">
                <span class="adms-pill {cond_cls}">{cond_text}</span>
                <span class="adms-pill">OP: {op_esc}</span>
                <span class="adms-pill">{src_tag} | {sync_esc}</span>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_external_telemetry_strip(provenance: dict[str, Any]) -> None:
    """Render compact zero-emoji LIVE EXTERNAL TELEMETRY // KPTCL SLDC + OPEN-METEO bar."""
    import streamlit as st

    def _fmt_val_unit(val_str: str | None, unit: str) -> str:
        if val_str is None:
            return "N/A"
        return f'{html.escape(val_str)}<span class="adms-ext-unit">{html.escape(unit)}</span>'

    sd_html = _fmt_val_unit(
        f"{provenance['state_demand_mw']:,.0f}" if provenance.get("state_demand_mw") is not None else None,
        "MW",
    )
    bescom_html = _fmt_val_unit(
        f"{provenance['bescom_mw']:,.0f}" if provenance.get("bescom_mw") is not None else None,
        "MW",
    )
    freq_val = provenance.get("grid_freq_hz")
    freq_html = _fmt_val_unit(f"{freq_val:.2f}" if freq_val is not None else "50.00", "Hz")
    ncep_html = _fmt_val_unit(
        f"{provenance['ncep_renewables_mw']:,.0f}" if provenance.get("ncep_renewables_mw") is not None else None,
        "MW",
    )
    ui_val = provenance.get("ui_deviation_mw")
    ui_html = _fmt_val_unit(f"{ui_val:+,.1f}" if ui_val is not None else "0.0", "MW")
    amb_html = _fmt_val_unit(
        f"{provenance['avg_ambient_c']:.1f}" if provenance.get("avg_ambient_c") is not None else None,
        "°C",
    )
    status_txt = str(provenance.get("feed_status", "CACHED")).upper()
    status_cls = "adms-ext-val-live" if status_txt == "LIVE" else "adms-ext-val-cached"
    ui_cls = "adms-ext-val-warn" if (ui_val is not None and abs(ui_val) >= 250.0) else ""
    freq_cls = "adms-ext-val-warn" if (freq_val is not None and (freq_val < 49.90 or freq_val > 50.05)) else ""
    topo_txt = str(provenance.get("topology_source_label", "OSM BENGALURU (KPTCL/BESCOM)"))

    st.markdown(
        f"""
        <div class="adms-ext-bar">
            <div class="adms-ext-bar-hdr">
                <span class="adms-ext-tag">LIVE EXTERNAL TELEMETRY // KPTCL SLDC + OPEN-METEO</span>
                <span class="adms-ext-topo">TOPOLOGY: {html.escape(topo_txt)}</span>
            </div>
            <div class="adms-ext-grid">
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">STATE DEMAND</div>
                    <div class="adms-ext-val">{sd_html}</div>
                </div>
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">BESCOM LOAD</div>
                    <div class="adms-ext-val">{bescom_html}</div>
                </div>
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">GRID FREQ</div>
                    <div class="adms-ext-val {freq_cls}">{freq_html}</div>
                </div>
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">RENEWABLES</div>
                    <div class="adms-ext-val">{ncep_html}</div>
                </div>
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">UI DEVIATION</div>
                    <div class="adms-ext-val {ui_cls}">{ui_html}</div>
                </div>
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">AMBIENT TEMP</div>
                    <div class="adms-ext-val">{amb_html}</div>
                </div>
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">FEED STATUS</div>
                    <div class="adms-ext-val {status_cls}">{html.escape(status_txt)}</div>
                </div>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_panel_header(title: str, meta: str = "", *, meta_tone: str = "") -> None:
    """Render a consistent left-aligned panel title bar with right-aligned unit/window/status metadata."""
    import streamlit as st

    tone_cls = f" adms-panel-meta-{meta_tone}" if meta_tone in {"critical", "watch", "ok"} else ""
    meta_html = (
        f'<span class="adms-panel-meta{tone_cls}" title="{html.escape(meta)}">{html.escape(meta)}</span>'
        if meta
        else ""
    )
    st.markdown(
        f'<div class="adms-panel-hdr"><span class="adms-panel-title">{html.escape(title)}</span>{meta_html}</div>',
        unsafe_allow_html=True,
    )


def render_kpi_grid(cards: list[dict[str, Any]]) -> None:
    """Render structured ISA-101 KPI cards in a responsive CSS grid."""
    import streamlit as st

    tone_fill = {
        "critical": "#DC2626",
        "high": "#EA580C",
        "watch": "#CA8A04",
        "accent": "#38BDF8",
        "normal": "#475569",
    }
    tone_sub_cls = {
        "critical": "adms-kpi-sub-crit",
        "high": "adms-kpi-sub-high",
        "watch": "adms-kpi-sub-watch",
        "accent": "adms-kpi-sub-accent",
        "normal": "",
    }
    parts = ['<div class="adms-kpi-grid">']
    for c in cards:
        tone = str(c.get("tone", "normal"))
        label = html.escape(str(c.get("label", "")))
        value = html.escape(str(c.get("value", "")))
        sub = html.escape(str(c.get("sub", "")))
        pct = c.get("bar_pct")
        bar_html = ""
        if pct is not None:
            clamped = max(0.0, min(100.0, float(pct)))
            color = tone_fill.get(tone, "#475569")
            bar_html = (
                f'<div class="adms-micro-track">'
                f'<div class="adms-micro-fill" style="width:{clamped:.1f}%;background-color:{color};"></div>'
                f"</div>"
            )
        sub_cls = tone_sub_cls.get(tone, "")
        parts.append(
            f'<div class="adms-kpi-card adms-kpi-card-{tone}">'
            f'<div class="adms-kpi-label">{label}</div>'
            f'<div class="adms-kpi-value">{value}</div>'
            f'<div class="adms-kpi-footer">'
            f'<div class="adms-kpi-sub {sub_cls}">{sub}</div>'
            f"{bar_html}"
            f"</div>"
            f"</div>"
        )
    parts.append("</div>")
    st.markdown("".join(parts), unsafe_allow_html=True)


def render_feedback_banner(feedback: dict[str, Any] | None) -> None:
    """Render persistent operator action feedback banner."""
    import streamlit as st

    if not feedback:
        return
    tone = str(feedback.get("tone", "ok"))
    msg = html.escape(str(feedback.get("message", "")))
    ts = html.escape(str(feedback.get("ts", "")))
    prefix = f"[{ts}] " if ts else ""
    st.markdown(
        f'<div class="adms-feedback adms-feedback-{tone}">{prefix}{msg}</div>',
        unsafe_allow_html=True,
    )


def render_equipment_faceplate(asset_info: Any) -> None:
    """Render a 2-row x 3-column ISA-101 Equipment Faceplate specification strip."""
    import streamlit as st

    lvl = str(asset_info["risk_level"])
    lvl_color = RISK_LEVEL_COLORS.get(lvl, "#64748B")
    st.markdown(
        f"""
        <div class="adms-faceplate-grid">
            <div class="adms-fp-cell">
                <div class="adms-fp-lbl">Rated Capacity (kVA)</div>
                <div class="adms-fp-val">{asset_info['rated_kva']:,.0f} kVA</div>
            </div>
            <div class="adms-fp-cell">
                <div class="adms-fp-lbl">Max Oil Temp Limit</div>
                <div class="adms-fp-val">{asset_info['max_oil_temp_limit_c']:.1f} °C</div>
            </div>
            <div class="adms-fp-cell" style="border-color:{lvl_color};">
                <div class="adms-fp-lbl">Current Priority &amp; Risk</div>
                <div class="adms-fp-val" style="color:{lvl_color};">{html.escape(str(asset_info['risk_badge']))} ({asset_info['risk_score']:.1f}/100)</div>
            </div>
            <div class="adms-fp-cell">
                <div class="adms-fp-lbl">Substation</div>
                <div class="adms-fp-val">{html.escape(str(asset_info['substation_id']))}</div>
            </div>
            <div class="adms-fp-cell">
                <div class="adms-fp-lbl">Feeder</div>
                <div class="adms-fp-val">{html.escape(str(asset_info['feeder_id']))}</div>
            </div>
            <div class="adms-fp-cell">
                <div class="adms-fp-lbl">Distribution Zone</div>
                <div class="adms-fp-val">{html.escape(str(asset_info['zone_type']).upper())}</div>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_cold_start_guide(cold_start: dict[str, Any], source_mode: str) -> None:
    """Render clean cold-start setup instructions when risk_snapshots is empty."""
    import streamlit as st

    counts = cold_start["counts"]
    st.info(
        "Cold-Start Detected -- Collections require initialization or telemetry ingestion.\n\n"
        f"Current counts: grid_topology={counts['grid_topology']:,}, "
        f"grid_telemetry={counts['grid_telemetry']:,}, "
        f"risk_snapshots={counts['risk_snapshots']:,}, "
        f"grid_incidents={counts['grid_incidents']:,}."
    )
    st.markdown(
        """
### Initialization Commands
1. Start MongoDB replica set (`rs0`):
   ```powershell
   copy .env.example .env
   docker compose up -d
   ```
2. Initialize collections and seed Bengaluru grid topology:
   ```powershell
   python -m src.db.collections --init --list-indexes
   python -m scripts.seed_topology --real-osm --init-collections --verify-idempotency
   ```
3. Ingest telemetry and run risk assessment:
   ```powershell
   python -m src.ingest.simulator --records 5000 --scenario evening_peak_heatwave
   python -m scripts.run_pipeline --mode assess-only --window-minutes 90 --verify-idempotency
   ```
"""
    )
    if source_mode == "Live MongoDB":
        st.caption("Use Run Risk Pipeline in the sidebar to initialize and score data directly from the control room.")
