"""Reusable zero-emoji ISA-101 UI components for the ADMS Control Room."""

from __future__ import annotations

import html
from typing import Any

from src.ui.styles import RISK_LEVEL_COLORS


def render_sidebar_brand(
    slot: Any,
    *,
    source_mode: str,
    live_reachable: bool,
    live_feeds_active: bool = False,
    mirror_status: str = "",
) -> None:
    """Render compact SCADA brand lockup with live unified storage indicator dot."""
    ms = str(mirror_status or "").upper()
    if ms == "ATLAS + RAM MIRROR" or (source_mode == "Live MongoDB" and live_reachable):
        conn_dot = "#10B981"
        conn_label = "ATLAS + RAM MIRROR" if ms else "CONNECTED: MONGODB LIVE"
        dot_cls = "adms-live-beacon"
    elif ms == "RAM BACKUP (FAILOVER)":
        conn_dot = "#CA8A04"
        conn_label = "RAM BACKUP (FAILOVER)"
        dot_cls = "adms-conn-dot"
    elif ms == "IN-MEMORY ONLY" and live_feeds_active:
        conn_dot = "#10B981"
        conn_label = "LIVE FEEDS + RAM BACKUP"
        dot_cls = "adms-live-beacon"
    elif source_mode == "In-Memory Demo" and live_feeds_active:
        conn_dot = "#10B981"
        conn_label = "LIVE HYBRID FEEDS"
        dot_cls = "adms-live-beacon"
    elif source_mode == "In-Memory Demo" or ms == "IN-MEMORY ONLY":
        conn_dot = "#CA8A04"
        conn_label = "IN-MEMORY BACKUP"
        dot_cls = "adms-conn-dot"
    else:
        conn_dot = "#DC2626"
        conn_label = "DISCONNECTED"
        dot_cls = "adms-conn-dot"

    slot.markdown(
        f"""
        <div class="adms-sidebar-brand">
            <div class="adms-sidebar-kicker">SCADA // ADMS v4.0</div>
            <div class="adms-sidebar-sub">Bengaluru Live Grid Digital Twin</div>
            <div class="adms-sidebar-conn">
                <span class="{dot_cls}" style="background-color:{conn_dot};margin-right:0;"></span>
                <span>{html.escape(conn_label)}</span>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_sidebar_storage_card(mirror_summary: dict[str, Any]) -> None:
    """Render compact unified dual-write storage summary card in the sidebar."""
    import streamlit as st

    primary_active = bool(mirror_summary.get("primary_active"))
    has_primary = bool(mirror_summary.get("has_primary"))
    card_cls = "adms-mirror-card" if primary_active else "adms-mirror-card adms-mirror-card-warn"
    pri_label = "MONGODB ATLAS" if primary_active else ("OFFLINE (FAILOVER)" if has_primary else "UNCONFIGURED")
    pri_cls = "adms-mirror-val-ok" if primary_active else "adms-mirror-val-warn"
    p_docs = int(mirror_summary.get("total_primary_docs", 0))
    m_docs = int(mirror_summary.get("total_mirror_docs", 0))
    dw_cnt = int(mirror_summary.get("dual_writes_total", 0))
    parity_txt = f"{p_docs:,} / {m_docs:,}" if has_primary else f"{m_docs:,} RAM docs"

    st.markdown(
        f"""
        <div class="{card_cls}">
            <div class="adms-mirror-title">UNIFIED DUAL-WRITE ENGINE</div>
            <div class="adms-mirror-row"><span>PRIMARY</span><span class="{pri_cls}">{html.escape(pri_label)}</span></div>
            <div class="adms-mirror-row"><span>HOT BACKUP</span><span class="adms-mirror-val-ok">IN-MEMORY RAM</span></div>
            <div class="adms-mirror-row"><span>DOCS (PRI/RAM)</span><span class="adms-mirror-val">{html.escape(parity_txt)}</span></div>
            <div class="adms-mirror-row"><span>DUAL-WRITES</span><span class="adms-mirror-val">{dw_cnt:,} ops</span></div>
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
    feed_status: str = "",
    mirror_status: str = "",
) -> None:
    """Render state-reactive ADMS command header bar with unified storage pill."""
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

    ms = str(mirror_status or "").upper()
    if ms == "ATLAS + RAM MIRROR":
        src_tag = "ATLAS + RAM MIRROR"
        src_pill_cls = "adms-pill adms-pill-live"
        src_dot = '<span class="adms-live-beacon" style="margin-right:0;"></span>'
    elif ms == "RAM BACKUP (FAILOVER)":
        src_tag = "RAM BACKUP FAILOVER"
        src_pill_cls = "adms-pill adms-pill-watch"
        src_dot = ""
    elif ms == "IN-MEMORY ONLY":
        src_tag = "LIVE + RAM BACKUP" if str(feed_status).upper() == "LIVE" else "RAM BACKUP"
        src_pill_cls = "adms-pill adms-pill-live" if str(feed_status).upper() == "LIVE" else "adms-pill"
        src_dot = '<span class="adms-live-beacon" style="margin-right:0;"></span>' if str(feed_status).upper() == "LIVE" else ""
    elif source_mode == "Live MongoDB":
        src_tag = "MONGODB LIVE"
        src_pill_cls = "adms-pill adms-pill-live"
        src_dot = '<span class="adms-live-beacon" style="margin-right:0;"></span>'
    elif str(feed_status).upper() == "LIVE":
        src_tag = "LIVE HYBRID TWIN"
        src_pill_cls = "adms-pill adms-pill-live"
        src_dot = '<span class="adms-live-beacon" style="margin-right:0;"></span>'
    else:
        src_tag = "IN-MEMORY BACKUP"
        src_pill_cls = "adms-pill"
        src_dot = ""

    op_esc = html.escape(operator_name)
    sync_esc = html.escape(sync_utc_str)
    st.markdown(
        f"""
        <div class="adms-header {hdr_cls}">
            <div class="adms-header-left">
                <div class="adms-title">GRID RISK ENGINE // ADMS CONTROL ROOM</div>
                <div class="adms-subtitle">Bengaluru Grid Digital Twin | KPTCL SLDC + Open-Meteo + MongoDB Atlas &amp; RAM Mirror</div>
            </div>
            <div class="adms-status-group">
                <span class="adms-pill {cond_cls}">{cond_text}</span>
                <span class="adms-pill">OP: {op_esc}</span>
                <span class="{src_pill_cls}">{src_dot}{html.escape(src_tag)} | {sync_esc}</span>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_external_telemetry_strip(provenance: dict[str, Any]) -> None:
    """Render compact zero-emoji LIVE EXTERNAL TELEMETRY // KPTCL SLDC + OPEN-METEO bar."""
    import streamlit as st
    from src.ui.styles import ensure_utc

    def _fmt_val_unit(val_str: str | None, unit: str) -> str:
        if val_str is None:
            return "N/A"
        return f'{html.escape(val_str)}<span class="adms-ext-unit">{html.escape(unit)}</span>'

    sd_val = provenance.get("state_demand_mw")
    gen_val = provenance.get("state_generation_mw")
    bescom_val = provenance.get("bescom_mw")
    freq_val = provenance.get("grid_freq_hz")
    ncep_val = provenance.get("ncep_renewables_mw")
    pavagada_val = provenance.get("pavagada_solar_mw")
    ui_val = provenance.get("ui_deviation_mw")
    amb_val = provenance.get("avg_ambient_c")
    hum_val = provenance.get("avg_humidity_pct")
    wind_val = provenance.get("avg_wind_speed_kmh")

    sd_html = _fmt_val_unit(f"{sd_val:,.0f}" if sd_val is not None else None, "MW")
    gen_html = _fmt_val_unit(f"{gen_val:,.0f}" if gen_val is not None else None, "MW")
    bescom_html = _fmt_val_unit(f"{bescom_val:,.0f}" if bescom_val is not None else None, "MW")
    freq_html = _fmt_val_unit(f"{freq_val:.2f}" if freq_val is not None else "50.00", "Hz")
    ncep_html = _fmt_val_unit(f"{ncep_val:,.0f}" if ncep_val is not None else None, "MW")
    ui_html = _fmt_val_unit(f"{ui_val:+,.1f}" if ui_val is not None else "0.0", "MW")
    amb_html = _fmt_val_unit(f"{amb_val:.1f}" if amb_val is not None else None, "°C")

    bescom_share = (
        f"{(100.0 * bescom_val / sd_val):.1f}% of Karnataka"
        if (bescom_val is not None and sd_val and sd_val > 0)
        else "Bengaluru Metro"
    )
    gen_sub = (
        f"Balance {(gen_val - sd_val):+,.0f} MW"
        if (gen_val is not None and sd_val is not None)
        else "State Generation"
    )
    ncep_sub = (
        f"Pavagada {pavagada_val:,.0f} MW"
        if pavagada_val is not None
        else f"{(100.0 * ncep_val / sd_val):.1f}% of Demand"
        if (ncep_val is not None and sd_val and sd_val > 0)
        else "NCEP Renewables"
    )
    wx_sub_parts = []
    if hum_val is not None:
        wx_sub_parts.append(f"RH {hum_val:.0f}%")
    if wind_val is not None:
        wx_sub_parts.append(f"Wind {wind_val:.1f} km/h")
    wx_sub = " | ".join(wx_sub_parts) if wx_sub_parts else "Bengaluru Stations"

    status_txt = str(provenance.get("feed_status", "CACHED")).upper()
    is_live = status_txt == "LIVE"
    status_cls = "adms-ext-val-live" if is_live else "adms-ext-val-cached"
    bar_cls = "adms-ext-bar-live" if is_live else "adms-ext-bar-cached"
    beacon_cls = "adms-live-beacon" if is_live else "adms-cached-beacon"
    ui_cls = "adms-ext-val-warn" if (ui_val is not None and abs(ui_val) >= 250.0) else ""
    freq_cls = "adms-ext-val-warn" if (freq_val is not None and (freq_val < 49.90 or freq_val > 50.05)) else ""
    topo_txt = str(provenance.get("topology_source_label", "OSM BENGALURU (KPTCL/BESCOM)"))

    feed_ts = ensure_utc(provenance.get("latest_feed_timestamp"))
    feed_ts_str = feed_ts.strftime("%H:%M:%S UTC") if feed_ts else "LOCAL CACHE"
    kptcl_st = str(provenance.get("kptcl_status", status_txt)).upper()
    wx_st = str(provenance.get("weather_status", status_txt)).upper()
    feed_sub = f"SLDC:{kptcl_st} (60s) | WX:{wx_st} (15m)"

    st.markdown(
        f"""
        <div class="adms-ext-bar {bar_cls}">
            <div class="adms-ext-bar-hdr">
                <span class="adms-ext-tag"><span class="{beacon_cls}"></span>LIVE EXTERNAL TELEMETRY // KPTCL SLDC (60S) + OPEN-METEO (15M)</span>
                <span class="adms-ext-topo">TOPOLOGY: {html.escape(topo_txt)} | LAST SYNC: {html.escape(feed_ts_str)}</span>
            </div>
            <div class="adms-ext-grid">
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">STATE DEMAND</div>
                    <div class="adms-ext-val">{sd_html}</div>
                    <div class="adms-ext-sub">Karnataka SLDC</div>
                </div>
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">STATE GEN</div>
                    <div class="adms-ext-val">{gen_html}</div>
                    <div class="adms-ext-sub">{html.escape(gen_sub)}</div>
                </div>
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">BESCOM LOAD</div>
                    <div class="adms-ext-val">{bescom_html}</div>
                    <div class="adms-ext-sub">{html.escape(bescom_share)}</div>
                </div>
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">GRID FREQ</div>
                    <div class="adms-ext-val {freq_cls}">{freq_html}</div>
                    <div class="adms-ext-sub">Band 49.90-50.05 Hz</div>
                </div>
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">RENEWABLES</div>
                    <div class="adms-ext-val">{ncep_html}</div>
                    <div class="adms-ext-sub">{html.escape(ncep_sub)}</div>
                </div>
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">UI DEVIATION</div>
                    <div class="adms-ext-val {ui_cls}">{ui_html}</div>
                    <div class="adms-ext-sub">Schedule vs Actual</div>
                </div>
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">AMBIENT TEMP</div>
                    <div class="adms-ext-val">{amb_html}</div>
                    <div class="adms-ext-sub">{html.escape(wx_sub)}</div>
                </div>
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">FEED STATUS</div>
                    <div class="adms-ext-val {status_cls}">{html.escape(status_txt)}</div>
                    <div class="adms-ext-sub">{html.escape(feed_sub)}</div>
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
    """Render structured ISA-101 KPI cards in a balanced CSS grid with zero orphan rows."""
    import streamlit as st

    tone_fill = {
        "critical": "#DC2626",
        "high": "#EA580C",
        "watch": "#CA8A04",
        "accent": "#38BDF8",
        "ok": "#10B981",
        "normal": "#475569",
    }
    tone_sub_cls = {
        "critical": "adms-kpi-sub-crit",
        "high": "adms-kpi-sub-high",
        "watch": "adms-kpi-sub-watch",
        "accent": "adms-kpi-sub-accent",
        "ok": "adms-kpi-sub-ok",
        "normal": "",
    }
    grid_cls = f"adms-kpi-grid adms-kpi-grid-{len(cards)}" if len(cards) in {4, 5, 6} else "adms-kpi-grid"
    parts = [f'<div class="{grid_cls}">']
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


def _clean_lineage_token(val: Any) -> str:
    if val is None:
        return ""
    txt = str(val).strip()
    if txt.lower() in {"", "nan", "none", "null", "nat"}:
        return ""
    return txt


def render_asset_lineage_strip(asset_info: Any, provenance: dict[str, Any] | None = None) -> None:
    """Render compact topology lineage + live substation micro-weather bar for L2 Diagnostics."""
    import streamlit as st

    prov = provenance or {}
    sid = _clean_lineage_token(asset_info["substation_id"])
    fdr = _clean_lineage_token(asset_info["feeder_id"])
    aid = _clean_lineage_token(asset_info["asset_id"])
    upstream = _clean_lineage_token(asset_info.get("upstream_feeder_id") if hasattr(asset_info, "get") else None)
    sub_names = prov.get("substation_names") or {}
    sub_label = f"{sid} ({sub_names[sid]})" if sid in sub_names else sid

    hops: list[str] = [sub_label] if sub_label else []
    seen_ids = {sid} if sid else set()
    if upstream and upstream not in seen_ids and upstream not in {fdr, aid}:
        hops.append(upstream)
        seen_ids.add(upstream)
    if fdr and fdr not in seen_ids and fdr != aid:
        hops.append(fdr)
        seen_ids.add(fdr)
    if aid and aid not in seen_ids:
        hops.append(aid)
    path_txt = " -> ".join(hops)

    op = _clean_lineage_token(asset_info.get("operator", "BESCOM/KPTCL") if hasattr(asset_info, "get") else "BESCOM/KPTCL") or "BESCOM/KPTCL"
    kv = asset_info.get("voltage_kv") if hasattr(asset_info, "get") else None
    kv_clean = _clean_lineage_token(kv)
    kv_txt = f"{float(kv_clean):.0f} kV" if kv_clean else ""
    osm_id = _clean_lineage_token(asset_info.get("osm_id") if hasattr(asset_info, "get") else None)
    meta_bits = [bit for bit in (op, kv_txt, f"OSM:{osm_id}" if osm_id else "") if bit]
    meta_txt = " | ".join(meta_bits)

    wx_map = prov.get("weather_by_substation") or {}
    sub_wx = wx_map.get(sid)
    if isinstance(sub_wx, dict) and sub_wx.get("temperature_c") is not None:
        wx_txt = (
            f"OPEN-METEO STATION: {float(sub_wx['temperature_c']):.1f} °C"
            f" | RH {float(sub_wx.get('relative_humidity_pct', 55.0)):.0f}%"
            f" | WIND {float(sub_wx.get('wind_speed_kmh', 8.5)):.1f} km/h"
        )
    elif prov.get("avg_ambient_c") is not None:
        wx_txt = f"BENGALURU AMBIENT: {float(prov['avg_ambient_c']):.1f} °C"
    else:
        wx_txt = "AMBIENT WEATHER: CACHED"

    st.markdown(
        f"""
        <div class="adms-lineage-bar">
            <span class="adms-lineage-path">LINEAGE: {html.escape(path_txt)}</span>
            <span>{html.escape(meta_txt)}</span>
            <span class="adms-lineage-wx">{html.escape(wx_txt)}</span>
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
    if source_mode in {"Live MongoDB", "Unified (Atlas + RAM Backup)"}:
        st.caption(
            "Use the one-click initializer above or Run Risk Pipeline in the sidebar to populate both "
            "MongoDB Atlas and the in-memory hot backup simultaneously."
        )
