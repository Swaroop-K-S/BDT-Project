"""Unified ISA-101 / ISA-18.2 visual tokens, stylesheet, and chart helpers (zero emojis)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

# ISA-101 / ISA-18.2 Priority Hierarchy & Color Discipline
RISK_LEVEL_ORDER: tuple[str, ...] = ("CRITICAL", "HIGH", "WATCH", "NORMAL")
RISK_LEVEL_COLORS: dict[str, str] = {
    "CRITICAL": "#DC2626",
    "HIGH": "#EA580C",
    "WATCH": "#CA8A04",
    "NORMAL": "#64748B",
}
_RISK_PRIORITY_TAGS: dict[str, str] = {
    "CRITICAL": "[P1] CRITICAL",
    "HIGH": "[P2] HIGH",
    "WATCH": "[P3] WATCH",
    "NORMAL": "NORMAL",
}
_INCIDENT_STATE_TAGS: dict[str, str] = {
    "OPEN": "OPEN",
    "ACKNOWLEDGED": "ACKNOWLEDGED",
    "VERIFYING": "VERIFYING",
    "ESCALATED": "ESCALATED [T2]",
    "RESOLVED": "RESOLVED",
}

PLOTLY_CONFIG: dict[str, Any] = {
    "displaylogo": False,
    "displayModeBar": "hover",
}
CHART_MARGIN: dict[str, int] = {"t": 34, "l": 50, "r": 24, "b": 42}

# Single deduplicated ISA-101 stylesheet: layered dark control-room surfaces
# (#080C12 / #0F1622 / #151F2E), uniform 6-8px radius, balanced CSS grids, zero emojis.
ISA101_SCADA_CSS = """
<style>
    @import url('https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600;700&family=IBM+Plex+Sans:wght@400;500;600;700&display=swap');

    html, body, [class*="css"], .stApp {
        font-family: 'IBM Plex Sans', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
        color: #E6EDF3;
        background-color: #080C12;
        background-image: radial-gradient(ellipse 85% 32% at 50% -8%, rgba(56, 189, 248, 0.065), transparent 68%);
    }

    header[data-testid="stHeader"] {
        background: rgba(8, 12, 18, 0.88) !important;
        backdrop-filter: blur(10px) !important;
        -webkit-backdrop-filter: blur(10px) !important;
        border-bottom: 1px solid rgba(30, 44, 64, 0.65) !important;
        height: 2.75rem !important;
        z-index: 999 !important;
    }

    [data-testid="stMainBlockContainer"],
    .block-container {
        max-width: 100% !important;
        width: 100% !important;
        padding: 3.15rem 1.5rem 2.25rem 1.5rem !important;
        margin-top: 0 !important;
    }

    section[data-testid="stSidebar"] {
        background: linear-gradient(180deg, #0D131E 0%, #0A0F18 100%);
        border-right: 1px solid #1E2C40;
    }

    section[data-testid="stSidebar"][aria-expanded="true"] {
        min-width: 268px !important;
        max-width: 288px !important;
    }

    section[data-testid="stSidebar"][aria-expanded="false"] {
        min-width: 0 !important;
        width: 0 !important;
        max-width: 0 !important;
        overflow: hidden !important;
        border-right: none !important;
    }

    [data-testid="stSidebarHeader"] {
        height: 2.1rem !important;
    }

    [data-testid="stSidebarContent"],
    [data-testid="stSidebarUserContent"] {
        padding-top: 0.75rem !important;
    }

    .adms-sidebar-brand {
        padding: 0 0 0.8rem 0;
        margin-bottom: 0.75rem;
        border-bottom: 1px solid #1E2C40;
    }

    .adms-sidebar-kicker {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.74rem;
        font-weight: 700;
        letter-spacing: 0.13em;
        color: #38BDF8;
        text-transform: uppercase;
        margin: 0;
    }

    .adms-sidebar-sub {
        font-size: 0.78rem;
        color: #94A3B8;
        margin: 0.22rem 0 0.55rem 0;
        line-height: 1.3;
    }

    .adms-sidebar-conn {
        display: inline-flex;
        align-items: center;
        gap: 0.48rem;
        padding: 0.26rem 0.58rem;
        border-radius: 6px;
        background-color: #131D2B;
        border: 1px solid #223247;
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.69rem;
        font-weight: 600;
        letter-spacing: 0.05em;
        color: #E2E8F0;
    }

    .adms-mirror-card {
        background: linear-gradient(135deg, rgba(16, 185, 129, 0.07) 0%, #111A27 55%);
        border: 1px solid #213247;
        border-left: 3px solid #10B981;
        border-radius: 7px;
        padding: 0.6rem 0.72rem;
        margin: 0.15rem 0 0.65rem 0;
        font-family: 'IBM Plex Mono', monospace;
    }

    .adms-mirror-card-warn {
        background: linear-gradient(135deg, rgba(202, 138, 4, 0.09) 0%, #111A27 55%);
        border-left-color: #CA8A04;
    }

    .adms-mirror-title {
        font-size: 0.66rem;
        font-weight: 700;
        letter-spacing: 0.08em;
        color: #38BDF8;
        text-transform: uppercase;
        margin-bottom: 0.35rem;
    }

    .adms-mirror-row {
        display: flex;
        justify-content: space-between;
        align-items: center;
        font-size: 0.69rem;
        color: #94A3B8;
        line-height: 1.48;
    }

    .adms-mirror-val {
        color: #E2E8F0;
        font-weight: 600;
    }

    .adms-mirror-val-ok { color: #34D399; font-weight: 600; }
    .adms-mirror-val-warn { color: #FDE047; font-weight: 600; }

    .adms-conn-dot {
        display: inline-block;
        width: 7px;
        height: 7px;
        border-radius: 50%;
        flex-shrink: 0;
    }

    code, pre, .scada-mono {
        font-family: 'IBM Plex Mono', Consolas, monospace !important;
        font-variant-numeric: tabular-nums !important;
    }

    [data-testid="stVerticalBlockBorderWrapper"] {
        background: linear-gradient(180deg, #101826 0%, #0D1420 100%);
        border: 1px solid #1E2C40;
        border-radius: 8px;
        padding: 0.6rem 0.85rem;
        box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.035), 0 4px 16px rgba(0, 0, 0, 0.24);
        transition: border-color 0.16s ease, box-shadow 0.16s ease;
    }

    [data-testid="stVerticalBlockBorderWrapper"]:hover {
        border-color: #2D415B;
        box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.05), 0 6px 20px rgba(0, 0, 0, 0.32);
    }

    [data-baseweb="select"] > div,
    [data-baseweb="input"] > div,
    [data-baseweb="base-input"] {
        background-color: #141E2D !important;
        border-color: #233348 !important;
        border-radius: 6px !important;
        min-height: 38px !important;
    }

    [data-baseweb="select"] > div:hover,
    [data-baseweb="input"] > div:hover {
        border-color: #364F6E !important;
    }

    [data-testid="stExpander"] {
        background-color: #101826;
        border: 1px solid #1E2C40 !important;
        border-radius: 7px !important;
    }

    [data-testid="stDataFrame"] {
        margin-top: 0.4rem;
        border-radius: 6px;
        overflow: hidden;
    }

    /* Elevated segmented control-room tab strip */
    [data-baseweb="tab-list"] {
        gap: 0.45rem !important;
        background-color: #0E1521 !important;
        border: 1px solid #1E2C40 !important;
        border-radius: 8px !important;
        margin-top: 0.7rem !important;
        margin-bottom: 0.9rem !important;
        padding: 0.28rem 0.35rem !important;
    }

    [data-baseweb="tab-border"] {
        display: none !important;
    }

    [data-baseweb="tab-highlight"] {
        display: none !important;
    }

    [data-baseweb="tab"] {
        font-family: 'IBM Plex Mono', monospace !important;
        font-size: 0.77rem !important;
        font-weight: 600 !important;
        text-transform: uppercase !important;
        letter-spacing: 0.045em !important;
        color: #8B9BB0 !important;
        padding: 0.5rem 0.85rem !important;
        border-radius: 6px !important;
        border: 1px solid transparent !important;
        background: transparent !important;
        transition: background-color 0.15s ease, color 0.15s ease, border-color 0.15s ease !important;
    }

    [data-baseweb="tab"]:hover {
        color: #E2E8F0 !important;
        background-color: rgba(56, 189, 248, 0.06) !important;
    }

    [aria-selected="true"][data-baseweb="tab"] {
        color: #F8FAFC !important;
        background: linear-gradient(180deg, rgba(56, 189, 248, 0.16) 0%, rgba(56, 189, 248, 0.08) 100%) !important;
        border: 1px solid rgba(56, 189, 248, 0.42) !important;
        box-shadow: inset 0 -2px 0 #38BDF8 !important;
    }

    .stButton > button,
    .stDownloadButton > button {
        font-family: 'IBM Plex Sans', sans-serif;
        font-size: 0.8rem;
        font-weight: 600;
        white-space: nowrap !important;
        height: 38px !important;
        min-height: 38px !important;
        border-radius: 6px !important;
        border: 1px solid #26364B !important;
        background-color: #141E2D !important;
        color: #E6EDF3 !important;
        padding: 0 0.75rem !important;
        transition: border-color 0.15s ease, background-color 0.15s ease, transform 0.1s ease;
    }

    .stButton > button:hover:not(:disabled),
    .stDownloadButton > button:hover:not(:disabled) {
        border-color: #3B5576 !important;
        background-color: #1A273A !important;
    }

    .st-key-btn_dispatch_fault button,
    .st-key-btn_l3_escalate button {
        border: 1px solid rgba(220, 38, 38, 0.72) !important;
        background-color: rgba(220, 38, 38, 0.14) !important;
        color: #FCA5A5 !important;
    }

    .st-key-btn_dispatch_fault button:hover:not(:disabled),
    .st-key-btn_l3_escalate button:hover:not(:disabled) {
        border-color: #EF4444 !important;
        background-color: rgba(220, 38, 38, 0.26) !important;
        color: #FEE2E2 !important;
    }

    .st-key-btn_dispatch_mitigate button,
    .st-key-btn_l3_ack button,
    .st-key-btn_l3_ntfy button,
    .st-key-btn_l4_live_explain button,
    .st-key-btn_l4_health_check button,
    .st-key-btn_l4_hydrate button {
        border: 1px solid rgba(56, 189, 248, 0.62) !important;
        background-color: rgba(56, 189, 248, 0.12) !important;
        color: #BAE6FD !important;
    }

    .st-key-btn_dispatch_mitigate button:hover:not(:disabled),
    .st-key-btn_l3_ack button:hover:not(:disabled),
    .st-key-btn_l3_ntfy button:hover:not(:disabled),
    .st-key-btn_l4_live_explain button:hover:not(:disabled),
    .st-key-btn_l4_health_check button:hover:not(:disabled),
    .st-key-btn_l4_hydrate button:hover:not(:disabled) {
        border-color: #38BDF8 !important;
        background-color: rgba(56, 189, 248, 0.24) !important;
        color: #E0F2FE !important;
    }

    .st-key-btn_sync_live_feeds button,
    .st-key-btn_sidebar_sync_live button,
    .st-key-btn_l4_resync button,
    .st-key-btn_sidebar_reconnect button {
        border: 1px solid rgba(16, 185, 129, 0.65) !important;
        background-color: rgba(16, 185, 129, 0.13) !important;
        color: #A7F3D0 !important;
    }

    .st-key-btn_sync_live_feeds button:hover:not(:disabled),
    .st-key-btn_sidebar_sync_live button:hover:not(:disabled),
    .st-key-btn_l4_resync button:hover:not(:disabled),
    .st-key-btn_sidebar_reconnect button:hover:not(:disabled) {
        border-color: #10B981 !important;
        background-color: rgba(16, 185, 129, 0.25) !important;
        color: #ECFDF5 !important;
    }

    /* Command Header Bar */
    .adms-header {
        display: flex;
        justify-content: space-between;
        align-items: center;
        flex-wrap: wrap;
        gap: 0.75rem 1rem;
        padding: 0.8rem 1.15rem;
        width: 100%;
        box-sizing: border-box;
        background: linear-gradient(90deg, rgba(56, 189, 248, 0.06) 0%, #0F1724 45%, #0D1420 100%);
        border: 1px solid #1E2C40;
        border-left: 3px solid #38BDF8;
        border-radius: 8px;
        box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.04), 0 4px 18px rgba(0, 0, 0, 0.28);
        margin: 0;
    }

    .adms-header-critical {
        border-left-color: #DC2626;
        background: linear-gradient(90deg, rgba(220, 38, 38, 0.12) 0%, #0F1724 45%, #0D1420 100%);
    }
    .adms-header-elevated {
        border-left-color: #CA8A04;
        background: linear-gradient(90deg, rgba(202, 138, 4, 0.10) 0%, #0F1724 45%, #0D1420 100%);
    }
    .adms-header-normal { border-left-color: #10B981; }

    .adms-header-left {
        flex: 1 1 360px;
        display: flex;
        flex-direction: column;
        gap: 0.22rem;
        min-width: 0;
    }

    .adms-title {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 1.08rem;
        font-weight: 700;
        letter-spacing: 0.055em;
        line-height: 1.2;
        color: #F8FAFC;
        margin: 0;
    }

    .adms-subtitle {
        font-size: 0.77rem;
        line-height: 1.3;
        color: #94A3B8;
        margin: 0;
    }

    .adms-status-group {
        display: flex;
        align-items: center;
        justify-content: flex-end;
        gap: 0.48rem;
        flex-shrink: 0;
        flex-wrap: wrap;
    }

    .adms-pill {
        display: inline-flex;
        align-items: center;
        gap: 0.38rem;
        white-space: nowrap;
        padding: 0.3rem 0.66rem;
        border-radius: 6px;
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.72rem;
        font-weight: 600;
        letter-spacing: 0.04em;
        border: 1px solid #233348;
        background-color: #131D2B;
        color: #CBD5E1;
        font-variant-numeric: tabular-nums;
    }

    .adms-pill-live {
        border-color: rgba(16, 185, 129, 0.5);
        background-color: rgba(16, 185, 129, 0.10);
        color: #A7F3D0;
    }

    .adms-mode-pill {
        white-space: nowrap;
        height: 38px;
        width: 100%;
        box-sizing: border-box;
        display: inline-flex;
        align-items: center;
        justify-content: center;
        padding: 0 0.75rem;
        border-radius: 6px;
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.72rem;
        font-weight: 600;
        letter-spacing: 0.04em;
        border: 1px solid #233348;
        background-color: #141E2D;
        color: #CBD5E1;
        font-variant-numeric: tabular-nums;
    }

    .adms-pill-normal   { border-color: #2D415B; color: #94A3B8; }
    .adms-pill-watch    { border-color: #CA8A04; background-color: rgba(202, 138, 4, 0.15); color: #FDE047; }
    .adms-pill-high     { border-color: #EA580C; background-color: rgba(234, 88, 12, 0.17); color: #FDBA74; }
    .adms-pill-critical { border-color: #DC2626; background-color: rgba(220, 38, 38, 0.22); color: #FCA5A5; }

    /* Balanced Responsive KPI Grids (ZERO orphan cards!) */
    .adms-kpi-grid {
        display: grid;
        grid-template-columns: repeat(auto-fit, minmax(175px, 1fr));
        gap: 0.72rem;
        width: 100%;
    }

    .adms-kpi-grid-6 {
        grid-template-columns: repeat(6, minmax(0, 1fr));
    }

    .adms-kpi-grid-5 {
        grid-template-columns: repeat(5, minmax(0, 1fr));
    }

    .adms-kpi-grid-4 {
        grid-template-columns: repeat(4, minmax(0, 1fr));
    }

    @media (max-width: 1220px) {
        .adms-kpi-grid-6 { grid-template-columns: repeat(3, minmax(0, 1fr)); }
        .adms-kpi-grid-5 { grid-template-columns: repeat(3, minmax(0, 1fr)); }
    }

    @media (max-width: 760px) {
        .adms-kpi-grid-6,
        .adms-kpi-grid-5,
        .adms-kpi-grid-4 { grid-template-columns: repeat(2, minmax(0, 1fr)); }
    }

    .adms-kpi-card {
        background: linear-gradient(180deg, #111A28 0%, #0D1420 100%);
        border: 1px solid #1E2C40;
        border-top: 2px solid #26384E;
        border-radius: 8px;
        padding: 0.8rem 0.92rem;
        display: flex;
        flex-direction: column;
        justify-content: space-between;
        gap: 0.35rem;
        box-sizing: border-box;
        box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.03), 0 3px 12px rgba(0, 0, 0, 0.2);
        transition: border-color 0.16s ease, transform 0.14s ease;
    }

    .adms-kpi-card:hover {
        border-color: #324A68;
        transform: translateY(-1px);
    }

    .adms-kpi-card-critical {
        border-top: 2px solid #DC2626;
        background: linear-gradient(180deg, rgba(220, 38, 38, 0.10) 0%, #0E1420 100%);
    }
    .adms-kpi-card-high     { border-top-color: #EA580C; }
    .adms-kpi-card-watch    { border-top-color: #CA8A04; }
    .adms-kpi-card-accent   { border-top-color: #38BDF8; }
    .adms-kpi-card-ok       { border-top-color: #10B981; }
    .adms-kpi-card-normal   { border-top-color: #334863; }

    .adms-kpi-label {
        font-family: 'IBM Plex Sans', sans-serif;
        font-size: 0.67rem;
        font-weight: 700;
        text-transform: uppercase;
        letter-spacing: 0.065em;
        color: #8B9BB0;
        line-height: 1.25;
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
    }

    .adms-kpi-value {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 1.48rem;
        font-weight: 600;
        color: #F8FAFC;
        line-height: 1.15;
        font-variant-numeric: tabular-nums;
        white-space: nowrap;
    }

    .adms-kpi-footer { display: flex; flex-direction: column; gap: 0.32rem; margin-top: 0.1rem; }

    .adms-kpi-sub {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.68rem;
        color: #94A3B8;
        font-variant-numeric: tabular-nums;
        line-height: 1.3;
    }

    .adms-kpi-sub-crit   { color: #FCA5A5; }
    .adms-kpi-sub-high   { color: #FDBA74; }
    .adms-kpi-sub-watch  { color: #FDE047; }
    .adms-kpi-sub-accent { color: #7DD3FC; }
    .adms-kpi-sub-ok     { color: #6EE7B7; }

    .adms-micro-track { width: 100%; height: 3px; background-color: #182334; border-radius: 2px; overflow: hidden; }
    .adms-micro-fill  { height: 100%; border-radius: 2px; }

    .adms-panel-hdr {
        display: flex;
        justify-content: space-between;
        align-items: center;
        gap: 0.65rem;
        padding-bottom: 0.45rem;
        margin: 0.05rem 0 0.6rem 0;
        border-bottom: 1px solid #1E2C40;
    }

    .adms-panel-title {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.75rem;
        font-weight: 700;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: #F1F5F9;
        white-space: nowrap;
    }

    .adms-panel-meta {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.69rem;
        color: #8B9BB0;
        letter-spacing: 0.03em;
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
        text-align: right;
    }

    .adms-panel-meta-critical { color: #FCA5A5; }
    .adms-panel-meta-watch    { color: #FDE047; }
    .adms-panel-meta-ok       { color: #6EE7B7; }

    .adms-section-hdr {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.71rem;
        font-weight: 700;
        text-transform: uppercase;
        letter-spacing: 0.075em;
        color: #94A3B8;
        padding-bottom: 0.32rem;
        border-bottom: 1px solid #1E2C40;
        margin: 0.15rem 0 0.55rem 0;
    }

    .adms-faceplate-grid {
        display: grid;
        grid-template-columns: repeat(3, minmax(0, 1fr));
        gap: 0.65rem;
        margin-top: 0.25rem;
    }

    .adms-fp-cell {
        background: #141E2D;
        border: 1px solid #223247;
        border-radius: 7px;
        padding: 0.6rem 0.8rem;
        transition: border-color 0.15s ease;
    }

    .adms-fp-cell:hover { border-color: #364F6E; }

    .adms-fp-lbl {
        font-size: 0.67rem;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: #8B9BB0;
        margin-bottom: 0.22rem;
    }

    .adms-fp-val {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.94rem;
        font-weight: 600;
        color: #F8FAFC;
        font-variant-numeric: tabular-nums;
    }

    .adms-directive {
        background: #141E2D;
        border: 1px solid #223247;
        border-left: 3px solid #64748B;
        border-radius: 7px;
        padding: 0.75rem 0.9rem;
        font-size: 0.84rem;
        color: #E6EDF3;
        line-height: 1.5;
    }

    .adms-directive-critical { border-left-color: #DC2626; background: rgba(220, 38, 38, 0.09); }
    .adms-directive-high     { border-left-color: #EA580C; background: rgba(234, 88, 12, 0.09); }
    .adms-directive-watch    { border-left-color: #CA8A04; background: rgba(202, 138, 4, 0.08); }

    .adms-policy-grid {
        display: grid;
        grid-template-columns: repeat(3, minmax(0, 1fr));
        gap: 0.55rem;
        margin-top: 0.65rem;
    }

    .adms-policy-cell {
        background: #141E2D;
        border: 1px solid #223247;
        border-radius: 6px;
        padding: 0.52rem 0.68rem;
        font-family: 'IBM Plex Mono', monospace;
    }

    .adms-policy-lbl {
        font-size: 0.63rem;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: #8B9BB0;
        margin-bottom: 0.18rem;
    }

    .adms-policy-val {
        font-size: 0.82rem;
        font-weight: 600;
        color: #E2E8F0;
    }

    .adms-feedback {
        padding: 0.6rem 0.85rem;
        border-radius: 7px;
        border: 1px solid #223247;
        border-left: 3px solid #38BDF8;
        background-color: #141E2D;
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.76rem;
        color: #E6EDF3;
        margin-bottom: 0.65rem;
    }

    .adms-feedback-critical { border-left-color: #DC2626; color: #FCA5A5; }
    .adms-feedback-watch    { border-left-color: #CA8A04; color: #FDE047; }
    .adms-feedback-ok       { border-left-color: #10B981; color: #A7F3D0; }

    /* External Telemetry Bar — Balanced 4x2 Grid (Zero orphan cards, zero ellipsis) */
    .adms-ext-bar {
        width: 100%;
        box-sizing: border-box;
        background: linear-gradient(180deg, #101826 0%, #0D1420 100%);
        border: 1px solid #1E2C40;
        border-radius: 8px;
        padding: 0.7rem 0.95rem;
        margin-bottom: 0.78rem;
        box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.035), 0 4px 16px rgba(0, 0, 0, 0.24);
    }

    .adms-ext-bar-hdr {
        display: flex;
        justify-content: space-between;
        align-items: center;
        flex-wrap: wrap;
        gap: 0.5rem 0.75rem;
        padding-bottom: 0.45rem;
        margin-bottom: 0.58rem;
        border-bottom: 1px solid #1E2C40;
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.71rem;
    }

    .adms-ext-tag  { color: #38BDF8; font-weight: 700; letter-spacing: 0.065em; }
    .adms-ext-topo { color: #94A3B8; letter-spacing: 0.035em; }

    .adms-ext-grid {
        display: grid;
        grid-template-columns: repeat(4, minmax(0, 1fr));
        gap: 0.6rem;
    }

    @media (max-width: 960px) {
        .adms-ext-grid {
            grid-template-columns: repeat(2, minmax(0, 1fr));
        }
    }

    .adms-ext-cell {
        background: linear-gradient(180deg, #152030 0%, #121B29 100%);
        border: 1px solid #223247;
        border-radius: 7px;
        padding: 0.62rem 0.8rem;
        min-height: 70px;
        box-sizing: border-box;
        display: flex;
        flex-direction: column;
        justify-content: space-between;
        transition: border-color 0.15s ease;
    }

    .adms-ext-cell:hover { border-color: #344D6D; }

    .adms-ext-lbl {
        font-family: 'IBM Plex Sans', sans-serif;
        font-size: 0.65rem;
        font-weight: 700;
        text-transform: uppercase;
        letter-spacing: 0.065em;
        color: #8B9BB0;
        white-space: nowrap;
    }

    .adms-ext-val {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 1.08rem;
        font-weight: 600;
        color: #F8FAFC;
        font-variant-numeric: tabular-nums;
        white-space: nowrap;
        line-height: 1.2;
    }

    .adms-ext-unit {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.78rem;
        font-weight: 500;
        color: #8B9BB0;
        margin-left: 0.24rem;
    }

    .adms-ext-val-live   { color: #10B981; }
    .adms-ext-val-cached { color: #CA8A04; }
    .adms-ext-val-warn   { color: #F97316; }

    .adms-ext-sub {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.67rem;
        color: #94A3B8;
        margin-top: 0.2rem;
        line-height: 1.25;
    }

    @keyframes adms-pulse {
        0%   { box-shadow: 0 0 0 0 rgba(16, 185, 129, 0.55); }
        70%  { box-shadow: 0 0 0 6px rgba(16, 185, 129, 0); }
        100% { box-shadow: 0 0 0 0 rgba(16, 185, 129, 0); }
    }

    .adms-live-beacon {
        display: inline-block;
        width: 7px;
        height: 7px;
        border-radius: 50%;
        background-color: #10B981;
        margin-right: 0.4rem;
        vertical-align: middle;
        animation: adms-pulse 2.2s infinite;
    }

    .adms-cached-beacon {
        display: inline-block;
        width: 7px;
        height: 7px;
        border-radius: 50%;
        background-color: #CA8A04;
        margin-right: 0.4rem;
        vertical-align: middle;
    }

    .adms-ext-bar-live {
        border-left: 3px solid #10B981;
        background: linear-gradient(90deg, rgba(16, 185, 129, 0.06) 0%, #101826 36%, #0D1420 100%);
    }

    .adms-ext-bar-cached {
        border-left: 3px solid #CA8A04;
    }

    .adms-lineage-bar {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        justify-content: space-between;
        gap: 0.65rem;
        padding: 0.58rem 0.85rem;
        background-color: #141E2D;
        border: 1px solid #223247;
        border-left: 3px solid #38BDF8;
        border-radius: 7px;
        margin-top: 0.6rem;
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.74rem;
        color: #CBD5E1;
    }

    .adms-lineage-path {
        color: #F1F5F9;
        font-weight: 600;
    }

    .adms-lineage-wx {
        color: #7DD3FC;
    }
</style>
"""


def format_risk_badge(level: str) -> str:
    """Map raw risk level to an ISA-101/ISA-18.2 redundant priority tag (zero emojis)."""
    key = str(level or "NORMAL").upper()
    return _RISK_PRIORITY_TAGS.get(key, key)


def format_incident_badge(status: str, *, auto_verified: bool = False) -> str:
    """Map raw incident status to an ISA-18.2 lifecycle state tag (zero emojis)."""
    key = str(status or "OPEN").upper()
    if key == "RESOLVED" and auto_verified:
        return "RESOLVED [AUTO]"
    return _INCIDENT_STATE_TAGS.get(key, key)


def human_bytes(value: float | int | None) -> str:
    """Format byte count into human-readable KiB/MiB/GiB."""
    if value is None:
        return "n/a"
    size = float(value)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(size) < 1024.0 or unit == "TiB":
            return f"{size:,.1f} {unit}" if unit != "B" else f"{int(size):,} B"
        size /= 1024.0
    return f"{size:,.1f} TiB"


IST_TZ = timezone(timedelta(hours=5, minutes=30))


def ensure_utc(ts: Any) -> datetime | None:
    if not isinstance(ts, datetime):
        return None
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def ensure_ist(ts: Any) -> datetime | None:
    """Convert any UTC/aware/naive timestamp to IST (UTC+05:30) for Bengaluru control-room display."""
    utc_dt = ensure_utc(ts)
    return utc_dt.astimezone(IST_TZ) if utc_dt is not None else None


def now_ist_str(fmt: str = "%H:%M:%S IST") -> str:
    """Return current India Standard Time formatted for SCADA UI timestamps."""
    return datetime.now(IST_TZ).strftime(fmt)


def to_ist_series(series: Any) -> Any:
    """Convert a pandas datetime Series from UTC to wall-clock IST timestamps for Plotly axes."""
    import pandas as pd

    dt_s = pd.to_datetime(series, utc=True, errors="coerce")
    return dt_s.dt.tz_convert(IST_TZ).dt.tz_localize(None)


def apply_isa101_chart_layout(
    fig: Any,
    *,
    xaxis_title: str = "Timestamp (IST)",
    yaxis_title: str = "",
    height: int = 330,
    x_range: list[Any] | None = None,
    show_legend: bool = True,
) -> Any:
    """Apply ISA-101 transparent chart styling with subtle #1E293B gridlines."""
    layout_kwargs: dict[str, Any] = {
        "template": "plotly_dark",
        "title": None,
        "font": dict(family="IBM Plex Mono, monospace", size=11, color="#C9D1D9"),
        "paper_bgcolor": "rgba(0,0,0,0)",
        "plot_bgcolor": "rgba(0,0,0,0)",
        "margin": dict(CHART_MARGIN),
        "height": height,
        "xaxis_title": xaxis_title,
        "yaxis_title": yaxis_title,
        "showlegend": show_legend,
        "legend": dict(
            orientation="h",
            yanchor="bottom",
            y=1.02,
            xanchor="left",
            x=0.0,
            bgcolor="rgba(0,0,0,0)",
            font=dict(family="IBM Plex Sans, sans-serif", size=11, color="#C9D1D9"),
        ),
        "hovermode": "x unified",
        "xaxis": dict(gridcolor="#1E293B", linecolor="#222B36", zeroline=False),
        "yaxis": dict(gridcolor="#1E293B", linecolor="#222B36", zeroline=False),
    }
    if x_range is not None:
        layout_kwargs["xaxis"]["range"] = x_range
    fig.update_layout(**layout_kwargs)
    return fig
