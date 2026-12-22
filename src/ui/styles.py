"""Unified ISA-101 / ISA-18.2 visual tokens, stylesheet, and chart helpers (zero emojis)."""

from __future__ import annotations

from datetime import datetime, timezone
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

# Single deduplicated ISA-101 stylesheet: 3-tier surfaces (#0A0E14 / #11161F / #171E29),
# uniform 6px border radius, zero negative top margins, zero emojis.
ISA101_SCADA_CSS = """
<style>
    @import url('https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600;700&family=IBM+Plex+Sans:wght@400;500;600;700&display=swap');

    html, body, [class*="css"], .stApp {
        font-family: 'IBM Plex Sans', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
        color: #E6EDF3;
        background-color: #0A0E14;
    }

    header[data-testid="stHeader"] {
        background: transparent !important;
        height: 2.5rem !important;
    }

    [data-testid="stMainBlockContainer"],
    .block-container {
        max-width: 100% !important;
        width: 100% !important;
        padding: 2.25rem 1.5rem 1.5rem 1.5rem !important;
        margin-top: 0 !important;
    }

    section[data-testid="stSidebar"] {
        background-color: #11161F;
        border-right: 1px solid #222B36;
    }

    section[data-testid="stSidebar"][aria-expanded="true"] {
        min-width: 260px !important;
        max-width: 280px !important;
    }

    section[data-testid="stSidebar"][aria-expanded="false"] {
        min-width: 0 !important;
        width: 0 !important;
        max-width: 0 !important;
        overflow: hidden !important;
        border-right: none !important;
    }

    [data-testid="stSidebarHeader"] {
        height: 2rem !important;
    }

    [data-testid="stSidebarContent"],
    [data-testid="stSidebarUserContent"] {
        padding-top: 1rem !important;
    }

    .adms-sidebar-brand {
        padding: 0 0 0.85rem 0;
        margin-bottom: 0.85rem;
        border-bottom: 1px solid #222B36;
    }

    .adms-sidebar-kicker {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.72rem;
        font-weight: 700;
        letter-spacing: 0.12em;
        color: #38BDF8;
        text-transform: uppercase;
        margin: 0;
    }

    .adms-sidebar-sub {
        font-size: 0.78rem;
        color: #8B949E;
        margin: 0.2rem 0 0.55rem 0;
        line-height: 1.3;
    }

    .adms-sidebar-conn {
        display: inline-flex;
        align-items: center;
        gap: 0.45rem;
        padding: 0.22rem 0.5rem;
        border-radius: 6px;
        background-color: #171E29;
        border: 1px solid #222B36;
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.69rem;
        font-weight: 600;
        letter-spacing: 0.05em;
        color: #C9D1D9;
    }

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
        background-color: #11161F;
        border: 1px solid #222B36;
        border-radius: 6px;
        padding: 0.45rem 0.65rem;
        transition: border-color 0.15s ease;
    }

    [data-testid="stVerticalBlockBorderWrapper"]:hover {
        border-color: #334155;
    }

    [data-baseweb="select"] > div,
    [data-baseweb="input"] > div,
    [data-baseweb="base-input"] {
        background-color: #171E29 !important;
        border-color: #222B36 !important;
        border-radius: 6px !important;
        min-height: 38px !important;
    }

    [data-baseweb="select"] > div:hover,
    [data-baseweb="input"] > div:hover {
        border-color: #334155 !important;
    }

    [data-testid="stDataFrame"] {
        margin-top: 0.5rem;
        border-radius: 6px;
    }

    [data-baseweb="tab-list"] {
        gap: 1.5rem !important;
        border-bottom: 1px solid #222B36 !important;
        margin-top: 0.75rem !important;
        margin-bottom: 1rem !important;
        padding-left: 0 !important;
    }

    [data-baseweb="tab-border"] {
        display: none !important;
    }

    [data-baseweb="tab-highlight"] {
        background-color: #38BDF8 !important;
        height: 2px !important;
    }

    [data-baseweb="tab"] {
        font-family: 'IBM Plex Mono', monospace !important;
        font-size: 0.8rem !important;
        font-weight: 600 !important;
        text-transform: uppercase !important;
        letter-spacing: 0.04em !important;
        color: #8B949E !important;
        padding: 0.6rem 0.25rem !important;
        background: transparent !important;
    }

    [aria-selected="true"][data-baseweb="tab"] {
        color: #E6EDF3 !important;
        border-bottom: 2px solid #38BDF8 !important;
    }

    .stButton > button {
        font-family: 'IBM Plex Sans', sans-serif;
        font-size: 0.81rem;
        font-weight: 600;
        white-space: nowrap !important;
        height: 38px !important;
        min-height: 38px !important;
        border-radius: 6px !important;
        border: 1px solid #26303D !important;
        background-color: #171E29 !important;
        color: #E6EDF3 !important;
        padding: 0 0.75rem !important;
        transition: border-color 0.15s ease, background-color 0.15s ease;
    }

    .stButton > button:hover:not(:disabled) {
        border-color: #334155 !important;
        background-color: #1E2736 !important;
    }

    .st-key-btn_dispatch_fault button,
    .st-key-btn_l3_escalate button {
        border: 1px solid rgba(220, 38, 38, 0.72) !important;
        background-color: rgba(220, 38, 38, 0.12) !important;
        color: #FCA5A5 !important;
    }

    .st-key-btn_dispatch_fault button:hover:not(:disabled),
    .st-key-btn_l3_escalate button:hover:not(:disabled) {
        border-color: #DC2626 !important;
        background-color: rgba(220, 38, 38, 0.24) !important;
        color: #FEE2E2 !important;
    }

    .st-key-btn_dispatch_mitigate button,
    .st-key-btn_l3_ack button,
    .st-key-btn_l3_ntfy button {
        border: 1px solid rgba(56, 189, 248, 0.65) !important;
        background-color: rgba(56, 189, 248, 0.11) !important;
        color: #BAE6FD !important;
    }

    .st-key-btn_dispatch_mitigate button:hover:not(:disabled),
    .st-key-btn_l3_ack button:hover:not(:disabled),
    .st-key-btn_l3_ntfy button:hover:not(:disabled) {
        border-color: #38BDF8 !important;
        background-color: rgba(56, 189, 248, 0.22) !important;
        color: #E0F2FE !important;
    }

    .adms-header {
        display: flex;
        justify-content: space-between;
        align-items: center;
        flex-wrap: nowrap;
        gap: 1rem;
        padding: 0.75rem 1.15rem;
        width: 100%;
        box-sizing: border-box;
        background-color: #11161F;
        border: 1px solid #222B36;
        border-left: 3px solid #475569;
        border-radius: 6px;
        margin: 0;
    }

    @media (max-width: 1180px) {
        .adms-header {
            flex-wrap: wrap;
        }
    }

    .adms-header-critical { border-left-color: #DC2626; }
    .adms-header-elevated { border-left-color: #CA8A04; }
    .adms-header-normal   { border-left-color: #475569; }

    .adms-header-left {
        flex: 1 1 360px;
        display: flex;
        flex-direction: column;
        gap: 0.2rem;
        min-width: 0;
    }

    .adms-title {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 1.15rem;
        font-weight: 600;
        letter-spacing: 0.05em;
        line-height: 1.2;
        color: #F1F5F9;
        margin: 0;
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
    }

    .adms-subtitle {
        font-size: 0.78rem;
        line-height: 1.25;
        color: #8B949E;
        margin: 0;
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
    }

    .adms-status-group {
        display: flex;
        align-items: center;
        justify-content: flex-end;
        gap: 0.5rem;
        flex-shrink: 0;
        flex-wrap: nowrap;
    }

    .adms-pill {
        display: inline-flex;
        align-items: center;
        white-space: nowrap;
        padding: 0.3rem 0.68rem;
        border-radius: 6px;
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.74rem;
        font-weight: 600;
        letter-spacing: 0.04em;
        border: 1px solid #222B36;
        background-color: #171E29;
        color: #C9D1D9;
        font-variant-numeric: tabular-nums;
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
        border: 1px solid #222B36;
        background-color: #171E29;
        color: #C9D1D9;
        font-variant-numeric: tabular-nums;
    }

    .adms-pill-normal   { border-color: #334155; color: #94A3B8; }
    .adms-pill-watch    { border-color: #CA8A04; background-color: rgba(202, 138, 4, 0.14); color: #FDE047; }
    .adms-pill-high     { border-color: #EA580C; background-color: rgba(234, 88, 12, 0.16); color: #FDBA74; }
    .adms-pill-critical { border-color: #DC2626; background-color: rgba(220, 38, 38, 0.20); color: #FCA5A5; }

    .adms-kpi-grid {
        display: grid;
        grid-template-columns: repeat(auto-fit, minmax(175px, 1fr));
        gap: 0.75rem;
        width: 100%;
    }

    .adms-kpi-card {
        background-color: #11161F;
        border: 1px solid #222B36;
        border-top: 2px solid #222B36;
        border-radius: 6px;
        padding: 0.85rem 1rem;
        display: flex;
        flex-direction: column;
        justify-content: space-between;
        gap: 0.35rem;
        box-sizing: border-box;
        transition: border-color 0.15s ease;
    }

    .adms-kpi-card:hover { border-color: #334155; }
    .adms-kpi-card-critical { border-top: 2px solid #DC2626; background-color: rgba(220, 38, 38, 0.05); }
    .adms-kpi-card-high     { border-top-color: #EA580C; }
    .adms-kpi-card-watch    { border-top-color: #CA8A04; }
    .adms-kpi-card-accent   { border-top-color: #38BDF8; }
    .adms-kpi-card-normal   { border-top-color: #334155; }

    .adms-kpi-label {
        font-family: 'IBM Plex Sans', sans-serif;
        font-size: 0.7rem;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: #8B949E;
        line-height: 1.25;
        white-space: nowrap;
    }

    .adms-kpi-value {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 1.6rem;
        font-weight: 600;
        color: #F1F5F9;
        line-height: 1.15;
        font-variant-numeric: tabular-nums;
    }

    .adms-kpi-footer { display: flex; flex-direction: column; gap: 0.3rem; margin-top: 0.1rem; }

    .adms-kpi-sub {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.71rem;
        color: #94A3B8;
        font-variant-numeric: tabular-nums;
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
    }

    .adms-kpi-sub-crit   { color: #FCA5A5; }
    .adms-kpi-sub-high   { color: #FDBA74; }
    .adms-kpi-sub-watch  { color: #FDE047; }
    .adms-kpi-sub-accent { color: #7DD3FC; }

    .adms-micro-track { width: 100%; height: 3px; background-color: #171E29; border-radius: 2px; overflow: hidden; }
    .adms-micro-fill  { height: 100%; border-radius: 2px; }

    .adms-panel-hdr {
        display: flex;
        justify-content: space-between;
        align-items: center;
        gap: 0.75rem;
        padding-bottom: 0.45rem;
        margin: 0.05rem 0 0.65rem 0;
        border-bottom: 1px solid #222B36;
    }

    .adms-panel-title {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.76rem;
        font-weight: 700;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: #E6EDF3;
    }

    .adms-panel-meta {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.70rem;
        color: #8B949E;
        letter-spacing: 0.03em;
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
        max-width: 72%;
    }

    .adms-panel-meta-critical { color: #FCA5A5; }
    .adms-panel-meta-watch    { color: #FDE047; }
    .adms-panel-meta-ok       { color: #BAE6FD; }

    .adms-section-hdr {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.74rem;
        font-weight: 700;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: #94A3B8;
        padding-bottom: 0.35rem;
        border-bottom: 1px solid #222B36;
        margin: 0.1rem 0 0.55rem 0;
    }

    .adms-faceplate-grid {
        display: grid;
        grid-template-columns: repeat(3, minmax(0, 1fr));
        gap: 0.65rem;
        margin-top: 0.25rem;
    }

    .adms-fp-cell {
        background: #171E29;
        border: 1px solid #222B36;
        border-radius: 6px;
        padding: 0.6rem 0.8rem;
        transition: border-color 0.15s ease;
    }

    .adms-fp-cell:hover { border-color: #334155; }

    .adms-fp-lbl {
        font-size: 0.68rem;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: #8B949E;
        margin-bottom: 0.22rem;
    }

    .adms-fp-val {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.94rem;
        font-weight: 600;
        color: #F1F5F9;
        font-variant-numeric: tabular-nums;
    }

    .adms-directive {
        background: #171E29;
        border: 1px solid #222B36;
        border-left: 3px solid #64748B;
        border-radius: 6px;
        padding: 0.75rem 0.9rem;
        font-size: 0.85rem;
        color: #E6EDF3;
        line-height: 1.48;
    }

    .adms-directive-critical { border-left-color: #DC2626; background: rgba(220, 38, 38, 0.08); }
    .adms-directive-high     { border-left-color: #EA580C; background: rgba(234, 88, 12, 0.08); }
    .adms-directive-watch    { border-left-color: #CA8A04; background: rgba(202, 138, 4, 0.07); }

    .adms-feedback {
        padding: 0.6rem 0.85rem;
        border-radius: 6px;
        border: 1px solid #222B36;
        border-left: 3px solid #38BDF8;
        background-color: #171E29;
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.76rem;
        color: #E6EDF3;
        margin-bottom: 0.65rem;
    }

    .adms-feedback-critical { border-left-color: #DC2626; color: #FCA5A5; }
    .adms-feedback-watch    { border-left-color: #CA8A04; color: #FDE047; }
    .adms-feedback-ok       { border-left-color: #38BDF8; color: #BAE6FD; }

    .adms-ext-bar {
        width: 100%;
        box-sizing: border-box;
        background-color: #11161F;
        border: 1px solid #222B36;
        border-radius: 6px;
        padding: 0.65rem 1rem;
        margin-bottom: 0.75rem;
    }

    .adms-ext-bar-hdr {
        display: flex;
        justify-content: space-between;
        align-items: center;
        gap: 0.75rem;
        padding-bottom: 0.45rem;
        margin-bottom: 0.55rem;
        border-bottom: 1px solid #222B36;
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.71rem;
    }

    .adms-ext-tag  { color: #38BDF8; font-weight: 700; letter-spacing: 0.07em; }
    .adms-ext-topo { color: #8B949E; letter-spacing: 0.04em; }

    .adms-ext-grid {
        display: grid;
        grid-template-columns: repeat(auto-fit, minmax(135px, 1fr));
        gap: 0.55rem;
    }

    .adms-ext-cell {
        background-color: #171E29;
        border: 1px solid #222B36;
        border-radius: 6px;
        padding: 0.6rem 0.75rem;
        min-height: 68px;
        box-sizing: border-box;
        display: flex;
        flex-direction: column;
        justify-content: space-between;
    }

    .adms-ext-lbl {
        font-family: 'IBM Plex Sans', sans-serif;
        font-size: 0.64rem;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: #8B949E;
        white-space: nowrap;
    }

    .adms-ext-val {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.98rem;
        font-weight: 600;
        color: #F1F5F9;
        font-variant-numeric: tabular-nums;
        white-space: nowrap;
        line-height: 1.15;
    }

    .adms-ext-unit {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.78rem;
        font-weight: 500;
        color: #8B949E;
        margin-left: 0.22rem;
    }

    .adms-ext-val-live   { color: #10B981; }
    .adms-ext-val-cached { color: #CA8A04; }
    .adms-ext-val-warn   { color: #EA580C; }

    .adms-ext-sub {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.65rem;
        color: #8B949E;
        margin-top: 0.18rem;
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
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
        background: linear-gradient(90deg, rgba(16, 185, 129, 0.05) 0%, #11161F 38%);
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
        padding: 0.55rem 0.85rem;
        background-color: #171E29;
        border: 1px solid #222B36;
        border-left: 3px solid #38BDF8;
        border-radius: 6px;
        margin-top: 0.6rem;
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.74rem;
        color: #C9D1D9;
    }

    .adms-lineage-path {
        color: #E6EDF3;
        font-weight: 600;
    }

    .adms-lineage-wx {
        color: #7DD3FC;
    }

    .st-key-btn_sync_live_feeds button,
    .st-key-btn_sidebar_sync_live button {
        border: 1px solid rgba(16, 185, 129, 0.65) !important;
        background-color: rgba(16, 185, 129, 0.12) !important;
        color: #A7F3D0 !important;
    }

    .st-key-btn_sync_live_feeds button:hover:not(:disabled),
    .st-key-btn_sidebar_sync_live button:hover:not(:disabled) {
        border-color: #10B981 !important;
        background-color: rgba(16, 185, 129, 0.24) !important;
        color: #ECFDF5 !important;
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


def ensure_utc(ts: Any) -> datetime | None:
    if not isinstance(ts, datetime):
        return None
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def apply_isa101_chart_layout(
    fig: Any,
    *,
    xaxis_title: str = "Timestamp (UTC)",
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
