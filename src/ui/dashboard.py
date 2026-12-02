"""Streamlit ADMS / SCADA Control Room Dashboard for Grid Risk Engine.

Follows ISA-101 High-Performance HMI and ISA-18.2 Alarm Management principles
with zero emojis, industrial typography (IBM Plex Sans / IBM Plex Mono), and
four-level hierarchical navigation (L1-L4).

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
_PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from scripts.run_pipeline import run_end_to_end_pipeline
from scripts.run_realtime import (
    ensure_realtime_bootstrap,
    get_control_state,
    run_realtime_cycle,
    set_control_state,
)
from scripts.seed_topology import (
    generate_hierarchical_topology,
    generate_oncall_contacts,
    seed_oncall_contacts,
    seed_topology,
)
from src.alerts.incident_manager import (
    ACTIVE_INCIDENT_STATUSES,
    acknowledge_incident,
    escalate_incident,
    mark_fix_applied,
)
from src.alerts.notifiers import NtfyNotifier
from src.alerts.verifier import verify_active_incidents
from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.connection import (
    check_connection,
    get_database,
    get_external_feeds_collection,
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
_TIER_TO_LEVEL: dict[str, str] = {
    "CRITICAL": "CRITICAL",
    "HIGH": "HIGH",
    "MODERATE": "WATCH",
    "LOW": "NORMAL",
}

PLOTLY_CONFIG: dict[str, Any] = {
    "displaylogo": False,
    "displayModeBar": "hover",
}

# Generous chart margins; chart titles are rendered via Streamlit headers above figures
CHART_MARGIN: dict[str, int] = {"t": 34, "l": 50, "r": 24, "b": 42}

_ISA101_SCADA_CSS = """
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
        padding: 2.75rem 1.75rem 2rem 1.75rem !important;
        margin-top: 0 !important;
    }

    section[data-testid="stSidebar"] {
        min-width: 260px !important;
        max-width: 290px !important;
        background-color: #11161F;
        border-right: 1px solid #222B36;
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

    code, pre, .scada-mono,
    [data-testid="stMetricValue"],
    [data-testid="stMetricDelta"] {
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

    /* Uniform 6px radius & Tier-3 nested control surfaces */
    [data-baseweb="select"] > div,
    [data-baseweb="input"] > div,
    [data-baseweb="base-input"] {
        background-color: #171E29 !important;
        border-color: #222B36 !important;
        border-radius: 6px !important;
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
        border-radius: 6px !important;
        border: 1px solid #26303D !important;
        background-color: #171E29 !important;
        color: #E6EDF3 !important;
        padding: 0.44rem 0.7rem !important;
        transition: border-color 0.15s ease, background-color 0.15s ease;
    }

    .stButton > button:hover:not(:disabled) {
        border-color: #334155 !important;
        background-color: #1E2736 !important;
    }

    /* Dispatch Action Hierarchy */
    .st-key-btn_dispatch_fault button {
        border: 1px solid rgba(220, 38, 38, 0.72) !important;
        background-color: rgba(220, 38, 38, 0.12) !important;
        color: #FCA5A5 !important;
    }

    .st-key-btn_dispatch_fault button:hover:not(:disabled) {
        border-color: #DC2626 !important;
        background-color: rgba(220, 38, 38, 0.24) !important;
        color: #FEE2E2 !important;
    }

    .st-key-btn_dispatch_mitigate button {
        border: 1px solid rgba(56, 189, 248, 0.65) !important;
        background-color: rgba(56, 189, 248, 0.11) !important;
        color: #BAE6FD !important;
    }

    .st-key-btn_dispatch_mitigate button:hover:not(:disabled) {
        border-color: #38BDF8 !important;
        background-color: rgba(56, 189, 248, 0.22) !important;
        color: #E0F2FE !important;
    }

    .st-key-btn_dispatch_baseline button,
    .st-key-btn_dispatch_verifier button {
        border: 1px solid #26303D !important;
        background-color: #171E29 !important;
        color: #CBD5E1 !important;
    }

    .st-key-btn_dispatch_baseline button:hover:not(:disabled),
    .st-key-btn_dispatch_verifier button:hover:not(:disabled) {
        border-color: #334155 !important;
        background-color: #1E293B !important;
        color: #F1F5F9 !important;
    }

    .st-key-btn_l3_escalate button {
        border: 1px solid rgba(220, 38, 38, 0.65) !important;
        background-color: rgba(220, 38, 38, 0.10) !important;
        color: #FCA5A5 !important;
    }

    .st-key-btn_l3_ack button,
    .st-key-btn_l3_ntfy button {
        border: 1px solid rgba(56, 189, 248, 0.65) !important;
        background-color: rgba(56, 189, 248, 0.12) !important;
        color: #E0F2FE !important;
    }

    /* Top Command Header Bar */
    .adms-header {
        display: flex;
        justify-content: space-between;
        align-items: center;
        flex-wrap: wrap;
        gap: 1rem;
        padding: 1rem 1.25rem;
        width: 100%;
        box-sizing: border-box;
        background-color: #11161F;
        border: 1px solid #222B36;
        border-left: 3px solid #475569;
        border-radius: 6px;
        margin: 0;
    }

    .adms-header-critical {
        border-left-color: #DC2626;
    }

    .adms-header-elevated {
        border-left-color: #CA8A04;
    }

    .adms-header-normal {
        border-left-color: #475569;
    }

    .adms-header-left {
        display: flex;
        flex-direction: column;
        gap: 0.22rem;
        min-width: 0;
    }

    .adms-title {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 1.25rem;
        font-weight: 600;
        letter-spacing: 0.06em;
        line-height: 1.2;
        color: #F1F5F9;
        margin: 0;
    }

    .adms-subtitle {
        font-size: 0.82rem;
        line-height: 1.3;
        color: #8B949E;
        margin: 0;
    }

    .adms-status-group {
        display: flex;
        align-items: center;
        gap: 0.5rem;
        flex-wrap: wrap;
    }

    .adms-pill {
        display: inline-flex;
        align-items: center;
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

    .adms-pill-normal {
        border-color: #334155;
        background-color: #171E29;
        color: #94A3B8;
    }

    .adms-pill-watch {
        border-color: #CA8A04;
        background-color: rgba(202, 138, 4, 0.14);
        color: #FDE047;
    }

    .adms-pill-high {
        border-color: #EA580C;
        background-color: rgba(234, 88, 12, 0.16);
        color: #FDBA74;
    }

    .adms-pill-critical {
        border-color: #DC2626;
        background-color: rgba(220, 38, 38, 0.20);
        color: #FCA5A5;
    }

    /* Custom Structured KPI Grid (L1, L3, L4) */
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

    .adms-kpi-card:hover {
        border-color: #334155;
    }

    .adms-kpi-card-critical { border-top-color: #DC2626; }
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
    }

    .adms-kpi-value {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 1.6rem;
        font-weight: 600;
        color: #F1F5F9;
        line-height: 1.15;
        font-variant-numeric: tabular-nums;
    }

    .adms-kpi-footer {
        display: flex;
        flex-direction: column;
        gap: 0.3rem;
        margin-top: 0.1rem;
    }

    .adms-kpi-sub {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.71rem;
        color: #94A3B8;
        font-variant-numeric: tabular-nums;
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
    }

    .adms-kpi-sub-crit { color: #FCA5A5; }
    .adms-kpi-sub-high { color: #FDBA74; }
    .adms-kpi-sub-watch { color: #FDE047; }
    .adms-kpi-sub-accent { color: #7DD3FC; }

    .adms-micro-track {
        width: 100%;
        height: 3px;
        background-color: #171E29;
        border-radius: 2px;
        overflow: hidden;
    }

    .adms-micro-fill {
        height: 100%;
        border-radius: 2px;
    }

    /* Consistent Panel Title Bar (left uppercase label + right unit/window meta) */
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
    }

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

    /* L2 2-Row Equipment Faceplate Specification Strip */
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

    .adms-fp-cell:hover {
        border-color: #334155;
    }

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

    .adms-directive-critical {
        border-left-color: #DC2626;
        background: rgba(220, 38, 38, 0.08);
    }

    .adms-directive-high {
        border-left-color: #EA580C;
        background: rgba(234, 88, 12, 0.08);
    }

    .adms-directive-watch {
        border-left-color: #CA8A04;
        background: rgba(202, 138, 4, 0.07);
    }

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

    /* External Telemetry Provenance Bar (L1 ISA-101 Zero-Emoji) */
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

    .adms-ext-tag {
        color: #38BDF8;
        font-weight: 700;
        letter-spacing: 0.07em;
    }

    .adms-ext-topo {
        color: #8B949E;
        letter-spacing: 0.04em;
    }

    .adms-ext-grid {
        display: grid;
        grid-template-columns: repeat(auto-fit, minmax(140px, 1fr));
        gap: 0.55rem;
    }

    .adms-ext-cell {
        background-color: #171E29;
        border: 1px solid #222B36;
        border-radius: 6px;
        padding: 0.45rem 0.65rem;
    }

    .adms-ext-lbl {
        font-family: 'IBM Plex Sans', sans-serif;
        font-size: 0.64rem;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: #8B949E;
        margin-bottom: 0.16rem;
    }

    .adms-ext-val {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 0.96rem;
        font-weight: 600;
        color: #F1F5F9;
        font-variant-numeric: tabular-nums;
    }

    .adms-ext-val-live { color: #38BDF8; }
    .adms-ext-val-cached { color: #CA8A04; }
    .adms-ext-val-warn { color: #EA580C; }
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


def _human_bytes(value: float | int | None) -> str:
    """Format byte count into human-readable KiB/MiB/GiB."""
    if value is None:
        return "n/a"
    size = float(value)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(size) < 1024.0 or unit == "TiB":
            return f"{size:,.1f} {unit}" if unit != "B" else f"{int(size):,} B"
        size /= 1024.0
    return f"{size:,.1f} TiB"


def _ensure_utc(ts: Any) -> datetime | None:
    if not isinstance(ts, datetime):
        return None
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def is_mongodb_uri_configured(settings: GridSettings) -> bool:
    """Return True when MONGODB_URI (or GRID_MONGO_URI) is explicitly configured in env/.env."""
    return bool(settings.mongodb_uri is not None and settings.mongodb_uri.get_secret_value().strip())


def can_trigger_live_actions(source_mode: str, live_reachable: bool) -> bool:
    """Enable dispatch controls whenever Demo Mode or a live MongoDB connection is active."""
    return source_mode == "In-Memory Demo" or bool(live_reachable)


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
    seed_oncall_contacts(db, generate_oncall_contacts(assets, cfg, as_of=end_time), cfg)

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


def reset_demo_state(
    db: Any,
    settings: GridSettings,
    *,
    fault_profile: FaultProfile = "normal",
    duration_minutes: int = 30,
    seed: int = 42,
    updated_by: str = "control-room",
) -> dict[str, Any]:
    """Clear stale incidents & snapshots, refresh Bengaluru topology, and run a clean baseline."""
    initialize_collections(db, settings)
    inc_deleted = get_incidents_collection(db, settings).delete_many({}).deleted_count
    snap_deleted = get_risk_snapshots_collection(db, settings).delete_many({}).deleted_count

    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    assets = generate_hierarchical_topology(seed=seed, as_of=now)
    seed_topology(db, assets, settings)
    seed_oncall_contacts(db, generate_oncall_contacts(assets, settings, as_of=now), settings)
    set_control_state(
        db,
        scenario_mode="normal",
        target_feeder_id=None,
        updated_by=updated_by,
        settings=settings,
    )

    readings = generate_telemetry_readings(
        assets=assets,
        duration_minutes=duration_minutes,
        interval_seconds=60,
        end_time=now,
        fault_profile=fault_profile,
        nominal_frequency_hz=settings.nominal_frequency_hz,
        seed=seed,
    )
    ingest_res = ingest_telemetry_batches(db, readings, batch_size=1000, settings=settings)
    risk_res = run_risk_pipeline(
        db=db,
        window_minutes=duration_minutes,
        as_of=now,
        rolling_window_minutes=min(15, max(5, duration_minutes // 2)),
        mode="auto",
        settings=settings,
    )
    return {
        "ok": True,
        "incidents_cleared": int(inc_deleted),
        "snapshots_cleared": int(snap_deleted),
        "assets_refreshed": len(assets),
        "telemetry_inserted": int(ingest_res.get("inserted_docs", 0)),
        "risk_level_counts": risk_res.get("risk_level_counts", {}),
    }


def send_test_ntfy_alert(
    settings: GridSettings,
    *,
    topic: str | None = None,
    live_push: bool | None = None,
) -> dict[str, Any]:
    """Dispatch a synthetic test push notification via NtfyNotifier to verify phone delivery."""
    use_live = settings.ntfy_enabled if live_push is None else bool(live_push)
    notifier = NtfyNotifier(settings=settings, dry_run=not use_live, timeout_seconds=8.0)
    target_topic = (topic or settings.ntfy_tier1_topic).strip()
    now_iso = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
    test_incident = {
        "incident_id": f"INC-TEST-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}",
        "asset_id": "TX-IND-01-0101-01",
        "asset_name": "Peenya Industrial 1600kVA Transformer #1",
        "substation_id": "SUB-IND-01",
        "feeder_id": "FDR11-IND-01-01-01",
        "zone_type": "industrial",
        "risk_level": "HIGH",
        "risk_score": 76.4,
        "status": "OPEN",
        "escalation_level": 1,
        "triggered_reasons": [f"ADMS Control Room push verification test at {now_iso}"],
        "recommended_action": "No field action needed; confirms ntfy phone alert delivery.",
    }
    test_contact = {
        "contact_id": "ONCALL-TEST-T1",
        "tier": 1,
        "name": "ADMS Verification",
        "ntfy_topic": target_topic,
        "email": settings.oncall_tier1_email,
    }
    return notifier.send(
        test_incident,
        test_contact,
        event_type="open",
        reason="Test notification triggered from ADMS Control Room L3 panel.",
    )


def get_live_collection_stats(db: Any, settings: GridSettings) -> dict[str, Any]:
    """Collect live MongoDB collStats, dbStats, index counts, and Change Stream capability."""
    managed = [
        ("grid_telemetry", settings.telemetry_collection, True),
        ("risk_snapshots", settings.risk_collection, False),
        ("grid_topology", settings.topology_collection, False),
        ("grid_incidents", settings.incidents_collection, False),
        ("oncall_contacts", settings.oncall_collection, False),
    ]
    existing = set(db.list_collection_names())
    rows: list[dict[str, Any]] = []
    telemetry_stats: dict[str, Any] = {}
    total_active_indexes = 0

    for label, coll_name, is_ts in managed:
        if coll_name not in existing:
            entry = {
                "collection": coll_name,
                "kind": "Time Series" if is_ts else "Standard",
                "documents": 0,
                "logical_size_bytes": 0,
                "storage_size_bytes": 0,
                "index_size_bytes": 0,
                "index_count": 0,
                "compression_ratio": None,
                "bytes_per_doc": None,
                "bucket_count": None,
                "live_collstats": False,
            }
            rows.append(entry)
            if label == "grid_telemetry":
                telemetry_stats = entry
            continue

        coll = db[coll_name]
        doc_count = int(coll.count_documents({}))
        logical_bytes: int | None = None
        storage_bytes: int | None = None
        index_bytes: int | None = None
        bucket_count: int | None = None
        idx_count = 0
        live_ok = False

        try:
            idx_count = len(list(coll.list_indexes()))
        except Exception:
            idx_count = 0

        try:
            raw = db.command("collStats", coll_name)
            live_ok = True
            logical_bytes = int(raw.get("size", 0))
            storage_bytes = int(raw.get("storageSize", 0))
            index_bytes = int(raw.get("totalIndexSize", 0))
            if raw.get("nindexes") is not None:
                idx_count = int(raw["nindexes"])
            ts_info = raw.get("timeseries")
            if isinstance(ts_info, dict) and ts_info.get("bucketCount") is not None:
                bucket_count = int(ts_info["bucketCount"])
        except Exception:
            sample_docs = list(coll.find({}, {"_id": 0}).limit(50))
            if sample_docs and doc_count > 0:
                avg_doc_bytes = (
                    sum(len(json.dumps(d, default=str).encode("utf-8")) for d in sample_docs)
                    / len(sample_docs)
                )
                logical_bytes = int(avg_doc_bytes * doc_count)
                storage_bytes = int(logical_bytes * (0.28 if is_ts else 0.65))
                index_bytes = int(logical_bytes * 0.12)
            else:
                logical_bytes = 0
                storage_bytes = 0
                index_bytes = 0

        total_active_indexes += idx_count
        ratio = (
            round(logical_bytes / storage_bytes, 2)
            if logical_bytes and storage_bytes and storage_bytes > 0
            else None
        )
        bytes_per_doc = (
            round(storage_bytes / doc_count, 2)
            if storage_bytes is not None and doc_count > 0
            else None
        )
        entry = {
            "collection": coll_name,
            "kind": "Time Series" if is_ts else "Standard",
            "documents": doc_count,
            "logical_size_bytes": logical_bytes,
            "storage_size_bytes": storage_bytes,
            "index_size_bytes": index_bytes,
            "index_count": idx_count,
            "compression_ratio": ratio,
            "bytes_per_doc": bytes_per_doc,
            "bucket_count": bucket_count,
            "live_collstats": live_ok,
        }
        rows.append(entry)
        if label == "grid_telemetry":
            telemetry_stats = entry

    db_stats: dict[str, Any] = {"available": False}
    try:
        raw_db = db.command("dbStats")
        db_stats = {
            "available": True,
            "collections": int(raw_db.get("collections", 0)),
            "data_size_bytes": int(raw_db.get("dataSize", 0)),
            "storage_size_bytes": int(raw_db.get("storageSize", 0)),
            "index_size_bytes": int(raw_db.get("indexSize", 0)),
        }
    except Exception:
        pass

    change_stream_status = "UNAVAILABLE (IN-MEMORY)"
    try:
        hello = db.command("hello")
        if hello.get("setName"):
            change_stream_status = f"NATIVE CHANGE STREAMS ({hello['setName']})"
        else:
            change_stream_status = "POLL FALLBACK (STANDALONE)"
    except Exception:
        pass

    return {
        "telemetry": telemetry_stats,
        "collections": rows,
        "total_active_indexes": total_active_indexes,
        "db_stats": db_stats,
        "change_stream_status": change_stream_status,
        "is_live_collstats": any(r["live_collstats"] for r in rows),
    }


def load_benchmark_report_markdown(report_path: Path | None = None) -> str | None:
    """Load canonical Markdown benchmark report if present."""
    path = report_path or (_PROJECT_ROOT / "reports" / "benchmark_report.md")
    if not path.exists():
        return None
    return path.read_text(encoding="utf-8")


def load_benchmark_report_json(report_path: Path | None = None) -> dict[str, Any] | None:
    """Load canonical JSON benchmark report if present."""
    path = report_path or (_PROJECT_ROOT / "reports" / "benchmark_report.json")
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


def load_external_provenance(db: Any, settings: GridSettings) -> dict[str, Any]:
    """Read live/cached KPTCL SLDC, Open-Meteo weather, and OSM topology provenance from MongoDB."""
    existing = set(db.list_collection_names())
    kptcl_doc: dict[str, Any] | None = None
    weather_doc: dict[str, Any] | None = None
    legacy_sldc: dict[str, Any] | None = None
    legacy_weather: dict[str, Any] | None = None

    if settings.external_feeds_collection in existing:
        ext_coll = get_external_feeds_collection(db, settings)
        kptcl_doc = ext_coll.find_one({"source": "kptcl_sldc"}, {"_id": 0}, sort=[("timestamp", -1)])
        weather_doc = ext_coll.find_one({"source": "open_meteo"}, {"_id": 0}, sort=[("timestamp", -1)])
        if kptcl_doc is None:
            legacy_sldc = ext_coll.find_one({"feed_id": "kptcl_sldc_latest"}, {"_id": 0})
        if weather_doc is None:
            legacy_weather = ext_coll.find_one({"feed_id": "open_meteo_weather"}, {"_id": 0})

    latest_tel: dict[str, Any] | None = None
    if settings.telemetry_collection in existing:
        latest_tel = get_telemetry_collection(db, settings).find_one(
            {},
            {
                "_id": 0,
                "external_context": 1,
                "bescom_mw": 1,
                "karnataka_demand_mw": 1,
                "grid_freq_hz": 1,
                "frequency_hz": 1,
                "ambient_temp_c": 1,
                "ambient_source": 1,
                "sldc_source": 1,
                "data_origin": 1,
            },
            sort=[("timestamp", -1)],
        )

    state_demand_mw: float | None = None
    bescom_mw: float | None = None
    grid_freq_hz: float | None = None
    ncep_renewables_mw: float | None = None
    ui_deviation_mw: float | None = None
    avg_ambient_c: float | None = None
    ambient_source = "OPEN-METEO"
    feed_status = "CACHED"
    data_origin = "LIVE_KPTCL_HYBRID"

    if kptcl_doc and isinstance(kptcl_doc.get("payload"), dict):
        p = kptcl_doc["payload"]
        state_demand_mw = float(p["state_demand_mw"]) if p.get("state_demand_mw") is not None else None
        bescom_mw = float(p["bescom_mw"]) if p.get("bescom_mw") is not None else None
        grid_freq_hz = float(p["grid_freq_hz"]) if p.get("grid_freq_hz") is not None else None
        ncep_renewables_mw = float(p["ncep_renewables_mw"]) if p.get("ncep_renewables_mw") is not None else None
        ui_deviation_mw = float(p["ui_deviation_mw"]) if p.get("ui_deviation_mw") is not None else None
        feed_status = "LIVE" if str(kptcl_doc.get("status", "")).upper() == "LIVE" else "CACHED"
    elif legacy_sldc:
        state_demand_mw = (
            float(legacy_sldc["karnataka_demand_mw"])
            if legacy_sldc.get("karnataka_demand_mw") is not None
            else None
        )
        bescom_mw = float(legacy_sldc["bescom_mw"]) if legacy_sldc.get("bescom_mw") is not None else None
        grid_freq_hz = float(legacy_sldc["grid_freq_hz"]) if legacy_sldc.get("grid_freq_hz") is not None else None
        feed_status = "LIVE" if "live" in str(legacy_sldc.get("source", "")).lower() else "CACHED"

    if weather_doc and isinstance(weather_doc.get("payload"), dict):
        wp = weather_doc["payload"]
        avg_ambient_c = float(wp["avg_ambient_c"]) if wp.get("avg_ambient_c") is not None else None
        ambient_source = "OPEN-METEO"
        if str(weather_doc.get("status", "")).upper() == "LIVE" and feed_status != "LIVE":
            feed_status = "LIVE"
    elif legacy_weather:
        avg_ambient_c = (
            float(legacy_weather["avg_ambient_c"])
            if legacy_weather.get("avg_ambient_c") is not None
            else None
        )
        ambient_source = "OPEN-METEO"

    if latest_tel:
        ext_ctx = latest_tel.get("external_context") if isinstance(latest_tel.get("external_context"), dict) else {}
        if state_demand_mw is None:
            raw_sd = ext_ctx.get("state_demand_mw", latest_tel.get("karnataka_demand_mw"))
            if raw_sd is not None:
                state_demand_mw = float(raw_sd)
        if bescom_mw is None:
            raw_b = ext_ctx.get("bescom_mw", latest_tel.get("bescom_mw"))
            if raw_b is not None:
                bescom_mw = float(raw_b)
        if grid_freq_hz is None:
            raw_f = ext_ctx.get("grid_freq_hz") or latest_tel.get("grid_freq_hz") or latest_tel.get("frequency_hz")
            if raw_f is not None:
                grid_freq_hz = float(raw_f)
        if ncep_renewables_mw is None and ext_ctx.get("ncep_renewables_mw") is not None:
            ncep_renewables_mw = float(ext_ctx["ncep_renewables_mw"])
        if ui_deviation_mw is None and ext_ctx.get("ui_deviation_mw") is not None:
            ui_deviation_mw = float(ext_ctx["ui_deviation_mw"])
        if avg_ambient_c is None:
            raw_a = ext_ctx.get("ambient_temp_c", latest_tel.get("ambient_temp_c"))
            if raw_a is not None:
                avg_ambient_c = float(raw_a)
        if latest_tel.get("ambient_source"):
            ambient_source = "OPEN-METEO" if "open-meteo" in str(latest_tel["ambient_source"]).lower() else "FALLBACK"
        if latest_tel.get("data_origin"):
            data_origin = str(latest_tel["data_origin"])
        if ext_ctx.get("feed_status") == "LIVE":
            feed_status = "LIVE"

    topology_source_label = "OSM BENGALURU (KPTCL/BESCOM)"
    if settings.topology_collection in existing:
        topo_coll = get_topology_collection(db, settings)
        osm_cnt = topo_coll.count_documents({"topology_source": {"$regex": "^osm"}})
        if osm_cnt == 0:
            topology_source_label = "BENGALURU GRID MODEL (KPTCL/BESCOM)"

    return {
        "state_demand_mw": round(state_demand_mw, 1) if state_demand_mw is not None else None,
        "bescom_mw": round(bescom_mw, 1) if bescom_mw is not None else None,
        "grid_freq_hz": round(grid_freq_hz, 2) if grid_freq_hz is not None else 50.0,
        "ncep_renewables_mw": round(ncep_renewables_mw, 1) if ncep_renewables_mw is not None else None,
        "ui_deviation_mw": round(ui_deviation_mw, 1) if ui_deviation_mw is not None else None,
        "avg_ambient_c": round(avg_ambient_c, 1) if avg_ambient_c is not None else None,
        "ambient_source": ambient_source,
        "feed_status": feed_status,
        "topology_source_label": topology_source_label,
        "data_origin": data_origin,
    }


def _render_external_telemetry_strip(provenance: dict[str, Any]) -> None:
    """Render compact zero-emoji ISA-101 LIVE EXTERNAL TELEMETRY // KPTCL SLDC + OPEN-METEO bar."""
    import html
    import streamlit as st

    sd_txt = f"{provenance['state_demand_mw']:,.0f}" if provenance.get("state_demand_mw") is not None else "N/A"
    bescom_txt = f"{provenance['bescom_mw']:,.0f}" if provenance.get("bescom_mw") is not None else "N/A"
    freq_val = provenance.get("grid_freq_hz")
    freq_txt = f"{freq_val:.2f}" if freq_val is not None else "50.00"
    ncep_txt = (
        f"{provenance['ncep_renewables_mw']:,.0f}"
        if provenance.get("ncep_renewables_mw") is not None
        else "N/A"
    )
    ui_val = provenance.get("ui_deviation_mw")
    ui_txt = f"{ui_val:+,.1f}" if ui_val is not None else "0.0"
    amb_txt = (
        f"{provenance['avg_ambient_c']:.1f}"
        if provenance.get("avg_ambient_c") is not None
        else "N/A"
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
                    <div class="adms-ext-lbl">STATE DEMAND (MW)</div>
                    <div class="adms-ext-val">{html.escape(sd_txt)}</div>
                </div>
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">BESCOM LOAD (MW)</div>
                    <div class="adms-ext-val">{html.escape(bescom_txt)}</div>
                </div>
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">GRID FREQ (Hz)</div>
                    <div class="adms-ext-val {freq_cls}">{html.escape(freq_txt)}</div>
                </div>
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">RENEWABLES / NCEP (MW)</div>
                    <div class="adms-ext-val">{html.escape(ncep_txt)}</div>
                </div>
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">UI DEVIATION (MW)</div>
                    <div class="adms-ext-val {ui_cls}">{html.escape(ui_txt)}</div>
                </div>
                <div class="adms-ext-cell">
                    <div class="adms-ext-lbl">BENGALURU AMBIENT (C)</div>
                    <div class="adms-ext-val">{html.escape(amb_txt)}</div>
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
                    f"(P1 CRITICAL={risk_report['risk_level_counts'].get('CRITICAL', 0)}, "
                    f"P2 HIGH={risk_report['risk_level_counts'].get('HIGH', 0)})."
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
                f"[P1 CRITICAL={risk_report['risk_level_counts'].get('CRITICAL', 0)}, "
                f"P2 HIGH={risk_report['risk_level_counts'].get('HIGH', 0)}, "
                f"P3 WATCH={risk_report['risk_level_counts'].get('WATCH', 0)}]."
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
    factors = doc.get("factors") or {}

    risk_level = doc.get("risk_level") or _TIER_TO_LEVEL.get(str(doc.get("risk_tier", "LOW")), "NORMAL")
    risk_tier = doc.get("risk_tier") or (
        "CRITICAL"
        if risk_level == "CRITICAL"
        else "HIGH"
        if risk_level == "HIGH"
        else "MODERATE"
        if risk_level == "WATCH"
        else "LOW"
    )

    load_ratio = doc.get("load_utilization_ratio")
    if load_ratio is None:
        load_ratio = float(doc.get("max_utilization_pct", 0.0)) / 100.0
    max_util_pct = round(float(doc.get("max_utilization_pct", float(load_ratio) * 100.0)), 1)

    oil_temp = doc.get("max_oil_temp_c")
    if oil_temp is None and isinstance(metrics, dict):
        oil_temp = metrics.get("max_oil_temp_c")

    # Derive normalized 0-100 explainable sub-scores for L2 diagnostics breakdown
    load_subscore = round(
        min(100.0, max(0.0, float(factors.get("thermal_score", min(100.0, max_util_pct * 0.9))))),
        1,
    )
    thermal_stress = round(
        min(100.0, max(0.0, float(doc.get("thermal_stress_index", factors.get("temperature_score", 0.0))))),
        1,
    )
    pq_penalty = round(
        min(
            100.0,
            max(
                0.0,
                float(
                    doc.get(
                        "power_quality_penalty",
                        max(
                            float(factors.get("voltage_score", 0.0)),
                            float(factors.get("frequency_score", 0.0)),
                            float(factors.get("breaker_trip_score", 0.0)),
                        ),
                    )
                ),
            ),
        ),
        1,
    )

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
        "risk_badge": format_risk_badge(str(risk_level)),
        "risk_tier": str(risk_tier),
        "dominant_driver": str(doc.get("dominant_driver", "nominal")),
        "load_utilization_ratio": round(float(load_ratio), 4),
        "avg_utilization_pct": round(float(doc.get("avg_utilization_pct", 0.0)), 1),
        "max_utilization_pct": max_util_pct,
        "load_subscore": load_subscore,
        "thermal_stress_index": thermal_stress,
        "power_quality_penalty": pq_penalty,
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
        "operator": str(t.get("operator") or "BESCOM/KPTCL"),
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
        auto_ver = bool(inc_copy.get("auto_verified", False))
        inc_copy["auto_verified"] = auto_ver
        inc_copy["risk_badge"] = format_risk_badge(str(inc_copy["risk_level"]))
        inc_copy["status_badge"] = format_incident_badge(
            str(inc_copy.get("status", "OPEN")), auto_verified=auto_ver
        )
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
        inc_copy["tier_label"] = f"Tier {inc_copy['escalation_level']}"
        norm_cnt = int(inc_copy.get("consecutive_normal_windows", 0))
        inc_copy["consecutive_normal_windows"] = norm_cnt
        inc_copy["verification_progress"] = f"{norm_cnt}/{settings.verify_consecutive_windows} windows"
        normalized_incidents.append(inc_copy)

    return {
        "topology_df": pd.DataFrame(topology_docs),
        "risk_df": pd.DataFrame(latest_rows),
        "incidents_df": pd.DataFrame(normalized_incidents),
    }


def compute_kpis(risk_df: Any, incidents_df: Any) -> dict[str, Any]:
    """Compute top-level ADMS KPIs, strictly separating latest-window assets from open alarm queue."""
    total_assets = int(len(risk_df))
    if not incidents_df.empty and "status" in incidents_df.columns:
        status_col = incidents_df["status"]
        open_incidents = int(status_col.isin(list(ACTIVE_INCIDENT_STATUSES)).sum())
        escalated_incidents = int((status_col == "ESCALATED").sum())
        verifying_incidents = int((status_col == "VERIFYING").sum())
    else:
        open_incidents = 0
        escalated_incidents = 0
        verifying_incidents = 0

    if risk_df.empty:
        return {
            "total_assets": 0,
            "active_critical": 0,
            "active_high": 0,
            "active_watch": 0,
            "critical_high_assets": 0,
            "open_incidents": open_incidents,
            "escalated_incidents": escalated_incidents,
            "verifying_incidents": verifying_incidents,
            "active_total_alerts": open_incidents,
            "peak_feeder_load_pct": 0.0,
            "avg_oil_temp_c": None,
            "max_oil_temp_c": None,
            "mean_risk_score": 0.0,
            "max_risk_score": 0.0,
        }

    critical_cnt = int((risk_df["risk_level"] == "CRITICAL").sum())
    high_cnt = int((risk_df["risk_level"] == "HIGH").sum())
    watch_cnt = int((risk_df["risk_level"] == "WATCH").sum())
    peak_load = float(risk_df["max_utilization_pct"].max())
    oil_vals = risk_df["max_oil_temp_c"].dropna()
    avg_oil = float(oil_vals.mean()) if not oil_vals.empty else None
    max_oil = float(oil_vals.max()) if not oil_vals.empty else None
    mean_risk = float(risk_df["risk_score"].mean())
    max_risk = float(risk_df["risk_score"].max())

    return {
        "total_assets": total_assets,
        "active_critical": critical_cnt,
        "active_high": high_cnt,
        "active_watch": watch_cnt,
        "critical_high_assets": critical_cnt + high_cnt,
        "open_incidents": open_incidents,
        "escalated_incidents": escalated_incidents,
        "verifying_incidents": verifying_incidents,
        "active_total_alerts": open_incidents,
        "peak_feeder_load_pct": round(peak_load, 1),
        "avg_oil_temp_c": round(avg_oil, 1) if avg_oil is not None else None,
        "max_oil_temp_c": round(max_oil, 1) if max_oil is not None else None,
        "mean_risk_score": round(mean_risk, 1),
        "max_risk_score": round(max_risk, 1),
    }


def build_feeder_rollup_df(risk_df: Any) -> Any:
    """Aggregate asset risk snapshots to feeder level with worst priority, reasons, and actions."""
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
                "zone_type": str(worst["zone_type"]).title(),
                "assets": len(grp),
                "critical_assets": int((grp["risk_level"] == "CRITICAL").sum()),
                "high_assets": int((grp["risk_level"] == "HIGH").sum()),
                "risk_level": worst["risk_level"],
                "risk_badge": format_risk_badge(str(worst["risk_level"])),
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
    lookback_minutes: int = 90,
    limit: int = 1500,
) -> Any:
    """Load telemetry strictly anchored to the asset's latest timestamp (no multi-day gaps)."""
    import pandas as pd

    coll = get_telemetry_collection(db, settings)
    latest_doc = coll.find_one(
        {"metadata.asset_id": asset_id},
        {"timestamp": 1, "_id": 0},
        sort=[("timestamp", -1)],
    )
    if not latest_doc or latest_doc.get("timestamp") is None:
        return pd.DataFrame()

    latest_ts = latest_doc["timestamp"]
    window_start = latest_ts - timedelta(minutes=max(1, int(lookback_minutes)))

    docs = list(
        coll.find(
            {
                "metadata.asset_id": asset_id,
                "timestamp": {"$gte": window_start, "$lte": latest_ts},
            },
            {"_id": 0},
        )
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
        pf = d.get("power_factor")
        freq = d.get("frequency_hz")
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
                "power_factor": float(pf) if pf is not None else None,
                "frequency_hz": float(freq) if freq is not None else None,
                "event_flag": str(d.get("event_flag", "NONE")),
            }
        )

    df = pd.DataFrame(rows)
    df = df.sort_values("timestamp").drop_duplicates(subset=["timestamp"], keep="last").reset_index(drop=True)
    if df["oil_temp_c"].notna().any():
        if df["ambient_temp_c"].notna().any():
            df["ambient_temp_c"] = df["ambient_temp_c"].ffill().bfill()
        else:
            df["ambient_temp_c"] = 31.0
    return df


def _apply_isa101_chart_layout(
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
        "xaxis": dict(
            gridcolor="#1E293B",
            linecolor="#222B36",
            zeroline=False,
        ),
        "yaxis": dict(
            gridcolor="#1E293B",
            linecolor="#222B36",
            zeroline=False,
        ),
    }
    if x_range is not None:
        layout_kwargs["xaxis"]["range"] = x_range
    fig.update_layout(**layout_kwargs)
    return fig


def _render_panel_header(title: str, meta: str = "") -> None:
    """Render a consistent panel title bar with right-aligned unit/window metadata."""
    import html
    import streamlit as st

    meta_html = f'<span class="adms-panel-meta">{html.escape(meta)}</span>' if meta else ""
    st.markdown(
        f'<div class="adms-panel-hdr"><span class="adms-panel-title">{html.escape(title)}</span>{meta_html}</div>',
        unsafe_allow_html=True,
    )


def _render_kpi_grid(cards: list[dict[str, Any]]) -> None:
    """Render structured ISA-101 KPI cards in a responsive CSS grid without metric badge clipping."""
    import html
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
                f'</div>'
            )
        sub_cls = tone_sub_cls.get(tone, "")
        parts.append(
            f'<div class="adms-kpi-card adms-kpi-card-{tone}">'
            f'<div class="adms-kpi-label">{label}</div>'
            f'<div class="adms-kpi-value">{value}</div>'
            f'<div class="adms-kpi-footer">'
            f'<div class="adms-kpi-sub {sub_cls}">{sub}</div>'
            f'{bar_html}'
            f'</div>'
            f'</div>'
        )
    parts.append("</div>")
    st.markdown("".join(parts), unsafe_allow_html=True)


def _render_feedback_banner(feedback: dict[str, Any] | None) -> None:
    """Render persistent operator action feedback banner."""
    import html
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


def _render_cold_start_guide(cold_start: dict[str, Any], source_mode: str) -> None:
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
   python -m scripts.seed_topology --init-collections --verify-idempotency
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


def _render_adms_header(
    *,
    kpis: dict[str, Any] | None,
    operator_name: str,
    sync_utc_str: str,
    source_mode: str,
) -> None:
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
    st.markdown(
        f"""
        <div class="adms-header {hdr_cls}">
            <div class="adms-header-left">
                <div class="adms-title">GRID RISK ENGINE // ADMS CONTROL ROOM</div>
                <div class="adms-subtitle">Large-Scale Energy &amp; Power Grid Data Processing and Risk Assessment (MongoDB Time Series)</div>
            </div>
            <div class="adms-status-group">
                <span class="adms-pill {cond_cls}">{cond_text}</span>
                <span class="adms-pill">OP: {operator_name}</span>
                <span class="adms-pill">{src_tag} | {sync_utc_str}</span>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def _execute_control_action(
    db: Any,
    settings: GridSettings,
    *,
    scenario_mode: str,
    target_feeder: str | None,
    operator_name: str,
    offline_only: bool = False,
) -> dict[str, Any]:
    """Persist grid_control_state and run one immediate live_hybrid realtime cycle."""
    set_control_state(
        db,
        scenario_mode=scenario_mode,  # type: ignore[arg-type]
        target_feeder_id=target_feeder,
        updated_by=operator_name,
        settings=settings,
    )
    assets = ensure_realtime_bootstrap(db, settings)
    return run_realtime_cycle(
        db,
        assets,
        settings=settings,
        window_minutes=1,
        mode="live_hybrid",
        offline_only=offline_only,
    )


def render_streamlit_app() -> None:
    """Render the ISA-101 / ISA-18.2 4-level ADMS Control Room interface."""
    import pandas as pd
    import plotly.express as px
    import plotly.graph_objects as go
    from plotly.subplots import make_subplots
    import streamlit as st

    st.set_page_config(
        page_title="Grid Risk Engine // ADMS Control Room",
        layout="wide",
        initial_sidebar_state="expanded",
    )
    st.markdown(_ISA101_SCADA_CSS, unsafe_allow_html=True)

    settings = GridSettings()

    force_demo = os.environ.get("GRID_UI_DEMO_ONLY", "").strip().lower() in {"1", "true", "yes"}
    live_reachable = False
    live_error = ""
    if not force_demo:
        try:
            check_connection(settings)
            live_reachable = True
        except Exception as exc:
            live_error = str(exc)

    # Sidebar — Brand Lockup & Control Room Configuration
    with st.sidebar:
        brand_slot = st.empty()
        st.markdown('<div class="adms-section-hdr">ADMS SESSION</div>', unsafe_allow_html=True)
        source_mode = st.radio(
            "Data Source",
            options=["Live MongoDB", "In-Memory Demo"],
            index=0 if (live_reachable and not force_demo) else 1,
        )
        if source_mode == "In-Memory Demo":
            conn_dot = "#CA8A04"
            conn_label = "DEMO MODE"
        elif live_reachable:
            conn_dot = "#10B981"
            conn_label = "CONNECTED: LOCAL REPLICA"
        else:
            conn_dot = "#DC2626"
            conn_label = "DISCONNECTED"
        brand_slot.markdown(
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
        fault_profile: FaultProfile = st.selectbox(
            "Simulation Fault Profile",
            options=["mixed_stress", "extreme_storm", "normal"],
            index=0,
        )
        operator_name = st.text_input("Operator ID", value="shift-lead-01")
        auto_refresh = st.toggle("Live Auto-Refresh", value=False)
        refresh_interval_s = st.select_slider(
            "Polling Interval (s)",
            options=[3, 5, 10, 15],
            value=5,
            disabled=not auto_refresh,
        )

    if auto_refresh:

        @st.fragment(run_every=refresh_interval_s)
        def _auto_refresh_tick() -> None:
            st.caption(f"Live auto-refresh active ({refresh_interval_s}s cadence).")
            st.rerun()

        _auto_refresh_tick()

    if source_mode == "Live MongoDB" and not live_reachable:
        _render_adms_header(
            kpis=None,
            operator_name=operator_name,
            sync_utc_str="DISCONNECTED",
            source_mode=source_mode,
        )
        st.error(
            f"MongoDB unreachable ({settings.redacted_summary()['mongodb_host']}): {live_error}"
        )
        st.info(
            "Start local MongoDB (`docker compose up -d`), verify `.env`, "
            "or switch Data Source to In-Memory Demo in the sidebar."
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

    can_trigger = can_trigger_live_actions(source_mode, live_reachable)

    # Sidebar — Pipeline & Reset Baseline Controls
    with st.sidebar:
        st.space("small")
        st.markdown('<div class="adms-section-hdr">PIPELINE &amp; BASELINE</div>', unsafe_allow_html=True)
        window_minutes = st.slider(
            "Risk Lookback Window (min)",
            min_value=30,
            max_value=240,
            value=90,
            step=15,
        )
        if st.button(
            "Run Risk Pipeline",
            type="primary",
            disabled=not can_trigger,
            width="stretch",
        ):
            with st.spinner("Executing MongoDB risk assessment pipeline..."):
                outcome = trigger_risk_pipeline_safe(
                    db,
                    settings,
                    window_minutes=window_minutes,
                    fault_profile=fault_profile,
                )
            if outcome["ok"]:
                st.success(outcome["message"])
                st.rerun()
            else:
                st.error(outcome["message"])

        with st.expander("Batch Stress Simulation", expanded=False):
            sim_scenario = st.selectbox("Scenario", options=["evening_peak_heatwave", "baseline"])
            sim_records = st.number_input(
                "Records to Ingest",
                min_value=570,
                max_value=25000,
                value=3420,
                step=570,
            )
            if st.button("Simulate Stress + Assess", disabled=not can_trigger, width="stretch"):
                with st.spinner(f"Ingesting {int(sim_records):,} {sim_scenario} readings..."):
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
                "Clears stale historical incidents and snapshots, refreshes Bengaluru substation "
                "coordinates, resets control state to normal, and scores a clean baseline window."
            )
            confirm_reset = st.checkbox(
                "Confirm baseline reset",
                value=False,
                key="confirm_reset_demo_baseline",
            )
            if st.button(
                "Reset Demo Baseline",
                disabled=(not can_trigger) or (not confirm_reset),
                width="stretch",
            ):
                with st.spinner("Resetting control room to clean baseline..."):
                    res = reset_demo_state(
                        db,
                        settings,
                        fault_profile="normal",
                        duration_minutes=30,
                        updated_by=operator_name,
                    )
                st.success(
                    f"Baseline restored: cleared {res['incidents_cleared']} incidents and "
                    f"{res['snapshots_cleared']} snapshots; refreshed {res['assets_refreshed']} assets."
                )
                st.rerun()

    # Cold-start check
    cold_start = get_cold_start_status(db, settings)
    if cold_start["is_cold_start"]:
        _render_adms_header(
            kpis=None,
            operator_name=operator_name,
            sync_utc_str="COLD START",
            source_mode=source_mode,
        )
        _render_cold_start_guide(cold_start, source_mode)
        return

    frames = _load_dashboard_frames(db, settings, zone_type=None)
    risk_df: pd.DataFrame = frames["risk_df"]
    incidents_df: pd.DataFrame = frames["incidents_df"]

    if risk_df.empty:
        _render_adms_header(
            kpis=None,
            operator_name=operator_name,
            sync_utc_str="NO SNAPSHOTS",
            source_mode=source_mode,
        )
        _render_cold_start_guide(cold_start, source_mode)
        return

    # Cascading Sidebar Filters
    with st.sidebar:
        st.space("small")
        st.markdown('<div class="adms-section-hdr">TOPOLOGY FILTERS</div>', unsafe_allow_html=True)
        zone_opts = sorted(risk_df["zone_type"].dropna().unique().tolist())
        sel_zones = st.multiselect("Zone Type", options=zone_opts, default=zone_opts)

        sub_pool = risk_df[risk_df["zone_type"].isin(sel_zones)] if sel_zones else risk_df
        sub_opts = sorted(sub_pool["substation_id"].dropna().unique().tolist())
        sel_subs = st.multiselect("Substation ID", options=sub_opts, default=sub_opts)

        fdr_pool = sub_pool[sub_pool["substation_id"].isin(sel_subs)] if sel_subs else sub_pool
        fdr_opts = sorted(fdr_pool["feeder_id"].dropna().unique().tolist())
        sel_feeders = st.multiselect("Feeder ID", options=fdr_opts, default=fdr_opts)

        lvl_opts = [lvl for lvl in RISK_LEVEL_ORDER if lvl in set(risk_df["risk_level"])]
        sel_levels = st.multiselect(
            "Priority Tier",
            options=lvl_opts,
            default=lvl_opts,
            format_func=format_risk_badge,
        )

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
        _render_adms_header(
            kpis=None,
            operator_name=operator_name,
            sync_utc_str="FILTERED EMPTY",
            source_mode=source_mode,
        )
        st.warning("No grid assets match the active topology filters.")
        return

    kpis = compute_kpis(filtered_risk, filtered_incidents)
    ordered_risk = filtered_risk.sort_values("risk_score", ascending=False).reset_index(drop=True)
    latest_ts = (
        _ensure_utc(ordered_risk["window_end"].dropna().max())
        if not ordered_risk["window_end"].dropna().empty
        else None
    )
    sync_utc_str = latest_ts.strftime("%Y-%m-%d %H:%M UTC") if latest_ts else datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    # Top SCADA Header Bar
    _render_adms_header(
        kpis=kpis,
        operator_name=operator_name,
        sync_utc_str=sync_utc_str,
        source_mode=source_mode,
    )
    provenance = load_external_provenance(db, settings)

    # Four-Level ISA-101 Navigation (plain uppercase labels, zero emojis)
    tab_l1, tab_l2, tab_l3, tab_l4 = st.tabs(
        [
            "L1 // SYSTEM OVERVIEW",
            "L2 // FEEDER & ASSET DIAGNOSTICS",
            "L3 // ALARM LEDGER & VERIFICATION",
            "L4 // MONGODB DATA ENGINE & BENCHMARKS",
        ]
    )

    # =========================================================================
    # L1 // SYSTEM OVERVIEW
    # =========================================================================
    with tab_l1:
        # Compact Live External Telemetry Bar (KPTCL SLDC + Open-Meteo)
        _render_external_telemetry_strip(provenance)
        # 6 Structured Custom CSS KPI Cards (zero badge clipping or overlap)
        n_subs = int(filtered_risk["substation_id"].nunique())
        n_zones = int(filtered_risk["zone_type"].nunique())
        max_oil = kpis["max_oil_temp_c"]
        peak_load = float(kpis["peak_feeder_load_pct"])
        l1_kpis = [
            {
                "label": "Monitored Grid Assets",
                "value": f"{kpis['total_assets']:,}",
                "sub": f"{n_subs} Substations / {n_zones} Zones",
                "tone": "normal",
                "bar_pct": 100.0,
            },
            {
                "label": "Assets in P1 / P2 Risk",
                "value": f"{kpis['critical_high_assets']:,}",
                "sub": f"{kpis['active_critical']} CRIT / {kpis['active_high']} HIGH",
                "tone": (
                    "critical"
                    if kpis["active_critical"] > 0
                    else "high"
                    if kpis["active_high"] > 0
                    else "normal"
                ),
                "bar_pct": (100.0 * kpis["critical_high_assets"] / max(1, kpis["total_assets"])),
            },
            {
                "label": "Open Alarm Queue",
                "value": f"{kpis['open_incidents']:,}",
                "sub": (
                    f"{kpis['escalated_incidents']} T2 / {kpis['verifying_incidents']} Verifying"
                    if kpis["open_incidents"] > 0
                    else "Queue Clear (0 Active)"
                ),
                "tone": (
                    "critical"
                    if kpis["escalated_incidents"] > 0
                    else "high"
                    if kpis["open_incidents"] > 0
                    else "normal"
                ),
                "bar_pct": min(100.0, kpis["open_incidents"] * 12.5),
            },
            {
                "label": "Peak Feeder Util %",
                "value": f"{peak_load:.1f}%",
                "sub": "Limit: 85% Warn / 100% Rated",
                "tone": "critical" if peak_load >= 100.0 else "watch" if peak_load >= 85.0 else "accent",
                "bar_pct": min(100.0, peak_load),
            },
            {
                "label": "Max Oil Temp",
                "value": f"{max_oil:.1f} C" if max_oil is not None else "n/a",
                "sub": "Thermal Cap: 85.0 C Watch / 95 C",
                "tone": (
                    "critical"
                    if (max_oil is not None and max_oil >= 95.0)
                    else "watch"
                    if (max_oil is not None and max_oil >= 85.0)
                    else "normal"
                ),
                "bar_pct": min(100.0, (max_oil / 110.0) * 100.0) if max_oil is not None else 0.0,
            },
            {
                "label": "Fleet Risk Index",
                "value": f"{kpis['mean_risk_score']:.1f}",
                "sub": f"Peak: {kpis['max_risk_score']:.1f} / 100",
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
        _render_kpi_grid(l1_kpis)

        st.space("small")

        # Unified Dispatch Control Bar (clear button hierarchy, zero truncation)
        ctrl_state = get_control_state(db, settings)
        current_mode = str(ctrl_state.get("scenario_mode", "normal"))
        feeder_choices = sorted(risk_df["feeder_id"].dropna().unique().tolist())
        default_target = ctrl_state.get("target_feeder_id")
        default_idx = feeder_choices.index(default_target) if default_target in feeder_choices else 0

        with st.container(border=True):
            _render_panel_header("FAULT & MITIGATION DISPATCH", "LIVE CONTROL STATE // MONGODB")
            _render_feedback_banner(st.session_state.get("l1_dispatch_feedback"))
            d_mode, d_sel, d_b1, d_b2, d_b3, d_b4 = st.columns([1.15, 2.05, 1.1, 1.35, 1.35, 1.1])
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
                else "BASELINE"
            )
            d_mode.markdown(
                f'<div style="padding-top:0.2rem;"><span class="adms-pill {mode_cls}">MODE: {mode_lbl}</span></div>',
                unsafe_allow_html=True,
            )
            target_feeder = d_sel.selectbox(
                "Target Bus / Feeder",
                options=feeder_choices or ["FDR11-RES-01-01-01"],
                index=default_idx if feeder_choices else 0,
                label_visibility="collapsed",
            )
            is_demo_mode = source_mode == "In-Memory Demo"
            if d_b1.button("Inject Fault", key="btn_dispatch_fault", disabled=not can_trigger, width="stretch"):
                with st.spinner(f"Injecting overload fault on {target_feeder}..."):
                    _execute_control_action(
                        db,
                        settings,
                        scenario_mode="overload_fault",
                        target_feeder=target_feeder,
                        operator_name=operator_name,
                        offline_only=is_demo_mode,
                    )
                st.session_state["l1_dispatch_feedback"] = {
                    "tone": "critical",
                    "ts": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
                    "message": f"FAULT INJECTED on {target_feeder} -- overload telemetry and alarms updated.",
                }
                st.rerun()

            if d_b2.button("Apply Mitigation", key="btn_dispatch_mitigate", disabled=not can_trigger, width="stretch"):
                with st.spinner(f"Applying load transfer mitigation on {target_feeder}..."):
                    _execute_control_action(
                        db,
                        settings,
                        scenario_mode="crew_repair",
                        target_feeder=target_feeder,
                        operator_name=operator_name,
                        offline_only=is_demo_mode,
                    )
                st.session_state["l1_dispatch_feedback"] = {
                    "tone": "ok",
                    "ts": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
                    "message": f"MITIGATION APPLIED on {target_feeder} -- awaiting consecutive normal verification windows.",
                }
                st.rerun()

            if d_b3.button("Restore Baseline", key="btn_dispatch_baseline", disabled=not can_trigger, width="stretch"):
                with st.spinner("Restoring normal baseline dispatch..."):
                    _execute_control_action(
                        db,
                        settings,
                        scenario_mode="normal",
                        target_feeder=None,
                        operator_name=operator_name,
                        offline_only=is_demo_mode,
                    )
                st.session_state["l1_dispatch_feedback"] = {
                    "tone": "ok",
                    "ts": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
                    "message": "BASELINE RESTORED -- grid_control_state set to normal.",
                }
                st.rerun()

            if d_b4.button("Run Verifier", key="btn_dispatch_verifier", disabled=not can_trigger, width="stretch"):
                vres = verify_active_incidents(db, settings=settings)
                st.session_state["l1_dispatch_feedback"] = {
                    "tone": "watch" if vres["escalated_count"] > 0 else "ok",
                    "ts": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
                    "message": (
                        f"VERIFIER COMPLETE -- checked={vres['checked_active']}, "
                        f"auto_resolved={vres['auto_resolved_count']}, escalated={vres['escalated_count']}."
                    ),
                }
                st.rerun()

        st.space("small")

        # 60 / 40 Visual Row: Geospatial Map + Zone Load & Risk Distribution
        col_map, col_zone = st.columns([3, 2])
        with col_map:
            with st.container(border=True):
                _render_panel_header(
                    "GEOSPATIAL SUBSTATION & FEEDER RISK MAP",
                    f"BENGALURU GRID // {len(filtered_risk)} ASSETS",
                )
                map_df = filtered_risk.dropna(subset=["lat", "lon"]).copy()
                if not map_df.empty:
                    map_df["marker_size"] = map_df["risk_score"].clip(lower=12.0)
                    map_df["priority_tag"] = map_df["risk_badge"]
                    map_df["oil_display"] = map_df["max_oil_temp_c"].apply(
                        lambda v: f"{v:.1f} C" if pd.notna(v) else "N/A"
                    )
                    center_lat = 12.9716
                    center_lon = 77.5946
                    fig_map = px.scatter_map(
                        map_df,
                        lat="lat",
                        lon="lon",
                        color="risk_level",
                        size="marker_size",
                        size_max=20,
                        hover_name="asset_id",
                        hover_data={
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
                            "priority_tag": "Priority",
                            "operator": "Operator",
                            "substation_id": "Substation",
                            "feeder_id": "Feeder",
                            "max_utilization_pct": "Load (%)",
                            "oil_display": "Oil Temp",
                            "risk_score": "Risk Score",
                            "risk_level": "State",
                        },
                        color_discrete_map=RISK_LEVEL_COLORS,
                        category_orders={"risk_level": list(RISK_LEVEL_ORDER)},
                        map_style="carto-darkmatter",
                        center={"lat": center_lat, "lon": center_lon},
                        zoom=11,
                    )
                    fig_map.update_layout(
                        template="plotly_dark",
                        title=None,
                        font=dict(family="IBM Plex Mono, monospace", size=11, color="#C9D1D9"),
                        paper_bgcolor="rgba(0,0,0,0)",
                        margin=dict(l=0, r=0, t=28, b=0),
                        height=380,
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
                _render_panel_header("ZONE LOAD & RISK DISTRIBUTION", "SCORE (0-100) / UTIL (%)")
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
                        text=zonal["mean_risk"].round(1),
                        textposition="outside",
                    )
                )
                fig_zone.add_trace(
                    go.Bar(
                        x=zonal["zone_label"],
                        y=zonal["max_risk"].round(1),
                        name="Peak Risk",
                        marker_color="#EA580C",
                        text=zonal["max_risk"].round(1),
                        textposition="outside",
                    )
                )
                fig_zone.add_trace(
                    go.Bar(
                        x=zonal["zone_label"],
                        y=zonal["peak_load"].round(1),
                        name="Peak Load %",
                        marker_color="#38BDF8",
                        text=zonal["peak_load"].round(1),
                        textposition="outside",
                    )
                )
                fig_zone.add_hline(y=85, line_dash="dot", line_color="#CA8A04", annotation_text="85% Warn")
                fig_zone.add_hline(y=80, line_dash="dash", line_color="#DC2626", annotation_text="P1 Critical (80)")
                fig_zone.update_layout(barmode="group")
                _apply_isa101_chart_layout(
                    fig_zone,
                    xaxis_title="Distribution Zone",
                    yaxis_title="Score / Utilization (%)",
                    height=380,
                )
                st.plotly_chart(fig_zone, width="stretch", config=PLOTLY_CONFIG)

        st.space("small")

        # Ranked Risk Leaderboard Table
        with st.container(border=True):
            l_hdr, l_sw = st.columns([3, 1.5])
            with l_hdr:
                _render_panel_header("RANKED ASSET RISK LEADERBOARD", f"SORTED DESC // {len(ordered_risk)} ROWS")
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
                        "asset_type",
                        "zone_type",
                        "substation_id",
                        "risk_badge",
                        "risk_score",
                        "max_utilization_pct",
                        "max_oil_temp_c",
                        "breaker_trips",
                    ]
                ].copy()
                tbl["asset_type"] = tbl["asset_type"].str.title()
                tbl["zone_type"] = tbl["zone_type"].str.title()
                st.dataframe(
                    tbl,
                    width="stretch",
                    hide_index=True,
                    column_config={
                        "asset_id": st.column_config.TextColumn("Asset ID", width="medium"),
                        "asset_type": st.column_config.TextColumn("Type", width="small"),
                        "zone_type": st.column_config.TextColumn("Zone", width="small"),
                        "substation_id": st.column_config.TextColumn("Substation", width="small"),
                        "risk_badge": st.column_config.TextColumn("Priority", width="medium"),
                        "risk_score": st.column_config.ProgressColumn(
                            "Risk Score",
                            min_value=0.0,
                            max_value=100.0,
                            format="%.1f",
                        ),
                        "max_utilization_pct": st.column_config.ProgressColumn(
                            "Peak Load %",
                            min_value=0.0,
                            max_value=150.0,
                            format="%.1f%%",
                        ),
                        "max_oil_temp_c": st.column_config.NumberColumn("Oil Temp (°C)", format="%.1f"),
                        "breaker_trips": st.column_config.NumberColumn("Trips", format="%d"),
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
                st.dataframe(
                    ftbl,
                    width="stretch",
                    hide_index=True,
                    column_config={
                        "feeder_id": st.column_config.TextColumn("Feeder ID", width="medium"),
                        "substation_id": st.column_config.TextColumn("Substation", width="small"),
                        "zone_type": st.column_config.TextColumn("Zone", width="small"),
                        "risk_badge": st.column_config.TextColumn("Priority", width="medium"),
                        "assets": st.column_config.NumberColumn("Assets", format="%d"),
                        "critical_assets": st.column_config.NumberColumn("P1 Crit", format="%d"),
                        "high_assets": st.column_config.NumberColumn("P2 High", format="%d"),
                        "max_risk_score": st.column_config.ProgressColumn(
                            "Risk Score",
                            min_value=0.0,
                            max_value=100.0,
                            format="%.1f",
                        ),
                        "peak_load_pct": st.column_config.ProgressColumn(
                            "Peak Load %",
                            min_value=0.0,
                            max_value=150.0,
                            format="%.1f%%",
                        ),
                    },
                )

    # =========================================================================
    # L2 // FEEDER & ASSET DIAGNOSTICS
    # =========================================================================
    with tab_l2:
        sel_c1, sel_c2 = st.columns([3.2, 1.2])
        asset_options = ordered_risk["asset_id"].tolist()
        asset_labels = {
            row["asset_id"]: (
                f"{row['risk_badge']}  |  {row['asset_id']}  |  Score {row['risk_score']:.1f}  "
                f"({row['asset_type'].title()} / {row['zone_type'].title()})"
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

        # Equipment Faceplate Specification Strip (2-row x 3-column grid)
        with st.container(border=True):
            _render_panel_header(
                f"EQUIPMENT FACEPLATE // {asset_info['asset_id']}",
                str(asset_info["asset_name"]),
            )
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
                        <div class="adms-fp-val">{asset_info['max_oil_temp_limit_c']:.1f} C</div>
                    </div>
                    <div class="adms-fp-cell" style="border-color:{lvl_color};">
                        <div class="adms-fp-lbl">Current Priority &amp; Risk</div>
                        <div class="adms-fp-val" style="color:{lvl_color};">{asset_info['risk_badge']} ({asset_info['risk_score']:.1f}/100)</div>
                    </div>
                    <div class="adms-fp-cell">
                        <div class="adms-fp-lbl">Substation</div>
                        <div class="adms-fp-val">{asset_info['substation_id']}</div>
                    </div>
                    <div class="adms-fp-cell">
                        <div class="adms-fp-lbl">Feeder</div>
                        <div class="adms-fp-val">{asset_info['feeder_id']}</div>
                    </div>
                    <div class="adms-fp-cell">
                        <div class="adms-fp-lbl">Distribution Zone</div>
                        <div class="adms-fp-val">{str(asset_info['zone_type']).upper()}</div>
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )

        st.space("small")

        # Explainable Risk Breakdown + Operator Action Directive
        bd_col, dir_col = st.columns([1.35, 1.0])
        with bd_col:
            with st.container(border=True):
                _render_panel_header("EXPLAINABLE RISK SUB-SCORE BREAKDOWN", "SCALE 0-100")
                sub_names = ["Power Quality / Faults", "Thermal Stress", "Load Utilization"]
                sub_vals = [
                    float(asset_info["power_quality_penalty"]),
                    float(asset_info["thermal_stress_index"]),
                    float(asset_info["load_subscore"]),
                ]
                sub_colors = [
                    "#DC2626" if v >= 80 else "#EA580C" if v >= 65 else "#CA8A04" if v >= 40 else "#64748B"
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
                    )
                )
                fig_sub.add_vline(x=80, line_dash="dash", line_color="#DC2626")
                fig_sub.add_vline(x=65, line_dash="dot", line_color="#EA580C")
                fig_sub.update_layout(xaxis_range=[0, 112])
                _apply_isa101_chart_layout(
                    fig_sub,
                    xaxis_title="Sub-Score (0-100)",
                    yaxis_title="",
                    height=210,
                    show_legend=False,
                )
                st.plotly_chart(fig_sub, width="stretch", config=PLOTLY_CONFIG)

        with dir_col:
            with st.container(border=True):
                _render_panel_header("OPERATOR ACTION DIRECTIVE", str(asset_info["risk_badge"]))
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

        st.space("small")

        # Gap-Free Synchronized Telemetry Time-Series Charts
        tdf = load_asset_telemetry_df(
            db,
            settings,
            selected_asset,
            lookback_minutes=int(diag_lookback),
        )
        if tdf.empty:
            st.info(f"No telemetry readings found in grid_telemetry for {selected_asset}.")
        else:
            x_range = [tdf["timestamp"].min(), tdf["timestamp"].max()]
            t_col1, t_col2 = st.columns(2)

            with t_col1:
                with st.container(border=True):
                    _render_panel_header(
                        "ACTIVE LOAD VS. RATED CAPACITY",
                        f"kW // LAST {diag_lookback}M ({len(tdf)} PTS)",
                    )
                    rated_kva = float(asset_info["rated_kva"])
                    fig_load = go.Figure()
                    fig_load.add_trace(
                        go.Scatter(
                            x=tdf["timestamp"],
                            y=tdf["load_kw"],
                            mode="lines",
                            name="Active Load (kW)",
                            line=dict(color="#38BDF8", width=2.0),
                            fill="tozeroy",
                            fillcolor="rgba(56, 189, 248, 0.08)",
                        )
                    )
                    trips = tdf[tdf["event_flag"] == "BREAKER_TRIP"]
                    if not trips.empty:
                        fig_load.add_trace(
                            go.Scatter(
                                x=trips["timestamp"],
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
                    )
                    fig_load.add_hline(
                        y=0.85 * rated_kva,
                        line_dash="dot",
                        line_color="#CA8A04",
                        annotation_text=f"85% Warning ({0.85 * rated_kva:,.0f} kVA)",
                        annotation_position="bottom left",
                    )
                    _apply_isa101_chart_layout(
                        fig_load,
                        yaxis_title="Load (kW)",
                        height=330,
                        x_range=x_range,
                    )
                    st.plotly_chart(fig_load, width="stretch", config=PLOTLY_CONFIG)

            with t_col2:
                with st.container(border=True):
                    _render_panel_header(
                        "OIL & AMBIENT TEMPERATURE VS. THERMAL LIMIT",
                        f"DEG C // LAST {diag_lookback}M",
                    )
                    oil_limit = float(asset_info["max_oil_temp_limit_c"])
                    if tdf["oil_temp_c"].dropna().empty:
                        st.info(
                            f"Asset {selected_asset} ({asset_info['asset_type']}) has no oil temperature sensor. "
                            "Select a transformer or substation to inspect thermal curves."
                        )
                    else:
                        thermal_df = tdf.dropna(subset=["oil_temp_c"]).copy()
                        fig_oil = go.Figure()
                        fig_oil.add_trace(
                            go.Scatter(
                                x=thermal_df["timestamp"],
                                y=thermal_df["oil_temp_c"],
                                mode="lines",
                                name="Top-Oil Temp (C)",
                                line=dict(color="#EA580C", width=2.0),
                            )
                        )
                        if thermal_df["ambient_temp_c"].notna().any():
                            fig_oil.add_trace(
                                go.Scatter(
                                    x=thermal_df["timestamp"],
                                    y=thermal_df["ambient_temp_c"],
                                    mode="lines",
                                    name="Ambient Temp (C)",
                                    line=dict(color="#8B949E", width=1.6, dash="dot"),
                                )
                            )
                        fig_oil.add_hline(
                            y=oil_limit,
                            line_dash="dash",
                            line_color="#DC2626",
                            annotation_text=f"IEC Max Limit ({oil_limit:.0f} C)",
                            annotation_position="top left",
                        )
                        fig_oil.add_hline(
                            y=0.85 * oil_limit,
                            line_dash="dot",
                            line_color="#CA8A04",
                            annotation_text=f"85% Watch ({0.85 * oil_limit:.1f} C)",
                            annotation_position="bottom left",
                        )
                        _apply_isa101_chart_layout(
                            fig_oil,
                            yaxis_title="Temperature (°C)",
                            height=330,
                            x_range=x_range,
                        )
                        st.plotly_chart(fig_oil, width="stretch", config=PLOTLY_CONFIG)

            st.space("small")

            with st.container(border=True):
                _render_panel_header(
                    "VOLTAGE PROFILE & POWER FACTOR VS. IEC BANDS",
                    f"P.U. / COS PHI // LAST {diag_lookback}M",
                )
                fig_pq = make_subplots(specs=[[{"secondary_y": True}]])
                fig_pq.add_trace(
                    go.Scatter(
                        x=tdf["timestamp"],
                        y=tdf["voltage_pu"],
                        mode="lines",
                        name="Voltage (p.u.)",
                        line=dict(color="#94A3B8", width=2.0),
                    ),
                    secondary_y=False,
                )
                if tdf["power_factor"].notna().any():
                    fig_pq.add_trace(
                        go.Scatter(
                            x=tdf["timestamp"],
                            y=tdf["power_factor"],
                            mode="lines",
                            name="Power Factor",
                            line=dict(color="#38BDF8", width=1.8, dash="dash"),
                        ),
                        secondary_y=True,
                    )
                fig_pq.add_hrect(
                    y0=0.95,
                    y1=1.05,
                    fillcolor="rgba(100, 116, 139, 0.12)",
                    line_width=0,
                    secondary_y=False,
                )
                fig_pq.add_hline(
                    y=0.95,
                    line_dash="dot",
                    line_color="#CA8A04",
                    annotation_text="0.95 p.u. Low Limit",
                    annotation_position="bottom left",
                    secondary_y=False,
                )
                fig_pq.add_hline(
                    y=1.05,
                    line_dash="dot",
                    line_color="#CA8A04",
                    annotation_text="1.05 p.u. High Limit",
                    annotation_position="top left",
                    secondary_y=False,
                )
                if tdf["power_factor"].notna().any():
                    fig_pq.add_hline(
                        y=0.85,
                        line_dash="dash",
                        line_color="#EA580C",
                        annotation_text="0.85 PF Limit",
                        annotation_position="bottom right",
                        secondary_y=True,
                    )
                _apply_isa101_chart_layout(
                    fig_pq,
                    yaxis_title="Voltage (p.u.)",
                    height=300,
                    x_range=x_range,
                )
                fig_pq.update_yaxes(title_text="Voltage (p.u.)", secondary_y=False, gridcolor="#1F2937")
                fig_pq.update_yaxes(title_text="Power Factor", range=[0.5, 1.05], secondary_y=True, showgrid=False)
                st.plotly_chart(fig_pq, width="stretch", config=PLOTLY_CONFIG)

    # =========================================================================
    # L3 // ALARM LEDGER & VERIFICATION
    # =========================================================================
    with tab_l3:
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

        # ISA-18.2 Lifecycle Summary Cards (custom CSS KPI grid, zero badge clipping)
        total_inc = max(1, open_n + ack_n + ver_n + esc_n + res_n)
        l3_kpis = [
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
                "tone": "accent" if auto_res > 0 else "normal",
                "bar_pct": (100.0 * res_n / total_inc),
            },
        ]
        _render_kpi_grid(l3_kpis)

        st.space("small")

        # Interactive Alarm Queue Table
        with st.container(border=True):
            _render_panel_header(
                "ISA-18.2 ALARM QUEUE & VERIFICATION LEDGER",
                f"{len(filtered_incidents)} RECORD(S)",
            )
            if filtered_incidents.empty:
                st.info("No alarm records match the active topology filters.")
            else:
                inc_cols = [
                    c
                    for c in [
                        "status_badge",
                        "risk_badge",
                        "incident_id",
                        "asset_id",
                        "feeder_id",
                        "zone_type",
                        "risk_score",
                        "tier_label",
                        "verification_progress",
                        "auto_verified",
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
                        "status_badge": st.column_config.TextColumn("State", width="medium"),
                        "risk_badge": st.column_config.TextColumn("Priority", width="medium"),
                        "incident_id": st.column_config.TextColumn("Incident ID", width="medium"),
                        "asset_id": st.column_config.TextColumn("Asset ID", width="medium"),
                        "feeder_id": st.column_config.TextColumn("Feeder", width="medium"),
                        "zone_type": st.column_config.TextColumn("Zone", width="small"),
                        "risk_score": st.column_config.ProgressColumn(
                            "Risk Score",
                            min_value=0.0,
                            max_value=100.0,
                            format="%.1f",
                        ),
                        "tier_label": st.column_config.TextColumn("Escalation Tier", width="small"),
                        "verification_progress": st.column_config.TextColumn("Verification", width="small"),
                        "auto_verified": st.column_config.CheckboxColumn("Auto-Verified"),
                        "acknowledged_by": st.column_config.TextColumn("Acknowledged By"),
                        "fix_applied_by": st.column_config.TextColumn("Fix Applied By"),
                        "triggered_reasons": st.column_config.TextColumn("Root Cause", width="large"),
                    },
                )

        st.space("small")

        # Operator Response Panel + ntfy Push Delivery Test (with persistent status feedback)
        _render_feedback_banner(st.session_state.get("l3_action_feedback"))
        resp_col, push_col = st.columns([1.45, 1.0])
        with resp_col:
            with st.container(border=True):
                _render_panel_header("OPERATOR RESPONSE PANEL", f"OPERATOR // {operator_name}")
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
                    rb1, rb2, rb3 = st.columns(3)
                    if rb1.button("Acknowledge", key="btn_l3_ack", width="stretch"):
                        ok = acknowledge_incident(db, chosen_inc, operator_name, settings)
                        st.session_state["l3_action_feedback"] = {
                            "tone": "ok" if ok else "watch",
                            "ts": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
                            "message": (
                                f"ACKNOWLEDGED {chosen_inc} by {operator_name}."
                                if ok
                                else f"NO CHANGE -- {chosen_inc} is already acknowledged or verifying."
                            ),
                        }
                        st.rerun()
                    if rb2.button("Mark Fix Applied", key="btn_l3_fix", width="stretch"):
                        ok = mark_fix_applied(db, chosen_inc, operator_name, settings)
                        st.session_state["l3_action_feedback"] = {
                            "tone": "ok" if ok else "watch",
                            "ts": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
                            "message": (
                                f"VERIFYING {chosen_inc} -- fix logged by {operator_name}; awaiting {settings.verify_consecutive_windows} normal windows."
                                if ok
                                else f"NO CHANGE -- {chosen_inc} could not transition to VERIFYING."
                            ),
                        }
                        st.rerun()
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
                            "ts": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
                            "message": (
                                f"ESCALATED [T2] {chosen_inc} by {operator_name} -- Control Room Manager alerted."
                                if ok
                                else f"NO CHANGE -- {chosen_inc} is already escalated or resolved."
                            ),
                        }
                        st.rerun()
                else:
                    st.info("No active incidents require operator acknowledgement.")

        with push_col:
            with st.container(border=True):
                _render_panel_header("MOBILE PUSH VERIFICATION (NTFY)", settings.ntfy_base_url)
                ntfy_topic_input = st.text_input(
                    "Target ntfy Topic",
                    value=settings.ntfy_tier1_topic,
                    help=f"Server: {settings.ntfy_base_url}",
                )
                send_live_http = st.toggle(
                    "Live HTTP Push (disable for dry-run)",
                    value=settings.ntfy_enabled,
                )
                if st.button("Send Test Phone Alert (ntfy)", key="btn_l3_ntfy", width="stretch"):
                    res = send_test_ntfy_alert(
                        settings,
                        topic=ntfy_topic_input,
                        live_push=send_live_http,
                    )
                    if res.get("delivered"):
                        mode_lbl = "DRY-RUN" if res.get("dry_run") else f"HTTP {res.get('status_code', 200)}"
                        st.session_state["l3_action_feedback"] = {
                            "tone": "ok",
                            "ts": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
                            "message": (
                                f"NTFY DELIVERED ({mode_lbl}) -> {res['url']} "
                                f"[Priority={res['priority']}, ActionButtons={res['has_actions']}]"
                            ),
                        }
                    else:
                        st.session_state["l3_action_feedback"] = {
                            "tone": "critical",
                            "ts": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
                            "message": f"NTFY FAILED -> {res.get('url')}: {res.get('error', 'unknown error')}",
                        }
                    st.rerun()

    # =========================================================================
    # L4 // MONGODB DATA ENGINE & BENCHMARKS
    # =========================================================================
    with tab_l4:
        stats = get_live_collection_stats(db, settings)
        ts_stats = stats["telemetry"]
        bench_json = load_benchmark_report_json()
        comparisons = (
            bench_json.get("index_benchmarks", {}).get("comparisons", [])
            if isinstance(bench_json, dict)
            else []
        )
        max_reduction = max(
            (float(q.get("docs_examined_reduction_pct", 0.0)) for q in comparisons),
            default=0.0,
        )
        best_speedup = max(
            (float(q.get("wall_speedup_x", 1.0)) for q in comparisons),
            default=1.0,
        )
        peak_ingest = float(bench_json.get("peak_ingest_docs_per_second", 0.0)) if isinstance(bench_json, dict) else 0.0

        mode_note = "LIVE COLLSTATS / DBSTATS" if stats["is_live_collstats"] else "ESTIMATED (IN-MEMORY DEMO)"
        st.caption(
            f"Telemetry Storage Engine: {mode_note}  |  Database: {settings.mongodb_db}  |  "
            f"Stream Mode: {stats['change_stream_status']}"
        )

        # 6 Structured KPI Callouts (Live collStats + COLLSCAN vs. IXSCAN Benchmark Highlights)
        ratio_val = ts_stats.get("compression_ratio")
        b_lbl = (
            f"{ts_stats['bucket_count']:,} TS Buckets"
            if ts_stats.get("bucket_count") is not None
            else "Time Series Storage"
        )
        l4_kpis = [
            {
                "label": "Telemetry Documents",
                "value": f"{ts_stats.get('documents', 0):,}",
                "sub": b_lbl,
                "tone": "accent",
                "bar_pct": 100.0,
            },
            {
                "label": "Compressed vs. Raw",
                "value": _human_bytes(ts_stats.get("storage_size_bytes")),
                "sub": f"Raw Logical: {_human_bytes(ts_stats.get('logical_size_bytes'))}",
                "tone": "normal",
                "bar_pct": min(100.0, (100.0 / ratio_val) if (ratio_val and ratio_val > 0) else 50.0),
            },
            {
                "label": "TS Compression Ratio",
                "value": f"{ratio_val:.2f}x" if ratio_val is not None else "n/a",
                "sub": f"Index Size: {_human_bytes(ts_stats.get('index_size_bytes'))}",
                "tone": "accent" if (ratio_val or 0) >= 1.2 else "normal",
                "bar_pct": min(100.0, (ratio_val or 0.0) * 20.0),
            },
            {
                "label": "IXSCAN Scan Reduction",
                "value": f"{max_reduction:.1f}%" if comparisons else "n/a",
                "sub": f"Peak Wall Speedup: {best_speedup:.2f}x (COLLSCAN -> IXSCAN)",
                "tone": "accent" if max_reduction >= 50.0 else "normal",
                "bar_pct": max_reduction,
            },
            {
                "label": "Peak Ingest Throughput",
                "value": f"{peak_ingest:,.0f}/s" if peak_ingest > 0 else "n/a",
                "sub": "500k Scale Batch-5000 Benchmark",
                "tone": "normal",
                "bar_pct": min(100.0, (peak_ingest / 50000.0) * 100.0) if peak_ingest > 0 else 0.0,
            },
            {
                "label": "Active Indexes & Stream",
                "value": f"{stats['total_active_indexes']:,} IDX",
                "sub": "REPLICA SET" if "NATIVE" in stats["change_stream_status"] else "POLL FALLBACK",
                "tone": "normal",
                "bar_pct": 100.0,
            },
        ]
        _render_kpi_grid(l4_kpis)

        st.space("small")

        # Live Collection Footprint Table
        with st.container(border=True):
            _render_panel_header("LIVE MONGODB COLLECTION FOOTPRINT", f"DB // {settings.mongodb_db}")
            coll_rows = [
                {
                    "Collection": r["collection"],
                    "Storage Type": r["kind"],
                    "Documents": r["documents"],
                    "Raw Logical Size": _human_bytes(r["logical_size_bytes"]),
                    "Compressed Storage": _human_bytes(r["storage_size_bytes"]),
                    "Index Size": _human_bytes(r["index_size_bytes"]),
                    "Indexes": r["index_count"],
                    "Compression": f"{r['compression_ratio']:.2f}x" if r["compression_ratio"] else "--",
                }
                for r in stats["collections"]
            ]
            st.dataframe(pd.DataFrame(coll_rows), width="stretch", hide_index=True)

        st.space("small")

        # Interactive Index Performance Visual (COLLSCAN vs IXSCAN)
        if comparisons:
            with st.container(border=True):
                _render_panel_header(
                    "INDEX IMPACT: EXAMINED DOCUMENTS / BUCKETS (COLLSCAN VS. IXSCAN)",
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
                    fig_idx = go.Figure()
                    fig_idx.add_trace(
                        go.Bar(
                            x=qb_df["workload"],
                            y=qb_df["before"],
                            name="Before Index (COLLSCAN / CLUSTERED)",
                            marker_color="#DC2626",
                            text=qb_df["before"],
                            textposition="outside",
                        )
                    )
                    fig_idx.add_trace(
                        go.Bar(
                            x=qb_df["workload"],
                            y=qb_df["after"],
                            name="After Compound Index (IXSCAN)",
                            marker_color="#38BDF8",
                            text=[
                                f"{a} (-{r:.0f}%)"
                                for a, r in zip(qb_df["after"], qb_df["reduction_pct"])
                            ],
                            textposition="outside",
                        )
                    )
                    fig_idx.update_layout(barmode="group")
                    _apply_isa101_chart_layout(
                        fig_idx,
                        xaxis_title="Benchmark Workload",
                        yaxis_title="Docs / Buckets Examined",
                        height=340,
                    )
                    st.plotly_chart(fig_idx, width="stretch", config=PLOTLY_CONFIG)

            st.space("small")

        # Rendered reports/benchmark_report.md
        with st.container(border=True):
            _render_panel_header("BIG DATA BENCHMARK REPORT", "reports/benchmark_report.md")
            report_md = load_benchmark_report_markdown()
            if report_md:
                st.markdown(report_md)
            else:
                st.info(
                    "Benchmark report not found. Generate it with: "
                    "python -m scripts.benchmarks.benchmark_ingest_agg"
                )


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

    print("Launch the ADMS Control Room dashboard with:\n  streamlit run src/ui/dashboard.py")
    return 0


if _is_running_in_streamlit():
    render_streamlit_app()
elif __name__ == "__main__":
    raise SystemExit(main())
