"""Tests for on-call routing, closed-loop auto-verification, SLA escalation, Telegram callbacks, and real-time loop."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock


def _run_coro(coro: Any) -> Any:
    """Drive an async coroutine to completion without requiring OS loopback sockets."""
    try:
        while True:
            coro.send(None)
    except StopIteration as stop:
        return stop.value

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
    acknowledge_incident,
    escalate_incident,
    find_incident_by_id,
    make_short_id,
    mark_fix_applied,
    process_snapshot_event,
    resolve_oncall_contacts,
)
from src.alerts.telegram_bot import (
    TelegramAlertDispatcher,
    build_callback_data,
    build_keyboard_spec,
    handle_callback_query,
)
from src.alerts.verifier import verify_active_incidents
from src.alerts.watcher import GridAlertWatcher
from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.connection import (
    get_incidents_collection,
    get_oncall_contacts_collection,
    get_risk_snapshots_collection,
)


def _seed_incident_fixture(
    mock_db: Any,
    settings: GridSettings,
    *,
    asset_id: str = "TX-RES-01-0101-01",
    opened_at: datetime,
    risk_score: float = 91.0,
) -> dict[str, Any]:
    initialize_collections(mock_db, settings)
    assets = generate_hierarchical_topology(seed=42, as_of=opened_at)
    seed_topology(mock_db, assets, settings)
    contacts = generate_oncall_contacts(assets, settings, as_of=opened_at)
    seed_oncall_contacts(mock_db, contacts, settings)

    snap = {
        "asset_id": asset_id,
        "asset_name": "Residential Transformer #1",
        "asset_type": "transformer",
        "feeder_id": "FDR11-RES-01-01-01",
        "substation_id": "SUB-RES-01",
        "zone_type": "residential",
        "window_start": opened_at - timedelta(minutes=5),
        "window_end": opened_at,
        "risk_score": risk_score,
        "risk_level": "CRITICAL",
        "risk_tier": "CRITICAL",
        "dominant_driver": "thermal_overload",
        "max_utilization_pct": 124.0,
        "max_oil_temp_c": 102.5,
        "triggered_reasons": ["Elevated load utilization at 124.0% of rated capacity"],
        "recommended_action": "Initiate immediate tie-switch load transfer.",
    }
    get_risk_snapshots_collection(mock_db, settings).insert_one(dict(snap))
    out = process_snapshot_event(mock_db, snap, settings=settings, auto_resolve_immediately=False)
    inc = find_incident_by_id(mock_db, out["incident_id"], settings)
    assert inc is not None
    return inc


def test_oncall_contacts_seeding_and_tier_routing(mock_db: Any, settings: GridSettings) -> None:
    initialize_collections(mock_db, settings)
    assets = generate_hierarchical_topology(seed=42)
    contacts = generate_oncall_contacts(assets, settings)

    res1 = seed_oncall_contacts(mock_db, contacts, settings)
    assert res1["total_contacts"] == 8  # 3 substations x 2 tiers + 2 defaults
    assert res1["tier1_count"] == 4
    assert res1["tier2_count"] == 4

    # Idempotent re-seed creates zero duplicates
    res2 = seed_oncall_contacts(mock_db, contacts, settings)
    assert res2["write_stats"]["upserted"] == 0
    assert get_oncall_contacts_collection(mock_db, settings).count_documents({}) == 8

    # Substation exact match -> Tier 1 Field Engineer vs Tier 2 Control Room Manager
    t1 = resolve_oncall_contacts(mock_db, substation_id="SUB-IND-01", zone_type="industrial", tier=1, settings=settings)
    t2 = resolve_oncall_contacts(mock_db, substation_id="SUB-IND-01", zone_type="industrial", tier=2, settings=settings)
    assert t1[0]["contact_id"] == "ONCALL-T1-SUB-IND-01"
    assert t1[0]["role"] == "Field Engineer"
    assert t1[0]["telegram_chat_id"] == settings.telegram_tier1_chat_id
    assert t2[0]["contact_id"] == "ONCALL-T2-SUB-IND-01"
    assert t2[0]["role"] == "Control Room Manager"
    assert t2[0]["telegram_chat_id"] == settings.telegram_tier2_chat_id

    # Unknown substation falls back to zone_type, unknown zone falls back to global default
    zone_fb = resolve_oncall_contacts(mock_db, substation_id="SUB-UNKNOWN", zone_type="commercial", tier=1, settings=settings)
    assert zone_fb[0]["zone_type"] == "commercial"
    global_fb = resolve_oncall_contacts(mock_db, substation_id="SUB-UNKNOWN", zone_type="unknown", tier=2, settings=settings)
    assert global_fb[0]["contact_id"] == "ONCALL-T2-DEFAULT"


def test_hysteresis_auto_resolution_and_spike_reset(mock_db: Any, settings: GridSettings) -> None:
    t0 = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
    inc = _seed_incident_fixture(mock_db, settings, opened_at=t0)
    inc_id = inc["incident_id"]
    risk_coll = get_risk_snapshots_collection(mock_db, settings)
    dispatcher = TelegramAlertDispatcher(mock_db, settings=settings, dry_run=True)

    # Mark fix applied -> VERIFYING
    assert mark_fix_applied(mock_db, inc["short_id"], "engineer-ravi", settings, now=t0 + timedelta(seconds=10)) is True
    assert find_incident_by_id(mock_db, inc_id, settings)["status"] == "VERIFYING"  # type: ignore[index]

    # Window 1 NORMAL (risk_score=22 < 45): hysteresis 1/2 -> NOT resolved yet
    t1 = t0 + timedelta(seconds=20)
    risk_coll.insert_one(
        {
            "asset_id": inc["asset_id"],
            "window_end": t1,
            "risk_score": 22.0,
            "risk_level": "NORMAL",
            "max_utilization_pct": 52.0,
            "max_oil_temp_c": 62.0,
        }
    )
    v1 = verify_active_incidents(
        mock_db, settings=settings, now=t1, on_transition=dispatcher.dispatch_verification_followup
    )
    assert v1["auto_resolved_count"] == 0
    assert v1["progressed_normal_count"] == 1
    mid = find_incident_by_id(mock_db, inc_id, settings)
    assert mid is not None and mid["status"] == "VERIFYING" and mid["consecutive_normal_windows"] == 1

    # Transient spike (risk_score=68 >= 45) within verify timeout -> resets hysteresis back to 0
    t_spike = t0 + timedelta(seconds=25)
    risk_coll.insert_one(
        {"asset_id": inc["asset_id"], "window_end": t_spike, "risk_score": 68.0, "risk_level": "HIGH"}
    )
    verify_active_incidents(mock_db, settings=settings, now=t_spike)
    after_spike = find_incident_by_id(mock_db, inc_id, settings)
    assert after_spike is not None and after_spike["consecutive_normal_windows"] == 0

    # Two fresh consecutive NORMAL windows -> auto-verified RESOLVED + Telegram confirmation
    for offset, score in [(30, 28.0), (35, 19.5)]:
        ts = t0 + timedelta(seconds=offset)
        risk_coll.insert_one(
            {
                "asset_id": inc["asset_id"],
                "window_end": ts,
                "risk_score": score,
                "risk_level": "NORMAL",
                "max_utilization_pct": 50.0,
                "max_oil_temp_c": 60.0,
            }
        )
        v_out = verify_active_incidents(
            mock_db, settings=settings, now=ts, on_transition=dispatcher.dispatch_verification_followup
        )

    assert v_out["auto_resolved_count"] == 1
    resolved = find_incident_by_id(mock_db, inc_id, settings)
    assert resolved is not None
    assert resolved["status"] == "RESOLVED"
    assert resolved["auto_verified"] is True
    assert resolved["resolved_at"] is not None
    assert len(resolved["verification_readings"]) >= 2
    assert any(m["event_type"] == "auto_resolved" for m in dispatcher.sent_messages)


def test_sla_unack_and_failed_fix_escalations(mock_db: Any, settings: GridSettings) -> None:
    t0 = datetime(2026, 12, 2, 13, 0, tzinfo=timezone.utc)
    inc_open = _seed_incident_fixture(mock_db, settings, asset_id="TX-RES-01-0101-01", opened_at=t0)
    dispatcher = TelegramAlertDispatcher(mock_db, settings=settings, dry_run=True)

    # 1. OPEN past SLA_ACK_SECONDS (60s) -> ESCALATED with escalation_level=2
    v_sla = verify_active_incidents(
        mock_db,
        settings=settings,
        now=t0 + timedelta(seconds=65),
        sla_ack_seconds=60,
        on_transition=dispatcher.dispatch_verification_followup,
    )
    assert v_sla["escalated_count"] == 1
    esc1 = find_incident_by_id(mock_db, inc_open["incident_id"], settings)
    assert esc1 is not None
    assert esc1["status"] == "ESCALATED"
    assert esc1["escalation_level"] == 2
    assert any(m["event_type"] == "sla_escalated" and m["tier"] == 2 for m in dispatcher.sent_messages)

    # 2. Failed-fix escalation: VERIFYING stays CRITICAL past VERIFY_TIMEOUT_SECONDS (45s)
    t_fix = t0 + timedelta(seconds=70)
    assert mark_fix_applied(mock_db, inc_open["incident_id"], "engineer-bob", settings, now=t_fix) is True
    assert find_incident_by_id(mock_db, inc_open["incident_id"], settings)["status"] == "VERIFYING"  # type: ignore[index]

    v_fail = verify_active_incidents(
        mock_db,
        settings=settings,
        now=t_fix + timedelta(seconds=50),
        verify_timeout_seconds=45,
        on_transition=dispatcher.dispatch_verification_followup,
    )
    assert v_fail["escalated_count"] == 1
    esc2 = find_incident_by_id(mock_db, inc_open["incident_id"], settings)
    assert esc2 is not None
    assert esc2["status"] == "ESCALATED"
    assert esc2["escalation_level"] == 2
    assert "FAILED" in (esc2.get("escalation_reason") or "")
    assert any(m["event_type"] == "verify_failed_escalated" for m in dispatcher.sent_messages)


def test_telegram_callback_handling_authorization_and_byte_limits(
    mock_db: Any, settings: GridSettings, tmp_path: Path
) -> None:
    t0 = datetime(2026, 12, 2, 14, 0, tzinfo=timezone.utc)
    inc = _seed_incident_fixture(mock_db, settings, opened_at=t0)
    short_id = inc["short_id"]

    # All inline keyboard callback_data payloads must be strictly < 64 bytes
    kb = build_keyboard_spec(inc)
    callbacks = [btn["callback_data"] for row in kb for btn in row]
    assert callbacks == [
        build_callback_data("ack", short_id),
        build_callback_data("fix", short_id),
        build_callback_data("esc", short_id),
    ]
    for cb in callbacks:
        assert len(cb.encode("utf-8")) < 64

    def _make_update(cb_data: str, user_id: int, username: str = "field_eng") -> tuple[Any, Any]:
        query = SimpleNamespace(
            data=cb_data,
            from_user=SimpleNamespace(id=user_id, username=username),
            answer=AsyncMock(),
            edit_message_text=AsyncMock(),
        )
        update = SimpleNamespace(callback_query=query, effective_user=query.from_user)
        return update, query

    # Unauthorized user rejected cleanly (still awaits query.answer)
    u_bad, q_bad = _make_update(f"ack:{short_id}", user_id=999999, username="intruder")
    res_bad = _run_coro(handle_callback_query(u_bad, None, db=mock_db, settings=settings))
    assert res_bad["ok"] is False and res_bad["reason"] == "unauthorized"
    q_bad.answer.assert_awaited_once()
    q_bad.edit_message_text.assert_not_called()
    assert find_incident_by_id(mock_db, inc["incident_id"], settings)["status"] == "OPEN"  # type: ignore[index]

    # Authorized user -> ack -> ACKNOWLEDGED
    u_ack, q_ack = _make_update(f"ack:{short_id}", user_id=100001, username="aarav")
    res_ack = _run_coro(handle_callback_query(u_ack, None, db=mock_db, settings=settings))
    assert res_ack["ok"] is True and res_ack["new_status"] == "ACKNOWLEDGED"
    q_ack.answer.assert_awaited_once()
    q_ack.edit_message_text.assert_awaited_once()

    # Authorized user -> fix -> VERIFYING
    u_fix, q_fix = _make_update(f"fix:{short_id}", user_id=100001, username="aarav")
    res_fix = _run_coro(handle_callback_query(u_fix, None, db=mock_db, settings=settings))
    assert res_fix["ok"] is True and res_fix["new_status"] == "VERIFYING"
    q_fix.answer.assert_awaited_once()
    q_fix.edit_message_text.assert_awaited_once()

    # Authorized user -> esc -> ESCALATED (Tier 2)
    u_esc, q_esc = _make_update(f"esc:{short_id}", user_id=200002, username="manager_vikram")
    res_esc = _run_coro(handle_callback_query(u_esc, None, db=mock_db, settings=settings))
    assert res_esc["ok"] is True and res_esc["new_status"] == "ESCALATED"
    assert find_incident_by_id(mock_db, inc["incident_id"], settings)["escalation_level"] == 2  # type: ignore[index]

    # Watcher dispatches Telegram alert on grid_incidents events in dry-run mode
    dispatcher = TelegramAlertDispatcher(mock_db, settings=settings, dry_run=True)
    watcher = GridAlertWatcher(
        mock_db,
        settings=settings,
        target="grid_incidents",
        checkpoint_path=tmp_path / "tg_tok.json",
        alert_log_path=None,
        telegram_dispatcher=dispatcher,
    )
    alert = watcher.handle_change(
        {
            "_id": {"_data": "tok-inc-1"},
            "operationType": "insert",
            "ns": {"db": settings.mongodb_db, "coll": "grid_incidents"},
            "fullDocument": inc,
        }
    )
    assert alert is not None and alert.get("telegram_dispatched", 0) >= 1
    assert len(dispatcher.sent_messages) == 1


def test_realtime_closed_loop_fault_injection_and_crew_repair(
    mock_db: Any, settings: GridSettings
) -> None:
    assets = ensure_realtime_bootstrap(mock_db, settings, seed=42)
    assert get_control_state(mock_db, settings)["scenario_mode"] == "normal"

    dispatcher = TelegramAlertDispatcher(mock_db, settings=settings, dry_run=True)
    base_t = datetime(2026, 12, 2, 15, 0, tzinfo=timezone.utc)

    # Cycle 1: Normal baseline -> zero incidents
    c1 = run_realtime_cycle(mock_db, assets, settings=settings, tick_time=base_t, window_minutes=1, dispatcher=dispatcher)
    assert c1["risk_level_counts"]["CRITICAL"] == 0
    assert get_incidents_collection(mock_db, settings).count_documents({}) == 0

    # Cycle 2: Dashboard injects overload fault on target feeder -> CRITICAL incidents + Telegram OPEN alerts
    set_control_state(
        mock_db,
        scenario_mode="overload_fault",
        target_feeder_id="FDR11-RES-01-01-01",
        updated_by="dashboard-demo",
        settings=settings,
    )
    c2 = run_realtime_cycle(
        mock_db, assets, settings=settings, tick_time=base_t + timedelta(minutes=2), window_minutes=1, dispatcher=dispatcher
    )
    assert c2["risk_level_counts"]["CRITICAL"] >= 1
    assert c2["new_open_alerts_dispatched"] >= 1
    active_incs = list(get_incidents_collection(mock_db, settings).find({"status": "OPEN"}, {"_id": 0}))
    assert len(active_incs) >= 1

    # Crew marks fix applied & dashboard switches control state to crew_repair
    for inc in active_incs:
        assert mark_fix_applied(mock_db, inc["incident_id"], "crew-alpha", settings, now=base_t + timedelta(minutes=2, seconds=5))
    set_control_state(mock_db, scenario_mode="crew_repair", updated_by="crew-alpha", settings=settings)

    # Two consecutive repair windows (>1 min apart so old fault readings leave the 1-min rolling window)
    c3 = run_realtime_cycle(
        mock_db, assets, settings=settings, tick_time=base_t + timedelta(minutes=4), window_minutes=1, dispatcher=dispatcher
    )
    assert c3["verification"]["auto_resolved_count"] == 0
    assert c3["verification"]["progressed_normal_count"] == len(active_incs)

    c4 = run_realtime_cycle(
        mock_db, assets, settings=settings, tick_time=base_t + timedelta(minutes=6), window_minutes=1, dispatcher=dispatcher
    )
    assert c4["verification"]["auto_resolved_count"] == len(active_incs)
    assert get_incidents_collection(mock_db, settings).count_documents({"status": "RESOLVED", "auto_verified": True}) == len(active_incs)
    assert any(m["event_type"] == "auto_resolved" for m in dispatcher.sent_messages)
