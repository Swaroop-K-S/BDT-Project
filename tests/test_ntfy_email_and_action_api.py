"""Tests for ntfy phone push notifier, optional SMTP Email, Console dry-run, and FastAPI Action API."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

from pydantic import SecretStr

from scripts.seed_topology import (
    generate_hierarchical_topology,
    generate_oncall_contacts,
    seed_oncall_contacts,
    seed_topology,
)
from src.alerts.action_api import create_action_api_app
from src.alerts.incident_manager import (
    find_incident_by_id,
    mark_fix_applied,
    process_snapshot_event,
    resolve_oncall_contacts,
)
from src.alerts.notifiers import (
    CompositeAlertDispatcher,
    ConsoleNotifier,
    EmailNotifier,
    NtfyNotifier,
)
from src.alerts.verifier import verify_active_incidents
from src.alerts.watcher import GridAlertWatcher
from src.config import GridSettings
from src.db.collections import initialize_collections
from src.db.connection import get_risk_snapshots_collection


def _asgi_request(
    app: Any,
    method: str,
    path: str,
    *,
    headers: dict[str, str] | None = None,
    query_string: str = "",
) -> tuple[int, dict[str, Any]]:
    """Invoke a FastAPI ASGI app synchronously without requiring OS loopback sockets."""
    raw_headers = [
        (k.lower().encode("latin-1"), v.encode("latin-1"))
        for k, v in (headers or {}).items()
    ]
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method.upper(),
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": query_string.encode("ascii"),
        "headers": raw_headers,
        "client": ("127.0.0.1", 50000),
        "server": ("127.0.0.1", 8000),
    }

    sent_status = 500
    body_chunks: list[bytes] = []

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: dict[str, Any]) -> None:
        nonlocal sent_status
        if message["type"] == "http.response.start":
            sent_status = int(message["status"])
        elif message["type"] == "http.response.body":
            body_chunks.append(message.get("body", b""))

    coro = app(scope, receive, send)
    try:
        while True:
            coro.send(None)
    except StopIteration:
        pass

    raw = b"".join(body_chunks).decode("utf-8")
    return sent_status, json.loads(raw) if raw else {}


def _seed_critical_incident(mock_db: Any, settings: GridSettings, opened_at: datetime) -> dict[str, Any]:
    initialize_collections(mock_db, settings)
    assets = generate_hierarchical_topology(seed=42, as_of=opened_at)
    seed_topology(mock_db, assets, settings)
    contacts = generate_oncall_contacts(assets, settings, as_of=opened_at)
    seed_oncall_contacts(mock_db, contacts, settings)

    snap = {
        "asset_id": "TX-RES-01-0101-01",
        "asset_name": "Residential Transformer #1",
        "asset_type": "transformer",
        "feeder_id": "FDR11-RES-01-01-01",
        "substation_id": "SUB-RES-01",
        "zone_type": "residential",
        "window_start": opened_at - timedelta(minutes=5),
        "window_end": opened_at,
        "risk_score": 93.0,
        "risk_level": "CRITICAL",
        "risk_tier": "CRITICAL",
        "dominant_driver": "thermal_overload",
        "max_utilization_pct": 126.0,
        "max_oil_temp_c": 103.0,
        "triggered_reasons": ["Elevated load utilization at 126.0% of rated capacity"],
        "recommended_action": "Initiate immediate load transfer via adjacent tie switch.",
    }
    get_risk_snapshots_collection(mock_db, settings).insert_one(dict(snap))
    out = process_snapshot_event(mock_db, snap, settings=settings, auto_resolve_immediately=False)
    inc = find_incident_by_id(mock_db, out["incident_id"], settings)
    assert inc is not None
    return inc


def test_ntfy_notifier_headers_priorities_tags_and_action_buttons(settings: GridSettings) -> None:
    cfg = settings.model_copy(
        update={
            "ntfy_base_url": "https://ntfy.example.test",
            "action_api_base_url": "https://grid-api.example.test",
            "action_api_token": SecretStr("super-secret-grid-token"),
        }
    )
    notifier = NtfyNotifier(cfg, dry_run=False)
    contact = {
        "contact_id": "ONCALL-T1-SUB-RES-01",
        "tier": 1,
        "name": "Rohan Nair",
        "ntfy_topic": "grid-sub-res-01-t1",
        "email": "rohan@example.local",
    }

    # 1. CRITICAL alert -> Priority=urgent, Tags=rotating_light,zap, Actions with X-Grid-Token
    crit_inc = {
        "incident_id": "INC-TX-RES-01-0101-01-20261202",
        "asset_id": "TX-RES-01-0101-01",
        "asset_name": "Residential Transformer #1",
        "substation_id": "SUB-RES-01",
        "feeder_id": "FDR11-RES-01-01-01",
        "zone_type": "residential",
        "status": "OPEN",
        "risk_level": "CRITICAL",
        "risk_score": 93.0,
        "escalation_level": 1,
    }
    mock_resp = MagicMock(status_code=200)
    mock_resp.raise_for_status.return_value = None
    with patch("src.alerts.notifiers.requests.post", return_value=mock_resp) as post_mock:
        res = notifier.send(crit_inc, contact, event_type="open")

    assert res["delivered"] is True
    assert res["priority"] == "urgent"
    assert "rotating_light" in res["tags"]
    assert res["has_actions"] is True

    call_url = post_mock.call_args.args[0]
    call_headers = post_mock.call_args.kwargs["headers"]
    assert call_url == "https://ntfy.example.test/grid-sub-res-01-t1"
    assert call_headers["Priority"] == "urgent"
    assert "rotating_light" in call_headers["Tags"]
    assert "Acknowledge" in call_headers["Actions"]
    assert "Mark Fix Applied" in call_headers["Actions"]
    assert "https://grid-api.example.test/incidents/INC-TX-RES-01-0101-01-20261202/ack" in call_headers["Actions"]
    assert "https://grid-api.example.test/incidents/INC-TX-RES-01-0101-01-20261202/mark-fixed" in call_headers["Actions"]
    assert "headers.X-Grid-Token=super-secret-grid-token" in call_headers["Actions"]

    # 2. HIGH alert -> Priority=high
    high_inc = {**crit_inc, "risk_level": "HIGH", "risk_score": 71.0}
    _, high_headers, _ = notifier.build_request(high_inc, contact, event_type="open")
    assert high_headers["Priority"] == "high"

    # 3. RESOLVED alert -> Priority=default, Tags=white_check_mark, no Actions buttons
    res_inc = {**crit_inc, "status": "RESOLVED", "risk_level": "NORMAL", "risk_score": 18.0, "auto_verified": True}
    _, res_headers, _ = notifier.build_request(res_inc, contact, event_type="auto_resolved")
    assert res_headers["Priority"] == "default"
    assert res_headers["Tags"] == "white_check_mark"
    assert "Actions" not in res_headers


def test_email_notifier_skips_when_unconfigured_and_sends_when_configured(
    settings: GridSettings,
) -> None:
    contact_t2 = {
        "contact_id": "ONCALL-T2-SUB-RES-01",
        "tier": 2,
        "name": "Ananya Iyer",
        "ntfy_topic": "grid-risk-manager-t2",
        "email": "manager@example.local",
    }
    esc_inc = {
        "incident_id": "INC-TX-RES-01-0101-01-20261202",
        "asset_id": "TX-RES-01-0101-01",
        "status": "ESCALATED",
        "risk_level": "CRITICAL",
        "risk_score": 94.0,
        "escalation_level": 2,
    }

    # Unconfigured SMTP skips cleanly with zero network calls
    unconfigured = EmailNotifier(settings, dry_run=False)
    r_skip = unconfigured.send(esc_inc, contact_t2, event_type="sla_escalated")
    assert r_skip["delivered"] is False and r_skip["skipped"] is True
    assert r_skip["reason"] == "smtp_unconfigured"

    # Configured SMTP sends Tier-2 escalation email cleanly (mocked smtplib.SMTP)
    smtp_cfg = settings.model_copy(
        update={
            "smtp_host": "smtp.example.local",
            "smtp_port": 587,
            "smtp_user": "alerts@example.local",
            "smtp_password": SecretStr("smtp-pass"),
        }
    )
    configured = EmailNotifier(smtp_cfg, dry_run=False)
    smtp_cm = MagicMock()
    smtp_instance = smtp_cm.__enter__.return_value
    with patch("src.alerts.notifiers.smtplib.SMTP", return_value=smtp_cm) as smtp_cls:
        r_sent = configured.send(esc_inc, contact_t2, event_type="sla_escalated")

    assert r_sent["delivered"] is True and r_sent["skipped"] is False
    smtp_cls.assert_called_once()
    smtp_instance.login.assert_called_once_with("alerts@example.local", "smtp-pass")
    smtp_instance.send_message.assert_called_once()


def test_fastapi_action_callback_api_auth_and_state_transitions(
    mock_db: Any, settings: GridSettings
) -> None:
    cfg = settings.model_copy(update={"action_api_token": SecretStr("grid-secret-123")})
    t0 = datetime(2026, 12, 2, 16, 0, tzinfo=timezone.utc)
    inc = _seed_critical_incident(mock_db, cfg, opened_at=t0)
    inc_id = inc["incident_id"]

    app = create_action_api_app(db=mock_db, settings=cfg)

    # 1. Module-level ASGI app (for `uvicorn src.alerts.action_api:app`) & health endpoint
    from src.alerts import action_api as action_api_mod

    assert action_api_mod.app is not None
    status_h, body_h = _asgi_request(app, "GET", "/health")
    assert status_h == 200 and body_h["status"] == "ok"

    # 2. Missing or invalid X-Grid-Token rejected with 401
    status_no_tok, _ = _asgi_request(app, "POST", f"/incidents/{inc_id}/ack")
    assert status_no_tok == 401
    status_bad_tok, _ = _asgi_request(
        app, "POST", f"/incidents/{inc_id}/ack", headers={"X-Grid-Token": "wrong-token"}
    )
    assert status_bad_tok == 401

    # 3. Unknown incident returns 404
    status_404, _ = _asgi_request(
        app, "POST", "/incidents/INC-DOES-NOT-EXIST/ack", headers={"X-Grid-Token": "grid-secret-123"}
    )
    assert status_404 == 404

    # 4. Valid POST /incidents/{id}/ack -> ACKNOWLEDGED
    status_ack, body_ack = _asgi_request(
        app,
        "POST",
        f"/incidents/{inc_id}/ack",
        headers={"X-Grid-Token": "grid-secret-123"},
        query_string="operator=phone-rohan",
    )
    assert status_ack == 200
    assert body_ack["ok"] is True and body_ack["changed"] is True
    assert body_ack["status"] == "ACKNOWLEDGED"
    assert body_ack["acknowledged_by"] == "phone-rohan"

    # 5. Valid POST /incidents/{id}/mark-fixed -> VERIFYING
    status_fix, body_fix = _asgi_request(
        app,
        "POST",
        f"/incidents/{inc_id}/mark-fixed",
        headers={"X-Grid-Token": "grid-secret-123"},
        query_string="operator=phone-rohan",
    )
    assert status_fix == 200
    assert body_fix["ok"] is True and body_fix["changed"] is True
    assert body_fix["status"] == "VERIFYING"
    assert find_incident_by_id(mock_db, inc_id, cfg)["status"] == "VERIFYING"  # type: ignore[index]


def test_composite_dispatcher_watcher_and_verifier_dry_run(
    mock_db: Any, settings: GridSettings, tmp_path: Path
) -> None:
    t0 = datetime(2026, 12, 2, 17, 0, tzinfo=timezone.utc)
    inc = _seed_critical_incident(mock_db, settings, opened_at=t0)

    # Confirm seeded contacts carry ntfy_topic and email
    t1 = resolve_oncall_contacts(mock_db, substation_id="SUB-RES-01", tier=1, settings=settings)
    t2 = resolve_oncall_contacts(mock_db, substation_id="SUB-RES-01", tier=2, settings=settings)
    assert t1[0]["ntfy_topic"] == settings.ntfy_tier1_topic
    assert t1[0]["email"] == settings.oncall_tier1_email
    assert t2[0]["ntfy_topic"] == settings.ntfy_tier2_topic
    assert t2[0]["email"] == settings.oncall_tier2_email

    # Dry-run CompositeAlertDispatcher executes Console + dry-run ntfy with zero network calls
    console = ConsoleNotifier()
    dispatcher = CompositeAlertDispatcher(
        mock_db,
        settings=settings,
        notifiers=[console, NtfyNotifier(settings, dry_run=True)],
        dry_run=True,
    )
    watcher = GridAlertWatcher(
        mock_db,
        settings=settings,
        target="grid_incidents",
        checkpoint_path=tmp_path / "ntfy_tok.json",
        alert_log_path=None,
        dispatch_telegram=False,
        notifier_dispatcher=dispatcher,
    )
    alert = watcher.handle_change(
        {
            "_id": {"_data": "tok-ntfy-1"},
            "operationType": "insert",
            "ns": {"db": settings.mongodb_db, "coll": "grid_incidents"},
            "fullDocument": inc,
        }
    )
    assert alert is not None and alert.get("notifiers_dispatched") == 2
    assert len(console.records) == 1

    # Failed-fix escalation triggers Tier-2 notification via verifier hook
    assert mark_fix_applied(mock_db, inc["incident_id"], "crew-1", settings, now=t0 + timedelta(seconds=5))
    v_esc = verify_active_incidents(
        mock_db,
        settings=settings,
        now=t0 + timedelta(seconds=55),
        verify_timeout_seconds=45,
        on_transition=dispatcher.dispatch_verification_followup,
    )
    assert v_esc["escalated_count"] == 1
    assert any(r["event_type"] == "verify_failed_escalated" and r["tier"] == 2 for r in console.records)
