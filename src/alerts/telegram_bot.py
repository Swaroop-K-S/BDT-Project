"""Interactive Telegram Bot & Alert Dispatcher for closed-loop Grid Risk Engine.

Provides:
1. ``TelegramAlertDispatcher``: Formats and routes ``OPEN``, ``ESCALATED``, and
   auto-verified ``RESOLVED`` incident notifications to ``oncall_contacts`` Tier 1 / Tier 2
   chat IDs with compact ``<64``-byte inline keyboard callbacks (``ack:<short_id>``,
   ``fix:<short_id>``, ``esc:<short_id>``). Automatically runs in safe dry-run/console
   mode whenever ``TELEGRAM_BOT_TOKEN`` is unset.
2. ``handle_callback_query``: Async handler for ``python-telegram-bot`` inline button
   clicks that always calls ``await query.answer()``, checks sender authorization
   against ``oncall_contacts.authorized_user_ids``, updates MongoDB incident state,
   and edits the Telegram message in place with live status.
"""

from __future__ import annotations

import argparse
import html
import json
from datetime import datetime, timezone
from typing import Any

import requests
from pymongo.database import Database

from src.alerts.incident_manager import (
    acknowledge_incident,
    escalate_incident,
    find_incident_by_id,
    make_short_id,
    mark_fix_applied,
    resolve_oncall_contacts,
)
from src.config import GridSettings, get_settings
from src.db.connection import (
    close_mongo_client,
    get_database,
    get_incidents_collection,
)
from src.logging_utils import configure_logging, get_logger
from src.models import IncidentStatus

logger = get_logger(__name__)

VALID_CALLBACK_ACTIONS = frozenset({"ack", "fix", "esc"})
MAX_CALLBACK_BYTES = 64


def build_callback_data(action: str, short_id: str) -> str:
    """Construct compact ``<64``-byte Telegram ``callback_data`` (``ack:<short_id>``)."""
    if action not in VALID_CALLBACK_ACTIONS:
        raise ValueError(f"Unsupported Telegram callback action: {action!r}")
    token = short_id.strip()
    if not token:
        raise ValueError("short_id must be non-empty.")
    payload = f"{action}:{token}"
    if len(payload.encode("utf-8")) >= MAX_CALLBACK_BYTES:
        raise ValueError(
            f"Telegram callback_data {payload!r} exceeds {MAX_CALLBACK_BYTES}-byte limit."
        )
    return payload


def parse_callback_data(data: str | None) -> tuple[str, str] | None:
    """Parse ``<action>:<short_id>`` callback payload, returning None if malformed."""
    if not data or ":" not in data:
        return None
    action, short_id = data.split(":", 1)
    action = action.strip().lower()
    short_id = short_id.strip()
    if action not in VALID_CALLBACK_ACTIONS or not short_id:
        return None
    return action, short_id


def build_keyboard_spec(incident: dict[str, Any]) -> list[list[dict[str, str]]]:
    """Return raw inline-keyboard button specs appropriate for the incident's live status."""
    status = str(incident.get("status", IncidentStatus.OPEN.value))
    if status == IncidentStatus.RESOLVED.value:
        return []

    short_id = str(incident.get("short_id") or make_short_id(str(incident["incident_id"])))
    buttons: list[dict[str, str]] = []
    if status in {IncidentStatus.OPEN.value, IncidentStatus.ESCALATED.value}:
        buttons.append(
            {"text": "✅ Acknowledge", "callback_data": build_callback_data("ack", short_id)}
        )
    if status in {
        IncidentStatus.OPEN.value,
        IncidentStatus.ACKNOWLEDGED.value,
        IncidentStatus.ESCALATED.value,
    }:
        buttons.append(
            {"text": "🔧 Mark Fix Applied", "callback_data": build_callback_data("fix", short_id)}
        )
    if status != IncidentStatus.ESCALATED.value:
        buttons.append(
            {"text": "🚨 Escalate", "callback_data": build_callback_data("esc", short_id)}
        )
    elif status == IncidentStatus.ESCALATED.value:
        buttons.append(
            {"text": "🚨 Re-Escalate", "callback_data": build_callback_data("esc", short_id)}
        )

    return [buttons] if buttons else []


def build_inline_keyboard_markup(incident: dict[str, Any]) -> Any:
    """Build a ``telegram.InlineKeyboardMarkup`` (or raw dict if telegram is unavailable)."""
    rows = build_keyboard_spec(incident)
    if not rows:
        return None
    try:
        from telegram import InlineKeyboardButton, InlineKeyboardMarkup

        return InlineKeyboardMarkup(
            [
                [InlineKeyboardButton(text=b["text"], callback_data=b["callback_data"]) for b in row]
                for row in rows
            ]
        )
    except ImportError:
        return {"inline_keyboard": rows}


def format_incident_telegram_message(
    incident: dict[str, Any],
    *,
    event_type: str = "open",
    reason: str | None = None,
) -> str:
    """Format an HTML-safe Telegram alert card for incident open, escalation, or verification."""
    status = str(incident.get("status", "OPEN"))
    risk_level = str(incident.get("risk_level") or incident.get("risk_tier") or "HIGH")
    esc_level = int(incident.get("escalation_level", 1))
    incident_id = html.escape(str(incident.get("incident_id", "UNKNOWN")))
    short_id = html.escape(str(incident.get("short_id") or make_short_id(str(incident.get("incident_id", "")))))
    asset_id = html.escape(str(incident.get("asset_id", "UNKNOWN")))
    asset_name = html.escape(str(incident.get("asset_name", asset_id)))
    feeder_id = html.escape(str(incident.get("feeder_id", "UNKNOWN")))
    substation_id = html.escape(str(incident.get("substation_id", "UNKNOWN")))
    zone_type = html.escape(str(incident.get("zone_type", "unknown")))
    risk_score = float(incident.get("risk_score", 0.0))

    if event_type in {"auto_resolved", "resolved"} or status == IncidentStatus.RESOLVED.value:
        header = "✅ <b>GRID INCIDENT AUTO-VERIFIED RESOLVED</b>"
    elif event_type == "verify_failed_escalated":
        header = f"🚨 <b>FIX VERIFICATION FAILED — ESCALATED (TIER {esc_level})</b>"
    elif event_type in {"sla_escalated", "escalated"} or status == IncidentStatus.ESCALATED.value:
        header = f"🚨 <b>GRID INCIDENT ESCALATED (TIER {esc_level})</b>"
    elif status == IncidentStatus.VERIFYING.value:
        header = "🔎 <b>FIX APPLIED — VERIFYING TELEMETRY</b>"
    elif status == IncidentStatus.ACKNOWLEDGED.value:
        header = "👍 <b>GRID INCIDENT ACKNOWLEDGED</b>"
    else:
        header = f"⚡ <b>{html.escape(risk_level)} POWER GRID RISK ALERT</b>"

    lines = [
        header,
        f"<b>Incident:</b> <code>{incident_id}</code> (ref <code>{short_id}</code>)",
        f"<b>Status:</b> <code>{html.escape(status)}</code> | <b>Tier:</b> {esc_level} | <b>Risk:</b> {risk_score:.1f}/100 ({html.escape(risk_level)})",
        f"<b>Asset:</b> {asset_name} (<code>{asset_id}</code>)",
        f"<b>Location:</b> {substation_id} / {feeder_id} [{zone_type}]",
    ]

    if incident.get("acknowledged_by"):
        lines.append(f"<b>Acknowledged by:</b> {html.escape(str(incident['acknowledged_by']))}")
    if incident.get("fix_applied_by"):
        lines.append(f"<b>Fix applied by:</b> {html.escape(str(incident['fix_applied_by']))}")
    if incident.get("escalation_reason"):
        lines.append(f"<b>Escalation reason:</b> {html.escape(str(incident['escalation_reason']))}")

    reasons = incident.get("triggered_reasons")
    if isinstance(reasons, list) and reasons:
        lines.append("<b>Triggers:</b> " + html.escape("; ".join(str(r) for r in reasons[:3])))
    elif reason:
        lines.append("<b>Detail:</b> " + html.escape(reason))

    if incident.get("recommended_action") and status != IncidentStatus.RESOLVED.value:
        lines.append("<b>Action:</b> " + html.escape(str(incident["recommended_action"])))

    if incident.get("auto_verified"):
        readings = list(incident.get("verification_readings") or [])
        scores = ", ".join(f"{r.get('risk_score', 0):.1f}" for r in readings[-3:])
        lines.append(
            f"<b>Verification:</b> Confirmed NORMAL across {len(readings)} consecutive windows"
            + (f" (scores: {scores})" if scores else "")
        )

    return "\n".join(lines)


def is_user_authorized(
    user_id: int | None,
    contacts: list[dict[str, Any]],
    settings: GridSettings,
) -> bool:
    """Verify whether a Telegram user ID is authorized to execute incident actions."""
    if user_id is None:
        return False
    allowed: set[int] = set(settings.parsed_authorized_user_ids())
    for c in contacts:
        for uid in c.get("authorized_user_ids") or []:
            try:
                allowed.add(int(uid))
            except (TypeError, ValueError):
                continue
    return int(user_id) in allowed


class TelegramAlertDispatcher:
    """Dispatches formatted Telegram alerts to routed oncall_contacts (or dry-run console)."""

    def __init__(
        self,
        db: Database[dict[str, Any]],
        *,
        settings: GridSettings | None = None,
        dry_run: bool | None = None,
        timeout_seconds: float = 10.0,
    ) -> None:
        self.db = db
        self.settings = settings or get_settings()
        token_val = (
            self.settings.telegram_bot_token.get_secret_value().strip()
            if self.settings.telegram_bot_token is not None
            else ""
        )
        self._token = token_val
        self.dry_run = (not bool(token_val)) if dry_run is None else bool(dry_run)
        self.timeout_seconds = timeout_seconds
        self.sent_messages: list[dict[str, Any]] = []

    def _resolve_target_contacts(
        self, incident: dict[str, Any], event_type: str
    ) -> list[dict[str, Any]]:
        sub_id = incident.get("substation_id")
        zone = incident.get("zone_type")
        esc_level = int(incident.get("escalation_level", 1))
        is_escalation = event_type in {"sla_escalated", "verify_failed_escalated", "escalated"} or (
            str(incident.get("status")) == IncidentStatus.ESCALATED.value
        )
        is_resolution = event_type in {"auto_resolved", "resolved"} or (
            str(incident.get("status")) == IncidentStatus.RESOLVED.value
        )

        tiers: list[int]
        if is_escalation:
            tiers = [2]
        elif is_resolution and esc_level >= 2:
            tiers = [1, 2]
        else:
            tiers = [min(2, max(1, esc_level))]

        seen_chats: set[str] = set()
        routed: list[dict[str, Any]] = []
        for tier in tiers:
            for c in resolve_oncall_contacts(
                self.db,
                substation_id=sub_id,
                zone_type=zone,
                tier=tier,
                settings=self.settings,
            ):
                chat_id = str(c.get("telegram_chat_id", "")).strip()
                if chat_id and chat_id not in seen_chats:
                    seen_chats.add(chat_id)
                    routed.append(c)
        return routed

    def _send_via_api(
        self,
        chat_id: str,
        text: str,
        keyboard_rows: list[list[dict[str, str]]],
    ) -> dict[str, Any]:
        url = f"https://api.telegram.org/bot{self._token}/sendMessage"
        body: dict[str, Any] = {
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "HTML",
        }
        if keyboard_rows:
            body["reply_markup"] = {"inline_keyboard": keyboard_rows}
        resp = requests.post(url, json=body, timeout=self.timeout_seconds)
        resp.raise_for_status()
        data = resp.json()
        msg_id = (data.get("result") or {}).get("message_id")
        return {"ok": bool(data.get("ok", True)), "message_id": msg_id}

    def dispatch_incident_alert(
        self,
        incident: dict[str, Any],
        *,
        event_type: str = "open",
        reason: str | None = None,
    ) -> list[dict[str, Any]]:
        """Send (or dry-run log) a Telegram notification for an incident lifecycle event."""
        contacts = self._resolve_target_contacts(incident, event_type)
        text = format_incident_telegram_message(incident, event_type=event_type, reason=reason)
        keyboard_rows = build_keyboard_spec(incident)
        now = datetime.now(timezone.utc)

        dispatched: list[dict[str, Any]] = []
        new_refs: list[dict[str, Any]] = []

        for contact in contacts:
            chat_id = str(contact["telegram_chat_id"])
            record: dict[str, Any] = {
                "timestamp": now.isoformat(),
                "incident_id": incident.get("incident_id"),
                "short_id": incident.get("short_id"),
                "event_type": event_type,
                "status": incident.get("status"),
                "tier": contact.get("tier", 1),
                "contact_id": contact.get("contact_id"),
                "contact_name": contact.get("name"),
                "chat_id": chat_id,
                "dry_run": self.dry_run,
                "text": text,
                "inline_keyboard": keyboard_rows,
            }

            if self.dry_run:
                record["delivered"] = True
                record["message_id"] = f"dryrun-{len(self.sent_messages) + 1}"
                logger.info(
                    "Telegram alert dispatched (dry-run mode)",
                    extra={
                        "incident_id": record["incident_id"],
                        "event_type": event_type,
                        "tier": record["tier"],
                        "chat_id": chat_id,
                        "buttons": [b["callback_data"] for row in keyboard_rows for b in row],
                    },
                )
            else:
                try:
                    api_res = self._send_via_api(chat_id, text, keyboard_rows)
                    record["delivered"] = bool(api_res.get("ok"))
                    record["message_id"] = api_res.get("message_id")
                    logger.info(
                        "Telegram alert delivered via Bot API",
                        extra={
                            "incident_id": record["incident_id"],
                            "event_type": event_type,
                            "chat_id": chat_id,
                            "message_id": record["message_id"],
                        },
                    )
                except Exception as exc:
                    record["delivered"] = False
                    record["error"] = f"{type(exc).__name__}: {exc}"
                    logger.error(
                        "Telegram Bot API send failed",
                        extra={"incident_id": record["incident_id"], "chat_id": chat_id, "error": record["error"]},
                    )

            self.sent_messages.append(record)
            dispatched.append(record)
            if record.get("message_id") is not None:
                new_refs.append(
                    {
                        "chat_id": chat_id,
                        "message_id": record["message_id"],
                        "tier": contact.get("tier", 1),
                        "event_type": event_type,
                        "sent_at": now.isoformat(),
                    }
                )

        if new_refs and incident.get("incident_id"):
            get_incidents_collection(self.db, self.settings).update_one(
                {"incident_id": incident["incident_id"]},
                {"$push": {"telegram_message_refs": {"$each": new_refs}}},
            )

        return dispatched

    def dispatch_verification_followup(self, transition_event: dict[str, Any]) -> list[dict[str, Any]]:
        """Callback hook for ``verify_active_incidents(..., on_transition=...)``."""
        incident = transition_event.get("incident")
        if not isinstance(incident, dict):
            return []
        return self.dispatch_incident_alert(
            incident,
            event_type=str(transition_event.get("event", "updated")),
            reason=transition_event.get("reason"),
        )


# --------------------------------------------------------------------------------------
# Interactive Inline Callback Handler (python-telegram-bot v20+ async)
# --------------------------------------------------------------------------------------


async def handle_callback_query(
    update: Any,
    context: Any,
    *,
    db: Database[dict[str, Any]],
    settings: GridSettings | None = None,
) -> dict[str, Any]:
    """Handle Telegram inline keyboard callbacks (``ack:<id>``, ``fix:<id>``, ``esc:<id>``).

    Always awaits ``query.answer()``, verifies sender authorization against
    ``oncall_contacts``, updates MongoDB incident state, and edits the Telegram
    message in place with live status.
    """
    cfg = settings or get_settings()
    query = getattr(update, "callback_query", None)
    if query is None:
        return {"ok": False, "reason": "missing_callback_query"}

    parsed = parse_callback_data(getattr(query, "data", None))
    if parsed is None:
        await query.answer("Invalid incident action payload.", show_alert=True)
        return {"ok": False, "reason": "invalid_callback_data"}

    action, short_id = parsed
    incident = find_incident_by_id(db, short_id, cfg)
    if incident is None:
        await query.answer("Incident not found or already archived.", show_alert=True)
        return {"ok": False, "reason": "incident_not_found", "short_id": short_id}

    user = getattr(update, "effective_user", None) or getattr(query, "from_user", None)
    user_id = getattr(user, "id", None)
    username = getattr(user, "username", None) or getattr(user, "full_name", None) or f"tg:{user_id}"

    # Collect authorized user IDs across both Tier 1 & Tier 2 contacts for this incident
    contacts = resolve_oncall_contacts(
        db,
        substation_id=incident.get("substation_id"),
        zone_type=incident.get("zone_type"),
        tier=1,
        settings=cfg,
    ) + resolve_oncall_contacts(
        db,
        substation_id=incident.get("substation_id"),
        zone_type=incident.get("zone_type"),
        tier=2,
        settings=cfg,
    )

    if not is_user_authorized(user_id, contacts, cfg):
        await query.answer("Unauthorized: your Telegram ID is not on the on-call roster.", show_alert=True)
        logger.warning(
            "Rejected unauthorized Telegram callback",
            extra={"user_id": user_id, "action": action, "incident_id": incident["incident_id"]},
        )
        return {"ok": False, "reason": "unauthorized", "user_id": user_id}

    operator_label = f"telegram:@{username}" if not str(username).startswith("tg:") else str(username)
    changed = False
    toast = ""
    if action == "ack":
        changed = acknowledge_incident(db, incident["incident_id"], operator_label, cfg)
        toast = "Incident acknowledged." if changed else "Already acknowledged or resolved."
    elif action == "fix":
        changed = mark_fix_applied(db, incident["incident_id"], operator_label, cfg)
        toast = (
            "Marked Fix Applied -> VERIFYING telemetry."
            if changed
            else "Cannot mark fix in current state."
        )
    elif action == "esc":
        changed = escalate_incident(
            db,
            incident["incident_id"],
            operator_label,
            reason="Escalated via Telegram button",
            settings=cfg,
            target_tier=2,
        )
        toast = "Escalated to Tier 2 Control Room Manager." if changed else "Incident already resolved."

    await query.answer(toast, show_alert=not changed)

    refreshed = find_incident_by_id(db, incident["incident_id"], cfg) or incident
    updated_text = format_incident_telegram_message(
        refreshed,
        event_type="escalated" if action == "esc" else str(refreshed.get("status", "open")).lower(),
    )
    updated_markup = build_inline_keyboard_markup(refreshed)
    try:
        await query.edit_message_text(
            text=updated_text,
            parse_mode="HTML",
            reply_markup=updated_markup,
        )
    except Exception as exc:
        logger.warning(
            "Could not edit Telegram message after callback",
            extra={"incident_id": refreshed["incident_id"], "reason": str(exc)},
        )

    return {
        "ok": True,
        "changed": changed,
        "action": action,
        "incident_id": refreshed["incident_id"],
        "new_status": refreshed.get("status"),
        "operator": operator_label,
    }


def build_telegram_application(
    db: Database[dict[str, Any]],
    settings: GridSettings | None = None,
) -> Any:
    """Build a runnable ``python-telegram-bot`` Application wired to MongoDB callbacks."""
    cfg = settings or get_settings()
    token = (
        cfg.telegram_bot_token.get_secret_value().strip()
        if cfg.telegram_bot_token is not None
        else ""
    )
    if not token:
        raise RuntimeError(
            "TELEGRAM_BOT_TOKEN is not configured. Set it in .env or run with --dry-run."
        )

    from telegram.ext import ApplicationBuilder, CallbackQueryHandler, CommandHandler

    app = ApplicationBuilder().token(token).build()

    async def _on_callback(update: Any, context: Any) -> None:
        await handle_callback_query(update, context, db=db, settings=cfg)

    async def _on_status(update: Any, _context: Any) -> None:
        active = get_incidents_collection(db, cfg).count_documents(
            {"status": {"$in": ["OPEN", "ACKNOWLEDGED", "VERIFYING", "ESCALATED"]}}
        )
        if update.message:
            await update.message.reply_text(
                f"Grid Risk Engine online. Active incidents: {active}."
            )

    app.add_handler(CallbackQueryHandler(_on_callback))
    app.add_handler(CommandHandler("status", _on_status))
    return app


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the interactive Grid Risk Engine Telegram bot or test dry-run dispatch."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate formatting, <64B inline callbacks, and dry-run dispatch without live Telegram.",
    )
    parser.add_argument("--in-memory", action="store_true", help="Use in-memory mongomock for --dry-run.")
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)

    mock_client: Any = None
    try:
        if args.in_memory:
            import mongomock

            mock_client = mongomock.MongoClient(tz_aware=True)
            db = mock_client[settings.mongodb_db]
        else:
            db = get_database(settings)

        if args.dry_run or settings.telegram_bot_token is None:
            dispatcher = TelegramAlertDispatcher(db, settings=settings, dry_run=True)
            sample = {
                "incident_id": "INC-TX-RES-01-0101-01-20261202",
                "short_id": make_short_id("INC-TX-RES-01-0101-01-20261202"),
                "asset_id": "TX-RES-01-0101-01",
                "asset_name": "Residential Transformer #1",
                "feeder_id": "FDR11-RES-01-01-01",
                "substation_id": "SUB-RES-01",
                "zone_type": "residential",
                "status": "OPEN",
                "risk_level": "CRITICAL",
                "risk_score": 92.5,
                "escalation_level": 1,
                "triggered_reasons": ["Elevated load utilization at 118.4% of rated capacity"],
                "recommended_action": "Initiate immediate load shifting via tie-switch reconfiguration.",
            }
            sent = dispatcher.dispatch_incident_alert(sample, event_type="open")
            print(json.dumps({"dry_run": True, "dispatched": sent}, indent=2, default=str))
            return 0

        app = build_telegram_application(db, settings)
        logger.info("Starting Telegram interactive bot polling loop")
        app.run_polling()
        return 0
    finally:
        if mock_client is not None:
            mock_client.close()
        else:
            close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
