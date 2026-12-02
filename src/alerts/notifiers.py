"""Pluggable multi-channel alert notifiers (ntfy phone push, optional SMTP Email, Console dry-run).

Implements a clean ``AlertNotifier`` interface with:
- ``NtfyNotifier``: Sends HTTP POST push alerts to ``NTFY_BASE_URL`` with ``Title``,
  ``Priority`` (``high`` / ``urgent`` / ``default``), ``Tags`` (``rotating_light`` /
  ``white_check_mark``), and ``Actions`` HTTP POST buttons (``Acknowledge``,
  ``Mark Fix Applied``) targeting ``ACTION_API_BASE_URL`` with ``X-Grid-Token``.
- ``EmailNotifier``: Optional SMTP sender (skipped cleanly when ``SMTP_HOST`` /
  ``SMTP_USER`` are unset) for Tier-2 escalations and audit trails.
- ``ConsoleNotifier``: Local/CI dry-run notifier with zero external network calls.
- ``CompositeAlertDispatcher``: Routes incident events to ``oncall_contacts`` across
  configured notifiers.
"""

from __future__ import annotations

import argparse
import json
import smtplib
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from email.message import EmailMessage
from typing import Any
from urllib.parse import quote

import requests
from pymongo.database import Database

from src.alerts.incident_manager import resolve_oncall_contacts
from src.config import GridSettings, get_settings
from src.logging_utils import configure_logging, get_logger
from src.models import IncidentStatus

logger = get_logger(__name__)


def _is_resolved_event(incident: dict[str, Any], event_type: str) -> bool:
    return (
        event_type in {"auto_resolved", "resolved"}
        or str(incident.get("status", "")).upper() == IncidentStatus.RESOLVED.value
    )


def _is_escalated_event(incident: dict[str, Any], event_type: str) -> bool:
    return (
        event_type in {"sla_escalated", "verify_failed_escalated", "escalated"}
        or str(incident.get("status", "")).upper() == IncidentStatus.ESCALATED.value
    )


def format_notification_title(incident: dict[str, Any], event_type: str = "open") -> str:
    """Build a concise notification title for push & email subjects."""
    asset_id = str(incident.get("asset_id", "UNKNOWN"))
    risk_level = str(incident.get("risk_level") or incident.get("risk_tier") or "HIGH").upper()
    esc_level = int(incident.get("escalation_level", 1))

    if _is_resolved_event(incident, event_type):
        return f"RESOLVED (Auto-Verified): {asset_id} returned to NORMAL"
    if event_type == "verify_failed_escalated":
        return f"ESCALATED (Tier {esc_level}): Fix Verification Failed on {asset_id}"
    if _is_escalated_event(incident, event_type):
        return f"ESCALATED (Tier {esc_level}): {risk_level} Grid Incident on {asset_id}"
    return f"{risk_level} Grid Risk Alert: {asset_id}"


def format_notification_body(
    incident: dict[str, Any],
    *,
    event_type: str = "open",
    reason: str | None = None,
) -> str:
    """Build a clean plain-text alert body for ntfy push, SMTP email, and console output."""
    incident_id = str(incident.get("incident_id", "UNKNOWN"))
    status = str(incident.get("status", "OPEN"))
    risk_level = str(incident.get("risk_level") or incident.get("risk_tier") or "HIGH")
    risk_score = float(incident.get("risk_score", 0.0))
    esc_level = int(incident.get("escalation_level", 1))

    lines = [
        f"Incident: {incident_id}",
        f"Status: {status} | Tier: {esc_level} | Risk: {risk_score:.1f}/100 ({risk_level})",
        f"Asset: {incident.get('asset_name', incident.get('asset_id'))} ({incident.get('asset_id')})",
        f"Location: {incident.get('substation_id')} / {incident.get('feeder_id')} [{incident.get('zone_type')}]",
    ]
    reasons = incident.get("triggered_reasons")
    if isinstance(reasons, list) and reasons:
        lines.append("Triggers: " + "; ".join(str(r) for r in reasons[:3]))
    if reason:
        lines.append(f"Detail: {reason}")
    if incident.get("escalation_reason"):
        lines.append(f"Escalation: {incident['escalation_reason']}")
    if incident.get("recommended_action") and not _is_resolved_event(incident, event_type):
        lines.append(f"Recommended Action: {incident['recommended_action']}")
    if incident.get("auto_verified"):
        readings = list(incident.get("verification_readings") or [])
        scores = ", ".join(f"{r.get('risk_score', 0):.1f}" for r in readings[-3:])
        lines.append(
            f"Auto-Verification: Confirmed NORMAL across {len(readings)} consecutive windows"
            + (f" (scores: {scores})" if scores else "")
        )
    return "\n".join(lines)


class AlertNotifier(ABC):
    """Abstract base interface for pluggable Grid Risk Engine alert channels."""

    channel: str = "base"

    @abstractmethod
    def send(
        self,
        incident: dict[str, Any],
        contact: dict[str, Any],
        *,
        event_type: str = "open",
        reason: str | None = None,
    ) -> dict[str, Any]:
        """Deliver a single notification to a routed on-call contact."""


class ConsoleNotifier(AlertNotifier):
    """Dry-run / local / CI notifier that logs structured alert payloads without network calls."""

    channel = "console"

    def __init__(self) -> None:
        self.records: list[dict[str, Any]] = []

    def send(
        self,
        incident: dict[str, Any],
        contact: dict[str, Any],
        *,
        event_type: str = "open",
        reason: str | None = None,
    ) -> dict[str, Any]:
        title = format_notification_title(incident, event_type)
        body = format_notification_body(incident, event_type=event_type, reason=reason)
        record = {
            "channel": self.channel,
            "delivered": True,
            "dry_run": True,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "incident_id": incident.get("incident_id"),
            "event_type": event_type,
            "tier": contact.get("tier", 1),
            "contact_id": contact.get("contact_id"),
            "ntfy_topic": contact.get("ntfy_topic"),
            "email": contact.get("email"),
            "title": title,
            "body": body,
        }
        self.records.append(record)
        logger.info(
            "Console alert notification (dry-run)",
            extra={
                "incident_id": record["incident_id"],
                "event_type": event_type,
                "tier": record["tier"],
                "title": title,
                "ntfy_topic": record["ntfy_topic"],
            },
        )
        return record


class NtfyNotifier(AlertNotifier):
    """Native phone push notifier using ntfy HTTP POST with interactive Action buttons."""

    channel = "ntfy"

    def __init__(
        self,
        settings: GridSettings | None = None,
        *,
        dry_run: bool = False,
        timeout_seconds: float = 8.0,
    ) -> None:
        self.settings = settings or get_settings()
        self.dry_run = dry_run
        self.timeout_seconds = timeout_seconds

    def resolve_priority(self, incident: dict[str, Any], event_type: str) -> str:
        """Map incident severity/lifecycle to ntfy Priority (urgent / high / default)."""
        if _is_resolved_event(incident, event_type):
            return "default"
        risk_level = str(incident.get("risk_level") or incident.get("risk_tier") or "HIGH").upper()
        if risk_level == "CRITICAL" or _is_escalated_event(incident, event_type):
            return "urgent"
        if risk_level == "HIGH":
            return "high"
        return "default"

    def resolve_tags(self, incident: dict[str, Any], event_type: str) -> str:
        """Map incident lifecycle to ntfy emoji tags."""
        if _is_resolved_event(incident, event_type):
            return "white_check_mark"
        if _is_escalated_event(incident, event_type):
            return "rotating_light,warning"
        return "rotating_light,zap"

    def build_actions_header(self, incident: dict[str, Any], event_type: str) -> str | None:
        """Construct ntfy ``Actions`` header with HTTP POST buttons carrying ``X-Grid-Token``."""
        if _is_resolved_event(incident, event_type):
            return None
        incident_id = str(incident.get("incident_id", "")).strip()
        if not incident_id:
            return None
        base_url = self.settings.action_api_base_url.rstrip("/")
        token = self.settings.action_api_token.get_secret_value().strip()
        encoded_id = quote(incident_id, safe="")
        ack_url = f"{base_url}/incidents/{encoded_id}/ack"
        fix_url = f"{base_url}/incidents/{encoded_id}/mark-fixed"

        actions = [
            f"http, Acknowledge, {ack_url}, method=POST, headers.X-Grid-Token={token}, clear=false",
            f"http, Mark Fix Applied, {fix_url}, method=POST, headers.X-Grid-Token={token}, clear=false",
        ]
        return "; ".join(actions)

    def build_request(
        self,
        incident: dict[str, Any],
        contact: dict[str, Any],
        *,
        event_type: str = "open",
        reason: str | None = None,
    ) -> tuple[str, dict[str, str], str]:
        """Build ``(url, headers, body)`` for an ntfy HTTP POST push notification."""
        topic = str(
            contact.get("ntfy_topic")
            or (
                self.settings.ntfy_tier2_topic
                if int(contact.get("tier", 1)) >= 2
                else self.settings.ntfy_tier1_topic
            )
        ).strip()
        url = f"{self.settings.ntfy_base_url.rstrip('/')}/{topic}"
        headers: dict[str, str] = {
            "Title": format_notification_title(incident, event_type),
            "Priority": self.resolve_priority(incident, event_type),
            "Tags": self.resolve_tags(incident, event_type),
        }
        actions_hdr = self.build_actions_header(incident, event_type)
        if actions_hdr:
            headers["Actions"] = actions_hdr
        body = format_notification_body(incident, event_type=event_type, reason=reason)
        return url, headers, body

    def send(
        self,
        incident: dict[str, Any],
        contact: dict[str, Any],
        *,
        event_type: str = "open",
        reason: str | None = None,
    ) -> dict[str, Any]:
        url, headers, body = self.build_request(
            incident, contact, event_type=event_type, reason=reason
        )
        redacted_headers = {
            k: ("***REDACTED_ACTIONS***" if k == "Actions" else v) for k, v in headers.items()
        }
        record: dict[str, Any] = {
            "channel": self.channel,
            "url": url,
            "title": headers["Title"],
            "priority": headers["Priority"],
            "tags": headers["Tags"],
            "has_actions": "Actions" in headers,
            "incident_id": incident.get("incident_id"),
            "event_type": event_type,
            "tier": contact.get("tier", 1),
            "dry_run": self.dry_run,
        }

        if self.dry_run:
            record["delivered"] = True
            logger.info(
                "ntfy push prepared (dry-run)",
                extra={"url": url, "headers": redacted_headers, "incident_id": record["incident_id"]},
            )
            return record

        try:
            resp = requests.post(
                url,
                data=body.encode("utf-8"),
                headers=headers,
                timeout=self.timeout_seconds,
            )
            resp.raise_for_status()
            record["delivered"] = True
            record["status_code"] = resp.status_code
            logger.info(
                "ntfy push notification delivered",
                extra={"url": url, "status_code": resp.status_code, "incident_id": record["incident_id"]},
            )
        except Exception as exc:
            record["delivered"] = False
            record["error"] = f"{type(exc).__name__}: {exc}"
            logger.error(
                "ntfy push delivery failed",
                extra={"url": url, "incident_id": record["incident_id"], "error": record["error"]},
            )
        return record


class EmailNotifier(AlertNotifier):
    """Optional SMTP Email notifier for Tier-2 escalations and audit logs (skips if unconfigured)."""

    channel = "email"

    def __init__(
        self,
        settings: GridSettings | None = None,
        *,
        dry_run: bool = False,
        only_escalations_and_audit: bool = True,
        timeout_seconds: float = 10.0,
    ) -> None:
        self.settings = settings or get_settings()
        self.dry_run = dry_run
        self.only_escalations_and_audit = only_escalations_and_audit
        self.timeout_seconds = timeout_seconds

    def is_configured(self) -> bool:
        return bool(self.settings.smtp_host.strip() and self.settings.smtp_user.strip())

    def send(
        self,
        incident: dict[str, Any],
        contact: dict[str, Any],
        *,
        event_type: str = "open",
        reason: str | None = None,
    ) -> dict[str, Any]:
        recipient = str(contact.get("email") or "").strip()
        record: dict[str, Any] = {
            "channel": self.channel,
            "incident_id": incident.get("incident_id"),
            "event_type": event_type,
            "tier": contact.get("tier", 1),
            "recipient": recipient,
            "dry_run": self.dry_run,
        }

        if (
            self.only_escalations_and_audit
            and not _is_escalated_event(incident, event_type)
            and not _is_resolved_event(incident, event_type)
            and int(contact.get("tier", 1)) < 2
        ):
            record["delivered"] = False
            record["skipped"] = True
            record["reason"] = "non_escalation_tier1_event"
            return record

        if not recipient:
            record["delivered"] = False
            record["skipped"] = True
            record["reason"] = "missing_recipient_email"
            return record

        if not self.is_configured():
            record["delivered"] = False
            record["skipped"] = True
            record["reason"] = "smtp_unconfigured"
            logger.debug(
                "SMTP unconfigured; skipping email notification cleanly",
                extra={"incident_id": record["incident_id"], "recipient": recipient},
            )
            return record

        subject = f"[Grid Risk Engine] {format_notification_title(incident, event_type)}"
        body = format_notification_body(incident, event_type=event_type, reason=reason)
        record["subject"] = subject

        if self.dry_run:
            record["delivered"] = True
            record["skipped"] = False
            logger.info("Email notification prepared (dry-run)", extra=record)
            return record

        msg = EmailMessage()
        msg["Subject"] = subject
        msg["From"] = self.settings.smtp_from
        msg["To"] = recipient
        msg.set_content(body)

        try:
            with smtplib.SMTP(
                self.settings.smtp_host.strip(),
                self.settings.smtp_port,
                timeout=self.timeout_seconds,
            ) as smtp:
                smtp.ehlo()
                if self.settings.smtp_port in {587, 25}:
                    try:
                        smtp.starttls()
                        smtp.ehlo()
                    except smtplib.SMTPException:
                        pass
                pwd = (
                    self.settings.smtp_password.get_secret_value()
                    if self.settings.smtp_password is not None
                    else ""
                )
                if self.settings.smtp_user.strip() and pwd:
                    smtp.login(self.settings.smtp_user.strip(), pwd)
                smtp.send_message(msg)
            record["delivered"] = True
            record["skipped"] = False
            logger.info("SMTP email alert delivered", extra={"incident_id": record["incident_id"], "recipient": recipient})
        except Exception as exc:
            record["delivered"] = False
            record["skipped"] = False
            record["error"] = f"{type(exc).__name__}: {exc}"
            logger.error("SMTP email delivery failed", extra={"incident_id": record["incident_id"], "error": record["error"]})
        return record


class CompositeAlertDispatcher:
    """Routes incident alerts to ``oncall_contacts`` across ntfy, optional Email, and Console."""

    def __init__(
        self,
        db: Database[dict[str, Any]],
        *,
        settings: GridSettings | None = None,
        notifiers: list[AlertNotifier] | None = None,
        dry_run: bool | None = None,
    ) -> None:
        self.db = db
        self.settings = settings or get_settings()
        effective_dry_run = (not self.settings.ntfy_enabled) if dry_run is None else bool(dry_run)
        self.dry_run = effective_dry_run
        if notifiers is not None:
            self.notifiers: list[AlertNotifier] = list(notifiers)
        else:
            if effective_dry_run:
                self.notifiers = [
                    ConsoleNotifier(),
                    NtfyNotifier(self.settings, dry_run=True),
                    EmailNotifier(self.settings, dry_run=True),
                ]
            else:
                self.notifiers = [
                    NtfyNotifier(self.settings, dry_run=False),
                    EmailNotifier(self.settings, dry_run=False),
                ]
        self.sent_records: list[dict[str, Any]] = []

    def _resolve_contacts(self, incident: dict[str, Any], event_type: str) -> list[dict[str, Any]]:
        sub_id = incident.get("substation_id")
        zone = incident.get("zone_type")
        esc_level = int(incident.get("escalation_level", 1))
        if _is_escalated_event(incident, event_type):
            tiers = [2]
        elif _is_resolved_event(incident, event_type) and esc_level >= 2:
            tiers = [1, 2]
        else:
            tiers = [min(2, max(1, esc_level))]

        seen: set[str] = set()
        contacts: list[dict[str, Any]] = []
        for tier in tiers:
            for c in resolve_oncall_contacts(
                self.db,
                substation_id=sub_id,
                zone_type=zone,
                tier=tier,
                settings=self.settings,
            ):
                cid = str(c.get("contact_id", ""))
                if cid not in seen:
                    seen.add(cid)
                    contacts.append(c)
        return contacts

    def dispatch_incident_alert(
        self,
        incident: dict[str, Any],
        *,
        event_type: str = "open",
        reason: str | None = None,
    ) -> list[dict[str, Any]]:
        """Dispatch an incident notification to all routed contacts across enabled notifiers."""
        contacts = self._resolve_contacts(incident, event_type)
        results: list[dict[str, Any]] = []
        for contact in contacts:
            for notifier in self.notifiers:
                res = notifier.send(incident, contact, event_type=event_type, reason=reason)
                self.sent_records.append(res)
                results.append(res)
        return results

    def dispatch_verification_followup(self, transition_event: dict[str, Any]) -> list[dict[str, Any]]:
        """Hook compatible with ``verify_active_incidents(..., on_transition=...)``."""
        incident = transition_event.get("incident")
        if not isinstance(incident, dict):
            return []
        return self.dispatch_incident_alert(
            incident,
            event_type=str(transition_event.get("event", "updated")),
            reason=transition_event.get("reason"),
        )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Test pluggable Grid Risk Engine multi-channel notifiers (ntfy / Email / Console)."
    )
    parser.add_argument("--dry-run", action="store_true", help="Preview payloads without network calls.")
    parser.add_argument(
        "--event-type",
        choices=["open", "escalated", "auto_resolved"],
        default="open",
        help="Sample incident lifecycle event to preview.",
    )
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)

    status_map = {"open": "OPEN", "escalated": "ESCALATED", "auto_resolved": "RESOLVED"}
    sample_incident = {
        "incident_id": "INC-TX-RES-01-0101-01-20261202",
        "asset_id": "TX-RES-01-0101-01",
        "asset_name": "Residential Transformer #1",
        "feeder_id": "FDR11-RES-01-01-01",
        "substation_id": "SUB-RES-01",
        "zone_type": "residential",
        "status": status_map[args.event_type],
        "risk_level": "NORMAL" if args.event_type == "auto_resolved" else "CRITICAL",
        "risk_score": 18.5 if args.event_type == "auto_resolved" else 94.2,
        "escalation_level": 2 if args.event_type == "escalated" else 1,
        "auto_verified": args.event_type == "auto_resolved",
        "triggered_reasons": ["Elevated load utilization at 124.0% of rated capacity"],
        "recommended_action": "Initiate immediate load transfer via tie switch.",
    }
    sample_contact = {
        "contact_id": "ONCALL-T1-SUB-RES-01",
        "tier": 2 if args.event_type == "escalated" else 1,
        "name": "Rohan Nair",
        "role": "Control Room Manager" if args.event_type == "escalated" else "Field Engineer",
        "ntfy_topic": settings.ntfy_tier2_topic if args.event_type == "escalated" else settings.ntfy_tier1_topic,
        "email": settings.oncall_tier2_email if args.event_type == "escalated" else settings.oncall_tier1_email,
    }
    dry = args.dry_run or not settings.ntfy_enabled
    results = [
        ConsoleNotifier().send(sample_incident, sample_contact, event_type=args.event_type),
        NtfyNotifier(settings, dry_run=dry).send(sample_incident, sample_contact, event_type=args.event_type),
        EmailNotifier(settings, dry_run=dry).send(sample_incident, sample_contact, event_type=args.event_type),
    ]
    print(json.dumps({"dry_run": dry, "dispatched": results}, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
