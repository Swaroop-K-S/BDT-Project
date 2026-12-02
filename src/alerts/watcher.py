"""Real-time MongoDB Change Stream alert worker with resume-token checkpointing & backoff.

Watches ``risk_snapshots``, ``grid_incidents``, or ``both`` for ``insert``, ``update``,
and ``replace`` operations where ``fullDocument.risk_level`` (or ``risk_tier``) is
``HIGH`` or ``CRITICAL``. Persists BSON resume tokens atomically to a configurable local
checkpoint file (default ``.data/change_stream_token.json``), routes ``risk_snapshots``
events through ``src.alerts.incident_manager.process_snapshot_event()``, logs structured
alert summaries, and handles transient errors with exponential backoff and clean
SIGINT/SIGTERM shutdown.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import signal
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

from bson import json_util
from pymongo import ASCENDING
from pymongo.database import Database
from pymongo.errors import ConnectionFailure, OperationFailure, PyMongoError

from src.alerts.incident_manager import process_snapshot_event
from src.alerts.notifiers import CompositeAlertDispatcher
from src.alerts.telegram_bot import TelegramAlertDispatcher
from src.config import GridSettings, get_settings
from src.db.connection import (
    close_mongo_client,
    get_database,
    get_incidents_collection,
    get_risk_snapshots_collection,
)
from src.logging_utils import configure_logging, get_logger

logger = get_logger(__name__)

WatchTarget = Literal["risk_snapshots", "grid_incidents", "both"]
HIGH_RISK_LEVELS: tuple[str, ...] = ("HIGH", "CRITICAL")
WATCHED_OPERATIONS: tuple[str, ...] = ("insert", "update", "replace")

# MongoDB error codes for Change Stream lifecycle handling
STANDALONE_CS_UNSUPPORTED_CODE = 40573
INVALID_RESUME_TOKEN_CODES: frozenset[int] = frozenset({260, 280, 286, 40647})
RETRYABLE_STREAM_CODES: frozenset[int] = frozenset(
    {
        6,  # HostUnreachable
        7,  # HostNotFound
        50,  # MaxTimeMSExpired
        89,  # NetworkTimeout
        91,  # ShutdownInProgress
        189,  # PrimarySteppedDown
        9001,  # SocketException
        10107,  # NotWritablePrimary
        11600,  # InterruptedAtShutdown
        11602,  # InterruptedDueToReplStateChange
        13435,  # NotPrimaryNoSecondaryOk
        13436,  # NotPrimaryOrSecondary
    }
)


class ChangeStreamUnsupportedError(RuntimeError):
    """Raised when Change Streams are invoked against a standalone MongoDB server."""


INCIDENT_NOTIFY_STATUSES: tuple[str, ...] = ("OPEN", "ESCALATED", "RESOLVED")


def build_change_stream_pipeline(
    *,
    collections: tuple[str, ...] | None = None,
    risk_levels: tuple[str, ...] = HIGH_RISK_LEVELS,
    operations: tuple[str, ...] = WATCHED_OPERATIONS,
    include_incident_lifecycle: bool = False,
) -> list[dict[str, Any]]:
    """Build the MongoDB Change Stream aggregation pipeline for HIGH/CRITICAL & incident alerts.

    Includes ``replace`` alongside ``insert`` and ``update`` because ``$merge`` with
    ``whenMatched: "replace"`` emits ``replace`` events in MongoDB Change Streams.
    Matches both ``fullDocument.risk_level`` (windowed ``$setWindowFields`` runner) and
    ``fullDocument.risk_tier`` (``scripts/run_pipeline.py`` / ``src/risk/aggregator.py``).
    When ``include_incident_lifecycle=True``, also captures ``RESOLVED`` / ``ESCALATED``
    transitions on ``grid_incidents``.
    """
    or_clauses: list[dict[str, Any]] = [
        {"fullDocument.risk_level": {"$in": list(risk_levels)}},
        {"fullDocument.risk_tier": {"$in": list(risk_levels)}},
    ]
    if include_incident_lifecycle:
        or_clauses.append({"fullDocument.status": {"$in": list(INCIDENT_NOTIFY_STATUSES)}})
    match_stage: dict[str, Any] = {
        "operationType": {"$in": list(operations)},
        "$or": or_clauses,
    }
    if collections:
        match_stage["ns.coll"] = {"$in": list(collections)}
    return [{"$match": match_stage}]


def matches_alert_filter(
    change: dict[str, Any],
    *,
    collections: tuple[str, ...] | None = None,
    risk_levels: tuple[str, ...] = HIGH_RISK_LEVELS,
    operations: tuple[str, ...] = WATCHED_OPERATIONS,
    include_incident_lifecycle: bool = False,
) -> bool:
    """Client-side defensive filter mirroring ``build_change_stream_pipeline``."""
    op = change.get("operationType")
    if op not in operations:
        return False
    ns_coll = (change.get("ns") or {}).get("coll")
    if collections is not None:
        if ns_coll is not None and ns_coll not in collections:
            return False
    doc = change.get("fullDocument")
    if not isinstance(doc, dict):
        return False
    level = doc.get("risk_level") or doc.get("risk_tier")
    if level in risk_levels:
        return True
    if include_incident_lifecycle and doc.get("status") in INCIDENT_NOTIFY_STATUSES:
        return True
    return False


class ResumeTokenStore:
    """Atomic BSON-safe local checkpoint file for Change Stream resume tokens."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)

    def load(self) -> dict[str, Any] | None:
        """Load the saved BSON resume token, or return None if absent/empty."""
        if not self.path.exists():
            return None
        raw = self.path.read_text(encoding="utf-8").strip()
        if not raw:
            return None
        payload = json_util.loads(raw)
        if isinstance(payload, dict) and "resume_token" in payload:
            token = payload["resume_token"]
            return token if isinstance(token, dict) else None
        return payload if isinstance(payload, dict) else None

    def load_state(self) -> dict[str, Any]:
        """Load full checkpoint payload (including metadata), or empty dict."""
        if not self.path.exists():
            return {}
        raw = self.path.read_text(encoding="utf-8").strip()
        if not raw:
            return {}
        payload = json_util.loads(raw)
        return payload if isinstance(payload, dict) else {}

    def save(self, token: dict[str, Any], *, metadata: dict[str, Any] | None = None) -> None:
        """Atomically persist the resume token to disk using a temp file + os.replace."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload: dict[str, Any] = {
            "resume_token": token,
            "saved_at": datetime.now(timezone.utc).isoformat(),
        }
        if metadata:
            payload["metadata"] = metadata
        tmp_path = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp_path.write_text(json_util.dumps(payload, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp_path, self.path)

    def clear(self) -> None:
        """Remove a saved/stale checkpoint file."""
        if self.path.exists():
            self.path.unlink()


@dataclass
class WatcherBackoff:
    """Exponential backoff with jitter for transient Change Stream interruptions."""

    base_delay_s: float = 0.5
    max_delay_s: float = 30.0
    jitter_ratio: float = 0.25

    def delay_for(self, attempt: int, rng: random.Random) -> float:
        raw = min(self.max_delay_s, self.base_delay_s * (2 ** max(0, attempt - 1)))
        return max(0.0, raw * (1.0 + rng.uniform(-self.jitter_ratio, self.jitter_ratio)))


@dataclass
class WatcherStats:
    events_processed: int = 0
    events_skipped: int = 0
    critical_alerts: int = 0
    high_alerts: int = 0
    reconnects: int = 0
    stale_token_resets: int = 0
    incidents_routed: int = 0
    started_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    def as_dict(self) -> dict[str, Any]:
        return {
            "started_at": self.started_at,
            "events_processed": self.events_processed,
            "events_skipped": self.events_skipped,
            "critical_alerts": self.critical_alerts,
            "high_alerts": self.high_alerts,
            "reconnects": self.reconnects,
            "stale_token_resets": self.stale_token_resets,
            "incidents_routed": self.incidents_routed,
        }


def format_alert_record(change: dict[str, Any], source_collection: str) -> dict[str, Any]:
    """Normalize a Change Stream event into a structured operational alert summary."""
    doc = change.get("fullDocument") or {}
    level = doc.get("risk_level") or doc.get("risk_tier")
    return {
        "alerted_at": datetime.now(timezone.utc).isoformat(),
        "source_collection": source_collection,
        "operation_type": str(change.get("operationType", "unknown")),
        "asset_id": doc.get("asset_id"),
        "asset_name": doc.get("asset_name", doc.get("asset_id")),
        "feeder_id": doc.get("feeder_id"),
        "substation_id": doc.get("substation_id"),
        "zone_type": doc.get("zone_type"),
        "risk_level": level,
        "risk_score": doc.get("risk_score"),
        "dominant_driver": doc.get("dominant_driver"),
        "triggered_reasons": list(doc.get("triggered_reasons") or []),
        "recommended_action": doc.get("recommended_action"),
        "window_end": doc.get("window_end"),
    }


class GridAlertWatcher:
    """Resilient Change Stream worker that checkpoints resume tokens and routes alerts."""

    def __init__(
        self,
        db: Database[dict[str, Any]],
        *,
        settings: GridSettings | None = None,
        target: WatchTarget = "risk_snapshots",
        checkpoint_path: str | Path | None = None,
        alert_log_path: str | Path | None = "reports/alerts_stream.jsonl",
        route_incidents: bool = True,
        dispatch_telegram: bool = True,
        telegram_dry_run: bool | None = None,
        telegram_dispatcher: TelegramAlertDispatcher | None = None,
        dispatch_notifiers: bool = True,
        notifier_dry_run: bool | None = None,
        notifier_dispatcher: CompositeAlertDispatcher | None = None,
        backoff: WatcherBackoff | None = None,
        max_consecutive_errors: int = 10,
        max_await_time_ms: int = 1000,
        sleep: Callable[[float], None] = time.sleep,
        rng: random.Random | None = None,
        on_alert: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self.db = db
        self.settings = settings or get_settings()
        self.target: WatchTarget = target
        self.watched_collections: tuple[str, ...] = self._resolve_watched_collections()
        token_file = checkpoint_path if checkpoint_path is not None else self.settings.change_stream_token_path
        self.checkpoint = ResumeTokenStore(token_file)
        self.alert_log_path = Path(alert_log_path) if alert_log_path else None
        self.route_incidents = route_incidents
        self.dispatch_telegram = dispatch_telegram
        self.telegram_dispatcher = (
            telegram_dispatcher
            if telegram_dispatcher is not None
            else (
                TelegramAlertDispatcher(self.db, settings=self.settings, dry_run=telegram_dry_run)
                if dispatch_telegram
                else None
            )
        )
        self.notifier_dispatcher = (
            notifier_dispatcher
            if notifier_dispatcher is not None
            else (
                CompositeAlertDispatcher(self.db, settings=self.settings, dry_run=notifier_dry_run)
                if dispatch_notifiers
                else None
            )
        )
        self._dispatched_incident_states: set[tuple[str, str, int]] = set()
        self.backoff = backoff or WatcherBackoff()
        self.max_consecutive_errors = max(1, max_consecutive_errors)
        self.max_await_time_ms = max(100, max_await_time_ms)
        self._sleep = sleep
        self._rng = rng or random.Random()
        self._on_alert = on_alert
        self._stop_requested = False
        self.stats = WatcherStats()

    def _resolve_watched_collections(self) -> tuple[str, ...]:
        if self.target == "risk_snapshots":
            return (self.settings.risk_collection,)
        if self.target == "grid_incidents":
            return (self.settings.incidents_collection,)
        return (self.settings.risk_collection, self.settings.incidents_collection)

    def request_stop(self) -> None:
        """Signal the watch loop to exit cleanly after the current iteration."""
        self._stop_requested = True

    def _get_watch_target(self) -> Any:
        """Return the PyMongo Collection (single target) or Database (both targets) to watch."""
        if self.target == "risk_snapshots":
            return get_risk_snapshots_collection(db=self.db, settings=self.settings)
        if self.target == "grid_incidents":
            return get_incidents_collection(db=self.db, settings=self.settings)
        return self.db

    def _build_pipeline(self) -> list[dict[str, Any]]:
        colls = self.watched_collections if self.target == "both" else None
        include_lifecycle = self.target in {"grid_incidents", "both"}
        return build_change_stream_pipeline(
            collections=colls,
            include_incident_lifecycle=include_lifecycle,
        )

    def _persist_alert_line(self, alert: dict[str, Any]) -> None:
        if self.alert_log_path is None:
            return
        self.alert_log_path.parent.mkdir(parents=True, exist_ok=True)
        with self.alert_log_path.open("a", encoding="utf-8") as fh:
            fh.write(json_util.dumps(alert) + "\n")

    def _event_collection_name(self, change: dict[str, Any]) -> str:
        ns_coll = (change.get("ns") or {}).get("coll")
        if isinstance(ns_coll, str) and ns_coll:
            return ns_coll
        return self.watched_collections[0]

    def handle_change(self, change: dict[str, Any]) -> dict[str, Any] | None:
        """Filter, route through incident_manager, log, persist, and checkpoint one event."""
        token = change.get("_id")
        source_coll = self._event_collection_name(change)

        include_lifecycle = source_coll == self.settings.incidents_collection
        if not matches_alert_filter(
            change,
            collections=self.watched_collections,
            include_incident_lifecycle=include_lifecycle,
        ):
            self.stats.events_skipped += 1
            if isinstance(token, dict):
                self.checkpoint.save(
                    token,
                    metadata={"collection": source_coll, "skipped": True},
                )
            return None

        alert = format_alert_record(change, source_coll)
        level = alert.get("risk_level")
        self.stats.events_processed += 1
        if level == "CRITICAL":
            self.stats.critical_alerts += 1
        elif level == "HIGH":
            self.stats.high_alerts += 1

        # Route risk_snapshots alerts through existing incident_manager.py logic
        if (
            self.route_incidents
            and source_coll == self.settings.risk_collection
            and isinstance(change.get("fullDocument"), dict)
        ):
            outcome = process_snapshot_event(
                self.db,
                change["fullDocument"],
                settings=self.settings,
            )
            alert["incident_action"] = outcome.get("action")
            if outcome.get("incident_id"):
                alert["incident_id"] = outcome["incident_id"]
            if outcome.get("action") == "opened_or_updated":
                self.stats.incidents_routed += 1

        # Dispatch multi-channel (ntfy/Email/Console) + Telegram alerts on grid_incidents events
        full_doc = change.get("fullDocument")
        if (
            source_coll == self.settings.incidents_collection
            and isinstance(full_doc, dict)
            and str(full_doc.get("status", "")) in INCIDENT_NOTIFY_STATUSES
        ):
            inc_id = str(full_doc.get("incident_id") or "")
            inc_status = str(full_doc.get("status"))
            esc_lvl = int(full_doc.get("escalation_level", 1))
            dedup_key = (inc_id, inc_status, esc_lvl)
            if inc_id and dedup_key not in self._dispatched_incident_states:
                event_map = {
                    "OPEN": "open",
                    "ESCALATED": "escalated",
                    "RESOLVED": "auto_resolved" if full_doc.get("auto_verified") else "resolved",
                }
                ev_name = event_map.get(inc_status, "open")
                ev_reason = full_doc.get("escalation_reason") or full_doc.get("summary")
                if self.notifier_dispatcher is not None:
                    sent_multi = self.notifier_dispatcher.dispatch_incident_alert(
                        full_doc,
                        event_type=ev_name,
                        reason=ev_reason,
                    )
                    alert["notifiers_dispatched"] = len(sent_multi)
                if self.telegram_dispatcher is not None:
                    sent = self.telegram_dispatcher.dispatch_incident_alert(
                        full_doc,
                        event_type=ev_name,
                        reason=ev_reason,
                    )
                    alert["telegram_dispatched"] = len(sent)
                self._dispatched_incident_states.add(dedup_key)

        logger.warning("Grid risk alert triggered", extra=alert)
        self._persist_alert_line(alert)

        if self._on_alert is not None:
            self._on_alert(alert)

        if isinstance(token, dict):
            self.checkpoint.save(
                token,
                metadata={
                    "collection": source_coll,
                    "asset_id": alert.get("asset_id"),
                    "risk_level": level,
                    "incident_id": alert.get("incident_id"),
                },
            )
        return alert

    def watch(
        self,
        *,
        max_events: int | None = None,
        max_seconds: float | None = None,
        poll_fallback: bool = False,
        poll_interval_s: float = 2.0,
    ) -> WatcherStats:
        """Open the MongoDB Change Stream loop with resume tokens and exponential backoff."""
        pipeline = self._build_pipeline()
        watchable = self._get_watch_target()
        deadline = (time.monotonic() + max_seconds) if max_seconds is not None else None
        consecutive_errors = 0

        logger.info(
            "Starting Change Stream alert worker",
            extra={
                "target": self.target,
                "watched_collections": list(self.watched_collections),
                "checkpoint_path": str(self.checkpoint.path),
                "alert_log_path": str(self.alert_log_path) if self.alert_log_path else None,
            },
        )

        while not self._stop_requested:
            if deadline is not None and time.monotonic() >= deadline:
                break
            if max_events is not None and self.stats.events_processed >= max_events:
                break

            resume_token = self.checkpoint.load()
            watch_kwargs: dict[str, Any] = {
                "full_document": "updateLookup",
                "max_await_time_ms": self.max_await_time_ms,
            }
            if (
                isinstance(resume_token, dict)
                and "poll_last_ts_by_coll" not in resume_token
                and "poll_last_ts" not in resume_token
            ):
                watch_kwargs["resume_after"] = resume_token

            try:
                with watchable.watch(pipeline, **watch_kwargs) as stream:
                    consecutive_errors = 0
                    while not self._stop_requested:
                        if deadline is not None and time.monotonic() >= deadline:
                            return self.stats
                        change = stream.try_next()
                        if change is None:
                            if isinstance(stream.resume_token, dict) and resume_token is None:
                                self.checkpoint.save(
                                    stream.resume_token,
                                    metadata={
                                        "target": self.target,
                                        "heartbeat": True,
                                    },
                                )
                                resume_token = stream.resume_token
                            continue
                        self.handle_change(change)
                        if max_events is not None and self.stats.events_processed >= max_events:
                            return self.stats
            except OperationFailure as exc:
                code = exc.code if exc.code is not None else -1
                if code == STANDALONE_CS_UNSUPPORTED_CODE:
                    if poll_fallback:
                        logger.warning(
                            "MongoDB server is standalone (Change Streams require a replica set); "
                            "switching to checkpointed polling fallback",
                            extra={"code": code},
                        )
                        return self._watch_poll_fallback(
                            max_events=max_events,
                            deadline=deadline,
                            poll_interval_s=poll_interval_s,
                        )
                    raise ChangeStreamUnsupportedError(
                        "MongoDB Change Streams require a replica set (code 40573). "
                        "Start the local replica set via `docker compose up -d`, configure an Atlas "
                        "`MONGODB_URI`, or re-run with `--poll-fallback` for standalone testing."
                    ) from exc

                if code in INVALID_RESUME_TOKEN_CODES:
                    logger.warning(
                        "Saved Change Stream resume token expired/invalidated; resetting checkpoint",
                        extra={"code": code, "checkpoint_path": str(self.checkpoint.path)},
                    )
                    self.checkpoint.clear()
                    self.stats.stale_token_resets += 1
                    continue

                if code not in RETRYABLE_STREAM_CODES:
                    raise

                consecutive_errors += 1
                self.stats.reconnects += 1
                if consecutive_errors > self.max_consecutive_errors:
                    raise
                delay = self.backoff.delay_for(consecutive_errors, self._rng)
                logger.warning(
                    "Transient Change Stream OperationFailure; backing off before reconnect",
                    extra={"code": code, "attempt": consecutive_errors, "delay_s": round(delay, 3)},
                )
                self._sleep(delay)
            except (ConnectionFailure, PyMongoError) as exc:
                consecutive_errors += 1
                self.stats.reconnects += 1
                if consecutive_errors > self.max_consecutive_errors:
                    raise
                delay = self.backoff.delay_for(consecutive_errors, self._rng)
                logger.warning(
                    "Transient Change Stream connection error; backing off before reconnect",
                    extra={
                        "error": type(exc).__name__,
                        "attempt": consecutive_errors,
                        "delay_s": round(delay, 3),
                    },
                )
                self._sleep(delay)

        logger.info("Change Stream alert worker stopped cleanly", extra=self.stats.as_dict())
        return self.stats

    def _watch_poll_fallback(
        self,
        *,
        max_events: int | None,
        deadline: float | None,
        poll_interval_s: float,
    ) -> WatcherStats:
        """Timestamp-checkpointed polling fallback for standalone MongoDB servers."""
        seen_keys: set[tuple[Any, ...]] = set()
        last_ts_by_coll: dict[str, datetime] = {}

        saved = self.checkpoint.load()
        if isinstance(saved, dict):
            poll_map = saved.get("poll_last_ts_by_coll")
            if isinstance(poll_map, dict):
                for cname, ts_val in poll_map.items():
                    if isinstance(ts_val, datetime):
                        last_ts_by_coll[cname] = ts_val
            elif isinstance(saved.get("poll_last_ts"), datetime):
                last_ts_by_coll[self.watched_collections[0]] = saved["poll_last_ts"]

        while not self._stop_requested:
            if deadline is not None and time.monotonic() >= deadline:
                break

            for coll_name in self.watched_collections:
                coll = self.db[coll_name]
                ts_field = "computed_at" if coll_name == self.settings.risk_collection else "updated_at"
                query: dict[str, Any] = {
                    "$or": [
                        {"risk_level": {"$in": list(HIGH_RISK_LEVELS)}},
                        {"risk_tier": {"$in": list(HIGH_RISK_LEVELS)}},
                    ]
                }
                if coll_name in last_ts_by_coll:
                    query[ts_field] = {"$gt": last_ts_by_coll[coll_name]}

                docs = list(coll.find(query).sort([(ts_field, ASCENDING), ("asset_id", ASCENDING)]))
                for doc in docs:
                    key = (coll_name, doc.get("asset_id"), doc.get("window_end"), doc.get(ts_field))
                    if key in seen_keys:
                        continue
                    seen_keys.add(key)
                    synthetic_ts = doc.get(ts_field) or datetime.now(timezone.utc)
                    if isinstance(synthetic_ts, datetime):
                        last_ts_by_coll[coll_name] = synthetic_ts
                    change = {
                        "_id": {
                            "poll_last_ts_by_coll": dict(last_ts_by_coll),
                            "asset_id": doc.get("asset_id"),
                        },
                        "ns": {"db": self.settings.mongodb_db, "coll": coll_name},
                        "operationType": "insert",
                        "fullDocument": doc,
                    }
                    self.handle_change(change)
                    if max_events is not None and self.stats.events_processed >= max_events:
                        return self.stats

            if deadline is not None and time.monotonic() >= deadline:
                break
            self._sleep(poll_interval_s)

        return self.stats


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Real-time MongoDB Change Stream alert worker for HIGH/CRITICAL grid risk events."
    )
    parser.add_argument(
        "--collection",
        choices=["risk_snapshots", "grid_incidents", "both"],
        default="risk_snapshots",
        help="Collection(s) to watch: risk_snapshots, grid_incidents, or both (default: risk_snapshots).",
    )
    parser.add_argument(
        "--checkpoint-path",
        type=str,
        default=None,
        help="Local checkpoint file storing the BSON resume token (default: .data/change_stream_token.json).",
    )
    parser.add_argument(
        "--alert-log-path",
        type=str,
        default="reports/alerts_stream.jsonl",
        help="JSONL output log for persisted alerts (pass '' to disable).",
    )
    parser.add_argument(
        "--reset-token",
        "--reset-checkpoint",
        dest="reset_token",
        action="store_true",
        help="Clear any saved resume token before starting the Change Stream.",
    )
    parser.add_argument(
        "--no-incident-routing",
        "--no-incident-sync",
        dest="no_incident_routing",
        action="store_true",
        help="Do not route risk_snapshots alerts through incident_manager.py.",
    )
    parser.add_argument(
        "--poll-fallback",
        action="store_true",
        help="Fall back to checkpointed polling if MongoDB is standalone (no replica set).",
    )
    parser.add_argument(
        "--no-telegram",
        action="store_true",
        help="Disable Telegram alert dispatching on grid_incidents events.",
    )
    parser.add_argument(
        "--telegram-dry-run",
        action="store_true",
        help="Force Telegram dry-run console mode even if TELEGRAM_BOT_TOKEN is set.",
    )
    parser.add_argument(
        "--no-ntfy",
        action="store_true",
        help="Disable ntfy / Email / Console multi-channel alerting on grid_incidents events.",
    )
    parser.add_argument(
        "--notifier-dry-run",
        action="store_true",
        help="Force dry-run console mode for ntfy & Email notifiers.",
    )
    parser.add_argument("--max-events", type=int, default=None, help="Stop after processing N alerts.")
    parser.add_argument("--max-seconds", type=float, default=None, help="Stop after running S seconds.")
    parser.add_argument("--db-name", type=str, default=None, help="Override MONGODB_DB.")
    parser.add_argument("--dry-run", action="store_true", help="Print Change Stream pipeline and exit.")
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    if args.db_name:
        settings = settings.model_copy(update={"mongodb_db": args.db_name})
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)

    ckpt_path = args.checkpoint_path or settings.change_stream_token_path
    if args.dry_run:
        store = ResumeTokenStore(ckpt_path)
        colls = (
            (settings.risk_collection, settings.incidents_collection)
            if args.collection == "both"
            else None
        )
        payload = {
            "dry_run": True,
            "target": args.collection,
            "pipeline": build_change_stream_pipeline(collections=colls),
            "checkpoint_path": str(store.path),
            "has_saved_resume_token": store.load() is not None,
        }
        print(json.dumps(payload, indent=2, default=str))
        return 0

    try:
        db = get_database(settings)
        watcher = GridAlertWatcher(
            db,
            settings=settings,
            target=args.collection,
            checkpoint_path=ckpt_path,
            alert_log_path=args.alert_log_path or None,
            route_incidents=not args.no_incident_routing,
            dispatch_telegram=not args.no_telegram,
            telegram_dry_run=True if args.telegram_dry_run else None,
            dispatch_notifiers=not args.no_ntfy,
            notifier_dry_run=True if args.notifier_dry_run else None,
        )
        if args.reset_token:
            watcher.checkpoint.clear()
            logger.info("Cleared saved Change Stream resume token", extra={"path": str(watcher.checkpoint.path)})

        def _handle_sig(signum: int, _frame: Any) -> None:
            logger.info("Shutdown signal received; stopping Change Stream watcher", extra={"signal": signum})
            watcher.request_stop()

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                signal.signal(sig, _handle_sig)
            except (ValueError, OSError):
                pass

        stats = watcher.watch(
            max_events=args.max_events,
            max_seconds=args.max_seconds,
            poll_fallback=args.poll_fallback,
        )
        print(json.dumps(stats.as_dict(), indent=2))
        return 0
    except ChangeStreamUnsupportedError as exc:
        logger.error("Change Streams unavailable on target server", extra={"reason": str(exc)})
        print(f"ERROR: {exc}")
        return 2
    except KeyboardInterrupt:
        return 0
    finally:
        close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
