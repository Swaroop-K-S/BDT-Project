"""Real-time MongoDB Change Stream alert worker with resume-token checkpointing & backoff.

Watches ``risk_snapshots`` (or ``grid_incidents``) for ``insert``, ``update``, and
``replace`` operations where ``fullDocument.risk_level`` is ``HIGH`` or ``CRITICAL``.
Persists BSON resume tokens atomically to a local checkpoint file so restarts do not
miss events, logs/persists alerts cleanly, and recovers from transient stream errors
with exponential backoff + jitter.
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
from pymongo import ASCENDING, ReplaceOne
from pymongo.collection import Collection
from pymongo.database import Database
from pymongo.errors import ConnectionFailure, OperationFailure, PyMongoError

from src.config import GridSettings, get_settings
from src.db.connection import (
    close_mongo_client,
    execute_idempotent_replace_bulk,
    get_database,
    get_incidents_collection,
    get_risk_snapshots_collection,
)
from src.logging_utils import configure_logging, get_logger

logger = get_logger(__name__)

WatchTarget = Literal["risk_snapshots", "grid_incidents"]
HIGH_RISK_LEVELS: tuple[str, ...] = ("HIGH", "CRITICAL")
WATCHED_OPERATIONS: tuple[str, ...] = ("insert", "update", "replace")

# MongoDB error codes for Change Stream lifecycle handling
STANDALONE_CS_UNSUPPORTED_CODE = 40573
INVALID_RESUME_TOKEN_CODES: frozenset[int] = frozenset({260, 280, 286})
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


def build_change_stream_pipeline(
    *,
    risk_levels: tuple[str, ...] = HIGH_RISK_LEVELS,
    operations: tuple[str, ...] = WATCHED_OPERATIONS,
) -> list[dict[str, Any]]:
    """Build the MongoDB Change Stream aggregation pipeline for HIGH/CRITICAL alerts.

    Includes ``replace`` alongside ``insert`` and ``update`` because ``$merge`` with
    ``whenMatched: "replace"`` emits ``replace`` events in MongoDB Change Streams.
    """
    return [
        {
            "$match": {
                "operationType": {"$in": list(operations)},
                "fullDocument.risk_level": {"$in": list(risk_levels)},
            }
        }
    ]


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
        """Remove a stale or invalidated checkpoint file."""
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
    critical_alerts: int = 0
    high_alerts: int = 0
    reconnects: int = 0
    stale_token_resets: int = 0
    incidents_synced: int = 0
    started_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    def as_dict(self) -> dict[str, Any]:
        return {
            "started_at": self.started_at,
            "events_processed": self.events_processed,
            "critical_alerts": self.critical_alerts,
            "high_alerts": self.high_alerts,
            "reconnects": self.reconnects,
            "stale_token_resets": self.stale_token_resets,
            "incidents_synced": self.incidents_synced,
        }


def format_alert_record(change: dict[str, Any], source_collection: str) -> dict[str, Any]:
    """Normalize a Change Stream event into a structured operational alert record."""
    doc = change.get("fullDocument") or {}
    return {
        "alerted_at": datetime.now(timezone.utc).isoformat(),
        "source_collection": source_collection,
        "operation_type": str(change.get("operationType", "unknown")),
        "asset_id": doc.get("asset_id"),
        "asset_name": doc.get("asset_name", doc.get("asset_id")),
        "feeder_id": doc.get("feeder_id"),
        "substation_id": doc.get("substation_id"),
        "zone_type": doc.get("zone_type"),
        "risk_level": doc.get("risk_level"),
        "risk_score": doc.get("risk_score"),
        "dominant_driver": doc.get("dominant_driver"),
        "triggered_reasons": list(doc.get("triggered_reasons") or []),
        "recommended_action": doc.get("recommended_action"),
        "window_end": doc.get("window_end"),
    }


class GridAlertWatcher:
    """Resilient Change Stream worker that checkpoints resume tokens and persists alerts."""

    def __init__(
        self,
        db: Database[dict[str, Any]],
        *,
        settings: GridSettings | None = None,
        target: WatchTarget = "risk_snapshots",
        checkpoint_path: str | Path = ".checkpoints/change_stream_resume_token.json",
        alert_log_path: str | Path | None = "reports/alerts_stream.jsonl",
        sync_incidents: bool = True,
        backoff: WatcherBackoff | None = None,
        max_consecutive_errors: int = 10,
        max_await_time_ms: int = 1000,
        sleep: Callable[[float], None] = time.sleep,
        rng: random.Random | None = None,
        on_alert: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self.db = db
        self.settings = settings or get_settings()
        self.target = target
        self.collection_name = (
            self.settings.risk_collection
            if target == "risk_snapshots"
            else self.settings.incidents_collection
        )
        self.checkpoint = ResumeTokenStore(checkpoint_path)
        self.alert_log_path = Path(alert_log_path) if alert_log_path else None
        self.sync_incidents = sync_incidents and (target == "risk_snapshots")
        self.backoff = backoff or WatcherBackoff()
        self.max_consecutive_errors = max(1, max_consecutive_errors)
        self.max_await_time_ms = max(100, max_await_time_ms)
        self._sleep = sleep
        self._rng = rng or random.Random()
        self._on_alert = on_alert
        self._stop_requested = False
        self.stats = WatcherStats()

    def request_stop(self) -> None:
        self._stop_requested = True

    def _get_watched_collection(self) -> Collection[dict[str, Any]]:
        if self.target == "risk_snapshots":
            return get_risk_snapshots_collection(db=self.db, settings=self.settings)
        return get_incidents_collection(db=self.db, settings=self.settings)

    def _persist_alert_line(self, alert: dict[str, Any]) -> None:
        if self.alert_log_path is None:
            return
        self.alert_log_path.parent.mkdir(parents=True, exist_ok=True)
        with self.alert_log_path.open("a", encoding="utf-8") as fh:
            fh.write(json_util.dumps(alert) + "\n")

    def _sync_incident_from_snapshot(self, doc: dict[str, Any]) -> None:
        """Ensure an active grid_incidents document exists when watching risk_snapshots."""
        asset_id = doc.get("asset_id")
        level = doc.get("risk_level")
        if not asset_id or level not in HIGH_RISK_LEVELS:
            return

        now = datetime.now(timezone.utc)
        win_end = doc.get("window_end") or now
        if isinstance(win_end, datetime) and win_end.tzinfo is None:
            win_end = win_end.replace(tzinfo=timezone.utc)
        day_token = win_end.strftime("%Y%m%d") if isinstance(win_end, datetime) else now.strftime("%Y%m%d")
        incident_id = f"INC-{asset_id}-{day_token}"

        inc_coll = get_incidents_collection(db=self.db, settings=self.settings)
        prior = inc_coll.find_one({"incident_id": incident_id}, {"_id": 0})
        status = prior["status"] if prior and prior.get("status") == "ACKNOWLEDGED" else "OPEN"
        opened_at = prior["opened_at"] if prior else win_end
        acknowledged_by = prior.get("acknowledged_by") if prior else None

        reasons = list(doc.get("triggered_reasons") or [])
        incident_doc = {
            "incident_id": incident_id,
            "asset_id": asset_id,
            "asset_name": doc.get("asset_name", asset_id),
            "asset_type": doc.get("asset_type", "unknown"),
            "feeder_id": doc.get("feeder_id", "UNKNOWN"),
            "substation_id": doc.get("substation_id", "UNKNOWN"),
            "zone_type": doc.get("zone_type", "unknown"),
            "incident_type": doc.get("dominant_driver", "elevated_risk"),
            "severity": "CRITICAL" if level == "CRITICAL" else "HIGH",
            "status": status,
            "risk_score": float(doc.get("risk_score", 0.0)),
            "risk_level": level,
            "risk_tier": "CRITICAL" if level == "CRITICAL" else "HIGH",
            "dominant_driver": doc.get("dominant_driver", "elevated_risk"),
            "triggered_reasons": reasons,
            "recommended_action": doc.get("recommended_action", ""),
            "summary": f"{level} alert ({float(doc.get('risk_score', 0.0)):.1f}/100) on {doc.get('asset_name', asset_id)}: "
            + "; ".join(reasons),
            "window_start": doc.get("window_start", win_end),
            "window_end": win_end,
            "opened_at": opened_at,
            "updated_at": now,
            "resolved_at": None,
            "acknowledged_by": acknowledged_by,
        }
        execute_idempotent_replace_bulk(
            inc_coll, [ReplaceOne({"incident_id": incident_id}, incident_doc, upsert=True)]
        )
        self.stats.incidents_synced += 1

    def handle_change(self, change: dict[str, Any]) -> dict[str, Any]:
        """Process one Change Stream event: log, persist alert, sync incident, checkpoint token."""
        alert = format_alert_record(change, self.collection_name)
        level = alert.get("risk_level")
        self.stats.events_processed += 1
        if level == "CRITICAL":
            self.stats.critical_alerts += 1
        elif level == "HIGH":
            self.stats.high_alerts += 1

        logger.warning("Grid risk alert received", extra=alert)
        self._persist_alert_line(alert)

        if self.sync_incidents and isinstance(change.get("fullDocument"), dict):
            self._sync_incident_from_snapshot(change["fullDocument"])

        if self._on_alert is not None:
            self._on_alert(alert)

        token = change.get("_id")
        if isinstance(token, dict):
            self.checkpoint.save(
                token,
                metadata={
                    "collection": self.collection_name,
                    "asset_id": alert.get("asset_id"),
                    "risk_level": level,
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
        pipeline = build_change_stream_pipeline()
        collection = self._get_watched_collection()
        deadline = (time.monotonic() + max_seconds) if max_seconds is not None else None
        consecutive_errors = 0

        logger.info(
            "Starting Change Stream alert worker",
            extra={
                "collection": self.collection_name,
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
            if resume_token is not None:
                watch_kwargs["resume_after"] = resume_token

            try:
                with collection.watch(pipeline, **watch_kwargs) as stream:
                    consecutive_errors = 0
                    while not self._stop_requested:
                        if deadline is not None and time.monotonic() >= deadline:
                            return self.stats
                        change = stream.try_next()
                        if change is None:
                            # Persist periodic heartbeat resume token if stream advances
                            if isinstance(stream.resume_token, dict) and resume_token is None:
                                self.checkpoint.save(
                                    stream.resume_token,
                                    metadata={"collection": self.collection_name, "heartbeat": True},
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
                            "switching to polling fallback mode",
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
                        "Saved Change Stream resume token is expired/invalidated; resetting checkpoint",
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

        return self.stats

    def _watch_poll_fallback(
        self,
        *,
        max_events: int | None,
        deadline: float | None,
        poll_interval_s: float,
    ) -> WatcherStats:
        """Timestamp-checkpointed polling fallback for standalone MongoDB servers."""
        collection = self._get_watched_collection()
        ts_field = "computed_at" if self.target == "risk_snapshots" else "updated_at"
        seen_keys: set[tuple[Any, Any]] = set()
        last_ts: datetime | None = None

        saved = self.checkpoint.load()
        if isinstance(saved, dict) and isinstance(saved.get("poll_last_ts"), datetime):
            last_ts = saved["poll_last_ts"]

        while not self._stop_requested:
            if deadline is not None and time.monotonic() >= deadline:
                break
            query: dict[str, Any] = {"risk_level": {"$in": list(HIGH_RISK_LEVELS)}}
            if last_ts is not None:
                query[ts_field] = {"$gte": last_ts}

            docs = list(collection.find(query).sort([(ts_field, ASCENDING), ("asset_id", ASCENDING)]))
            for doc in docs:
                key = (doc.get("asset_id"), doc.get("window_end"), doc.get(ts_field))
                if key in seen_keys:
                    continue
                seen_keys.add(key)
                synthetic_ts = doc.get(ts_field) or datetime.now(timezone.utc)
                change = {
                    "_id": {"poll_last_ts": synthetic_ts, "asset_id": doc.get("asset_id")},
                    "operationType": "insert",
                    "fullDocument": doc,
                }
                self.handle_change(change)
                if isinstance(synthetic_ts, datetime):
                    last_ts = synthetic_ts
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
        choices=["risk_snapshots", "grid_incidents"],
        default="risk_snapshots",
        help="Collection to watch (default: risk_snapshots).",
    )
    parser.add_argument(
        "--checkpoint-path",
        type=str,
        default=".checkpoints/change_stream_resume_token.json",
        help="Local checkpoint file storing the latest BSON resume token.",
    )
    parser.add_argument(
        "--alert-log-path",
        type=str,
        default="reports/alerts_stream.jsonl",
        help="JSONL output log for persisted alerts (pass '' to disable).",
    )
    parser.add_argument(
        "--reset-checkpoint",
        action="store_true",
        help="Clear any existing resume token before starting.",
    )
    parser.add_argument(
        "--no-incident-sync",
        action="store_true",
        help="Do not mirror risk_snapshots alerts into grid_incidents.",
    )
    parser.add_argument(
        "--poll-fallback",
        action="store_true",
        help="Automatically fall back to checkpointed polling if MongoDB is standalone (no replica set).",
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

    if args.dry_run:
        store = ResumeTokenStore(args.checkpoint_path)
        payload = {
            "dry_run": True,
            "target_collection": args.collection,
            "pipeline": build_change_stream_pipeline(),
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
            checkpoint_path=args.checkpoint_path,
            alert_log_path=args.alert_log_path or None,
            sync_incidents=not args.no_incident_sync,
        )
        if args.reset_checkpoint:
            watcher.checkpoint.clear()

        def _handle_sig(_signum: int, _frame: Any) -> None:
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
