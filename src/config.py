"""Pydantic-backed configuration loaded from environment variables and .env files."""

from __future__ import annotations

import argparse
import json
from functools import lru_cache
from pathlib import Path
from typing import Any, Literal

from pydantic import AliasChoices, Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from src.logging_utils import configure_logging, get_logger

_ENV_FILE_PATH = Path(__file__).resolve().parents[1] / ".env"


class GridSettings(BaseSettings):
    """Application settings loaded from environment variables or .env."""

    model_config = SettingsConfigDict(
        env_file=str(_ENV_FILE_PATH),
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # MongoDB connection configuration (supports MONGODB_URI for Atlas or local replica set)
    mongodb_uri: SecretStr | None = Field(
        default=None,
        validation_alias=AliasChoices("MONGODB_URI", "GRID_MONGO_URI"),
        description="Optional full MongoDB URI (Atlas or local replica set) via environment.",
    )
    mongodb_host: str = Field(
        default="localhost",
        validation_alias=AliasChoices("MONGODB_HOST", "GRID_MONGO_HOST"),
        description="MongoDB hostname when MONGODB_URI is unset.",
    )
    mongodb_port: int = Field(
        default=27017,
        ge=1,
        le=65535,
        validation_alias=AliasChoices("MONGODB_PORT", "GRID_MONGO_PORT"),
        description="MongoDB port when MONGODB_URI is unset.",
    )
    mongodb_db: str = Field(
        default="grid_risk_engine",
        min_length=1,
        validation_alias=AliasChoices("MONGODB_DB", "GRID_MONGO_DB"),
        description="Target MongoDB database name.",
    )
    mongodb_replica_set: str | None = Field(
        default="rs0",
        validation_alias=AliasChoices("MONGODB_REPLICA_SET", "GRID_MONGO_REPLICA_SET"),
        description="Optional replica set name used with discrete host/port mode.",
    )
    mongodb_timeout_ms: int = Field(
        default=5000,
        ge=500,
        le=60000,
        validation_alias=AliasChoices("MONGODB_TIMEOUT_MS", "GRID_MONGO_TIMEOUT_MS"),
        description="Server selection timeout in milliseconds.",
    )

    # Collection names
    topology_collection: str = Field(
        default="grid_topology",
        min_length=1,
        validation_alias=AliasChoices("GRID_TOPOLOGY_COLLECTION", "TOPOLOGY_COLLECTION"),
    )
    telemetry_collection: str = Field(
        default="grid_telemetry",
        min_length=1,
        validation_alias=AliasChoices("GRID_TELEMETRY_COLLECTION", "TELEMETRY_COLLECTION"),
    )
    risk_collection: str = Field(
        default="risk_snapshots",
        min_length=1,
        validation_alias=AliasChoices("GRID_RISK_COLLECTION", "RISK_COLLECTION"),
    )
    incidents_collection: str = Field(
        default="grid_incidents",
        min_length=1,
        validation_alias=AliasChoices("GRID_INCIDENTS_COLLECTION", "INCIDENTS_COLLECTION"),
    )
    oncall_collection: str = Field(
        default="oncall_contacts",
        min_length=1,
        validation_alias=AliasChoices("GRID_ONCALL_COLLECTION", "ONCALL_COLLECTION"),
    )
    control_state_collection: str = Field(
        default="grid_control_state",
        min_length=1,
        validation_alias=AliasChoices("GRID_CONTROL_STATE_COLLECTION", "CONTROL_STATE_COLLECTION"),
    )
    external_feeds_collection: str = Field(
        default="external_grid_feeds",
        min_length=1,
        validation_alias=AliasChoices("GRID_EXTERNAL_FEEDS_COLLECTION", "EXTERNAL_FEEDS_COLLECTION"),
    )

    # Time Series configuration
    telemetry_ttl_seconds: int = Field(
        default=2_592_000,
        ge=3600,
        validation_alias=AliasChoices("GRID_TELEMETRY_TTL_SECONDS", "TELEMETRY_TTL_SECONDS"),
        description="Time Series TTL in seconds (default 30 days).",
    )

    # Grid physics & risk thresholds
    nominal_frequency_hz: float = Field(
        default=50.0,
        ge=45.0,
        le=65.0,
        validation_alias=AliasChoices("GRID_NOMINAL_FREQUENCY_HZ", "NOMINAL_FREQUENCY_HZ"),
    )
    moderate_risk_threshold: float = Field(
        default=40.0,
        ge=0.0,
        le=100.0,
        validation_alias=AliasChoices("GRID_MODERATE_RISK_THRESHOLD", "MODERATE_RISK_THRESHOLD"),
    )
    high_risk_threshold: float = Field(
        default=65.0,
        ge=0.0,
        le=100.0,
        validation_alias=AliasChoices("GRID_HIGH_RISK_THRESHOLD", "HIGH_RISK_THRESHOLD"),
    )
    critical_risk_threshold: float = Field(
        default=80.0,
        ge=0.0,
        le=100.0,
        validation_alias=AliasChoices("GRID_CRITICAL_RISK_THRESHOLD", "CRITICAL_RISK_THRESHOLD"),
    )

    # Logging
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = Field(
        default="INFO",
        validation_alias=AliasChoices("GRID_LOG_LEVEL", "LOG_LEVEL"),
    )
    log_format: Literal["json", "text"] = Field(
        default="json",
        validation_alias=AliasChoices("GRID_LOG_FORMAT", "LOG_FORMAT"),
    )

    # Change Stream alert watcher checkpoint path
    change_stream_token_path: str = Field(
        default=".data/change_stream_token.json",
        min_length=1,
        validation_alias=AliasChoices(
            "GRID_CHANGE_STREAM_TOKEN_PATH", "CHANGE_STREAM_TOKEN_PATH"
        ),
        description="Local JSON file persisting the MongoDB Change Stream resume token.",
    )

    # Native Phone Push (ntfy) & FastAPI Action Callback API
    ntfy_enabled: bool = Field(
        default=False,
        validation_alias=AliasChoices("NTFY_ENABLED", "GRID_NTFY_ENABLED"),
        description="Set true to send live HTTP POST push alerts to NTFY_BASE_URL; false uses ConsoleNotifier.",
    )
    ntfy_base_url: str = Field(
        default="https://ntfy.sh",
        min_length=1,
        validation_alias=AliasChoices("NTFY_BASE_URL", "GRID_NTFY_BASE_URL"),
        description="Base URL for ntfy push notification server.",
    )
    ntfy_tier1_topic: str = Field(
        default="grid-risk-field-t1",
        min_length=1,
        validation_alias=AliasChoices("NTFY_TIER1_TOPIC", "GRID_NTFY_TIER1_TOPIC"),
    )
    ntfy_tier2_topic: str = Field(
        default="grid-risk-manager-t2",
        min_length=1,
        validation_alias=AliasChoices("NTFY_TIER2_TOPIC", "GRID_NTFY_TIER2_TOPIC"),
    )
    action_api_base_url: str = Field(
        default="http://localhost:8000",
        min_length=1,
        validation_alias=AliasChoices("ACTION_API_BASE_URL", "GRID_ACTION_API_BASE_URL"),
    )
    action_api_token: SecretStr = Field(
        default=SecretStr("change-me-local-demo-token"),
        validation_alias=AliasChoices("ACTION_API_TOKEN", "GRID_ACTION_API_TOKEN"),
        description="Shared secret validated via X-Grid-Token header on FastAPI callback endpoints.",
    )

    # Optional SMTP Email alerting (skipped cleanly when smtp_host or smtp_user is empty)
    smtp_host: str = Field(
        default="",
        validation_alias=AliasChoices("SMTP_HOST", "GRID_SMTP_HOST"),
    )
    smtp_port: int = Field(
        default=587,
        ge=1,
        le=65535,
        validation_alias=AliasChoices("SMTP_PORT", "GRID_SMTP_PORT"),
    )
    smtp_user: str = Field(
        default="",
        validation_alias=AliasChoices("SMTP_USER", "GRID_SMTP_USER"),
    )
    smtp_password: SecretStr | None = Field(
        default=None,
        validation_alias=AliasChoices("SMTP_PASSWORD", "GRID_SMTP_PASSWORD"),
    )
    smtp_from: str = Field(
        default="grid-alerts@example.local",
        validation_alias=AliasChoices("SMTP_FROM", "GRID_SMTP_FROM"),
    )
    oncall_tier1_email: str = Field(
        default="field-engineer@example.local",
        validation_alias=AliasChoices("ONCALL_TIER1_EMAIL", "GRID_ONCALL_TIER1_EMAIL"),
    )
    oncall_tier2_email: str = Field(
        default="control-room-mgr@example.local",
        validation_alias=AliasChoices("ONCALL_TIER2_EMAIL", "GRID_ONCALL_TIER2_EMAIL"),
    )

    # Interactive Telegram Bot & On-Call defaults (secret-safe; unset token => dry-run mode)
    telegram_bot_token: SecretStr | None = Field(
        default=None,
        validation_alias=AliasChoices("TELEGRAM_BOT_TOKEN", "GRID_TELEGRAM_BOT_TOKEN"),
        description="Optional Telegram Bot API token (unset runs in safe dry-run/mock mode).",
    )
    telegram_tier1_chat_id: str = Field(
        default="100001",
        validation_alias=AliasChoices("TELEGRAM_TIER1_CHAT_ID", "GRID_TELEGRAM_TIER1_CHAT_ID"),
        description="Default Tier 1 (Field Engineer) Telegram chat ID for seeded oncall_contacts.",
    )
    telegram_tier2_chat_id: str = Field(
        default="200002",
        validation_alias=AliasChoices("TELEGRAM_TIER2_CHAT_ID", "GRID_TELEGRAM_TIER2_CHAT_ID"),
        description="Default Tier 2 (Control Room Manager) Telegram chat ID for seeded oncall_contacts.",
    )
    telegram_authorized_user_ids: str = Field(
        default="100001,200002",
        validation_alias=AliasChoices(
            "TELEGRAM_AUTHORIZED_USER_IDS", "GRID_TELEGRAM_AUTHORIZED_USER_IDS"
        ),
        description="Comma-separated Telegram user IDs authorized to act on incident inline buttons.",
    )

    # Closed-loop SLA & auto-verification thresholds
    sla_ack_seconds: int = Field(
        default=60,
        ge=1,
        validation_alias=AliasChoices("SLA_ACK_SECONDS", "GRID_SLA_ACK_SECONDS"),
        description="Seconds an OPEN incident may remain unacknowledged before escalating to Tier 2.",
    )
    verify_timeout_seconds: int = Field(
        default=45,
        ge=1,
        validation_alias=AliasChoices("VERIFY_TIMEOUT_SECONDS", "GRID_VERIFY_TIMEOUT_SECONDS"),
        description="Seconds a VERIFYING incident may stay HIGH/CRITICAL before escalating.",
    )
    verify_normal_risk_threshold: float = Field(
        default=45.0,
        ge=0.0,
        le=100.0,
        validation_alias=AliasChoices(
            "VERIFY_NORMAL_RISK_THRESHOLD", "GRID_VERIFY_NORMAL_RISK_THRESHOLD"
        ),
        description="Risk score strictly below which an asset counts as NORMAL during verification.",
    )
    verify_consecutive_windows: int = Field(
        default=2,
        ge=1,
        le=20,
        validation_alias=AliasChoices(
            "VERIFY_CONSECUTIVE_WINDOWS", "GRID_VERIFY_CONSECUTIVE_WINDOWS"
        ),
        description="Consecutive NORMAL windows required before auto-verifying RESOLVED.",
    )

    def parsed_authorized_user_ids(self) -> list[int]:
        """Parse comma-separated Telegram user IDs into a sorted unique list of integers."""
        ids: list[int] = []
        for token in self.telegram_authorized_user_ids.split(","):
            raw = token.strip()
            if not raw:
                continue
            try:
                val = int(raw)
                if val not in ids:
                    ids.append(val)
            except ValueError:
                continue
        return ids

    @property
    def mongo_db(self) -> str:
        """Alias for mongodb_db."""
        return self.mongodb_db

    @property
    def mongo_uri(self) -> SecretStr | None:
        """Alias for mongodb_uri."""
        return self.mongodb_uri

    @model_validator(mode="after")
    def validate_threshold_ordering(self) -> "GridSettings":
        if not (
            self.moderate_risk_threshold
            < self.high_risk_threshold
            < self.critical_risk_threshold
        ):
            raise ValueError(
                "Risk thresholds must satisfy moderate < high < critical."
            )
        return self

    def get_mongo_client_kwargs(self) -> dict[str, Any]:
        """Return safe kwargs for pymongo.MongoClient without hardcoding URIs or secrets."""
        kwargs: dict[str, Any] = {
            "serverSelectionTimeoutMS": self.mongodb_timeout_ms,
            "connectTimeoutMS": self.mongodb_timeout_ms,
            "tz_aware": True,
        }
        if self.mongodb_uri is not None and self.mongodb_uri.get_secret_value().strip():
            kwargs["host"] = self.mongodb_uri.get_secret_value().strip()
        else:
            kwargs["host"] = self.mongodb_host
            kwargs["port"] = self.mongodb_port
            if self.mongodb_replica_set:
                kwargs["directConnection"] = True
        return kwargs

    def redacted_summary(self) -> dict[str, Any]:
        """Return a credential-safe dictionary suitable for structured logging or CLI display."""
        return {
            "mongo_connection_mode": "uri_env" if self.mongodb_uri else "host_port",
            "mongodb_host": "***REDACTED_URI***" if self.mongodb_uri else self.mongodb_host,
            "mongodb_port": None if self.mongodb_uri else self.mongodb_port,
            "mongodb_replica_set": None if self.mongodb_uri else self.mongodb_replica_set,
            "mongodb_db": self.mongodb_db,
            "collections": {
                "grid_topology": self.topology_collection,
                "grid_telemetry": self.telemetry_collection,
                "risk_snapshots": self.risk_collection,
                "grid_incidents": self.incidents_collection,
                "oncall_contacts": self.oncall_collection,
                "grid_control_state": self.control_state_collection,
                "external_grid_feeds": self.external_feeds_collection,
            },
            "telegram_configured": bool(
                self.telegram_bot_token and self.telegram_bot_token.get_secret_value().strip()
            ),
            "ntfy_enabled": self.ntfy_enabled,
            "ntfy_base_url": self.ntfy_base_url,
            "smtp_configured": bool(self.smtp_host.strip() and self.smtp_user.strip()),
            "action_api_base_url": self.action_api_base_url,
            "closed_loop": {
                "sla_ack_seconds": self.sla_ack_seconds,
                "verify_timeout_seconds": self.verify_timeout_seconds,
                "verify_normal_risk_threshold": self.verify_normal_risk_threshold,
                "verify_consecutive_windows": self.verify_consecutive_windows,
            },
            "nominal_frequency_hz": self.nominal_frequency_hz,
            "thresholds": {
                "moderate": self.moderate_risk_threshold,
                "high": self.high_risk_threshold,
                "critical": self.critical_risk_threshold,
            },
            "log_level": self.log_level,
            "log_format": self.log_format,
        }


@lru_cache(maxsize=1)
def get_settings() -> GridSettings:
    """Return cached GridSettings instance."""
    return GridSettings()


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Inspect resolved Grid Risk Engine configuration (secrets redacted)."
    )
    parser.add_argument(
        "--format",
        choices=["json", "text"],
        default=None,
        help="Override log format for output.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(
        level=settings.log_level,
        log_format=args.format or settings.log_format,
    )
    logger = get_logger(__name__)
    summary = settings.redacted_summary()
    logger.info("Loaded Grid Risk Engine configuration", extra={"config": summary})
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
