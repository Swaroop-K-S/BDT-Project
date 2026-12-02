"""Pydantic-backed configuration loaded from environment variables and .env files."""

from __future__ import annotations

import argparse
import json
from functools import lru_cache
from typing import Any, Literal

from pydantic import AliasChoices, Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from src.logging_utils import configure_logging, get_logger


class GridSettings(BaseSettings):
    """Application settings loaded from environment variables or .env."""

    model_config = SettingsConfigDict(
        env_file=".env",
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
