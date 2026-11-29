"""Structured logging utilities for Grid Risk Engine."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import datetime, timezone
from typing import Any

_STANDARD_RECORD_ATTRS = frozenset(
    {
        "args",
        "asctime",
        "created",
        "exc_info",
        "exc_text",
        "filename",
        "funcName",
        "levelname",
        "levelno",
        "lineno",
        "module",
        "msecs",
        "message",
        "msg",
        "name",
        "pathname",
        "process",
        "processName",
        "relativeCreated",
        "stack_info",
        "taskName",
        "thread",
        "threadName",
    }
)


class JsonLogFormatter(logging.Formatter):
    """Formats log records as single-line structured JSON objects."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for key, value in record.__dict__.items():
            if key not in _STANDARD_RECORD_ATTRS and not key.startswith("_"):
                payload[key] = value
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


class ConsoleLogFormatter(logging.Formatter):
    """Human-readable structured console formatter."""

    def format(self, record: logging.LogRecord) -> str:
        ts = datetime.fromtimestamp(record.created, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        extras = {
            k: v
            for k, v in record.__dict__.items()
            if k not in _STANDARD_RECORD_ATTRS and not k.startswith("_")
        }
        suffix = f" | {json.dumps(extras, default=str)}" if extras else ""
        base = f"{ts} [{record.levelname}] {record.name}: {record.getMessage()}{suffix}"
        if record.exc_info:
            return f"{base}\n{self.formatException(record.exc_info)}"
        return base


class _DynamicStdoutHandler(logging.StreamHandler):  # type: ignore[type-arg]
    """StreamHandler that always resolves the current sys.stdout safely."""

    def emit(self, record: logging.LogRecord) -> None:
        self.stream = sys.stdout
        super().emit(record)


def configure_logging(level: str = "INFO", log_format: str = "json") -> logging.Logger:
    """Configure root logging with structured JSON or text output."""
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    root = logging.getLogger()
    root.setLevel(numeric_level)

    handler = _DynamicStdoutHandler(sys.stdout)
    handler.setLevel(numeric_level)
    if log_format.lower() == "text":
        handler.setFormatter(ConsoleLogFormatter())
    else:
        handler.setFormatter(JsonLogFormatter())

    root.handlers.clear()
    root.addHandler(handler)
    return root


def get_logger(name: str) -> logging.Logger:
    """Return a named logger instance."""
    return logging.getLogger(name)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Verify structured logging output for Grid Risk Engine."
    )
    parser.add_argument("--level", default="INFO", help="Log level (DEBUG, INFO, WARNING, ERROR)")
    parser.add_argument("--format", choices=["json", "text"], default="json", help="Log output format")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    configure_logging(level=args.level, log_format=args.format)
    logger = get_logger(__name__)
    logger.info("Structured logging configured", extra={"format": args.format, "level": args.level})
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
