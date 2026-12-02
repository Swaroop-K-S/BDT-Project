"""Minimal FastAPI Action Callback API for phone push (ntfy) and control-room buttons.

Exposes token-authenticated endpoints:
- ``GET  /health``
- ``POST /incidents/{incident_id}/ack``
- ``POST /incidents/{incident_id}/mark-fixed``
- ``POST /incidents/{incident_id}/escalate``

Every mutating endpoint requires the shared secret in the ``X-Grid-Token`` header
(matching ``ACTION_API_TOKEN`` from ``.env``) and updates MongoDB ``grid_incidents``
idempotently so tapping an ntfy push notification button immediately advances the
closed-loop incident state machine.
"""

from __future__ import annotations

import argparse
import hmac
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from pymongo.database import Database

from src.alerts.incident_manager import (
    acknowledge_incident,
    escalate_incident,
    find_incident_by_id,
    mark_fix_applied,
)
from src.config import GridSettings, get_settings
from src.db.connection import close_mongo_client, get_database
from src.logging_utils import configure_logging, get_logger

logger = get_logger(__name__)


def verify_grid_token(
    x_grid_token: str | None,
    settings: GridSettings,
) -> None:
    """Validate the X-Grid-Token header using constant-time comparison."""
    expected = settings.action_api_token.get_secret_value().strip()
    if not expected:
        raise HTTPException(status_code=500, detail="ACTION_API_TOKEN is not configured on server.")
    if not x_grid_token or not hmac.compare_digest(x_grid_token.strip(), expected):
        logger.warning("Rejected action API request with invalid X-Grid-Token")
        raise HTTPException(status_code=401, detail="Invalid or missing X-Grid-Token header.")


def create_action_api_app(
    db: Database[dict[str, Any]] | None = None,
    settings: GridSettings | None = None,
) -> FastAPI:
    """Construct the FastAPI Action Callback application."""
    cfg = settings or get_settings()
    app = FastAPI(
        title="Grid Risk Engine — Incident Action API",
        version="1.0.0",
        description="Authenticated callback API for ntfy phone push buttons and control-room actions.",
    )

    def _get_db() -> Database[dict[str, Any]]:
        return db if db is not None else get_database(cfg)

    async def _require_token(
        x_grid_token: str | None = Header(default=None, alias="X-Grid-Token"),
    ) -> None:
        verify_grid_token(x_grid_token, cfg)

    @app.get("/health")
    async def health() -> dict[str, Any]:
        return {"status": "ok", "service": "grid-action-api"}

    @app.post("/incidents/{incident_id}/ack", dependencies=[Depends(_require_token)])
    async def ack_incident_endpoint(
        incident_id: str,
        operator: str = Query(default="ntfy-field-engineer", min_length=1, max_length=80),
    ) -> dict[str, Any]:
        target_db = _get_db()
        existing = find_incident_by_id(target_db, incident_id, cfg)
        if existing is None:
            raise HTTPException(status_code=404, detail=f"Incident {incident_id!r} not found.")
        changed = acknowledge_incident(target_db, existing["incident_id"], operator, cfg)
        refreshed = find_incident_by_id(target_db, existing["incident_id"], cfg) or existing
        return {
            "ok": True,
            "changed": changed,
            "incident_id": refreshed["incident_id"],
            "status": refreshed.get("status"),
            "acknowledged_by": refreshed.get("acknowledged_by"),
        }

    @app.post("/incidents/{incident_id}/mark-fixed", dependencies=[Depends(_require_token)])
    async def mark_fixed_endpoint(
        incident_id: str,
        operator: str = Query(default="ntfy-field-engineer", min_length=1, max_length=80),
    ) -> dict[str, Any]:
        target_db = _get_db()
        existing = find_incident_by_id(target_db, incident_id, cfg)
        if existing is None:
            raise HTTPException(status_code=404, detail=f"Incident {incident_id!r} not found.")
        changed = mark_fix_applied(target_db, existing["incident_id"], operator, cfg)
        refreshed = find_incident_by_id(target_db, existing["incident_id"], cfg) or existing
        return {
            "ok": True,
            "changed": changed,
            "incident_id": refreshed["incident_id"],
            "status": refreshed.get("status"),
            "fix_applied_by": refreshed.get("fix_applied_by"),
            "verifying_started_at": (
                refreshed["verifying_started_at"].isoformat()
                if refreshed.get("verifying_started_at")
                else None
            ),
        }

    @app.post("/incidents/{incident_id}/escalate", dependencies=[Depends(_require_token)])
    async def escalate_endpoint(
        incident_id: str,
        operator: str = Query(default="ntfy-field-engineer", min_length=1, max_length=80),
        reason: str = Query(default="Escalated via Action Callback API", max_length=200),
    ) -> dict[str, Any]:
        target_db = _get_db()
        existing = find_incident_by_id(target_db, incident_id, cfg)
        if existing is None:
            raise HTTPException(status_code=404, detail=f"Incident {incident_id!r} not found.")
        changed = escalate_incident(
            target_db, existing["incident_id"], operator, reason=reason, settings=cfg
        )
        refreshed = find_incident_by_id(target_db, existing["incident_id"], cfg) or existing
        return {
            "ok": True,
            "changed": changed,
            "incident_id": refreshed["incident_id"],
            "status": refreshed.get("status"),
            "escalation_level": refreshed.get("escalation_level"),
        }

    return app


# Module-level ASGI app for `uvicorn src.alerts.action_api:app --host 0.0.0.0 --port 8000`
app: FastAPI = create_action_api_app()


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the FastAPI Incident Action Callback API (uvicorn) for ntfy push buttons."
    )
    parser.add_argument("--host", type=str, default="127.0.0.1", help="Bind host (default: 127.0.0.1).")
    parser.add_argument("--port", type=int, default=8000, help="Bind port (default: 8000).")
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)

    import uvicorn

    app = create_action_api_app(settings=settings)
    logger.info("Starting FastAPI Action Callback API", extra={"host": args.host, "port": args.port})
    try:
        uvicorn.run(app, host=args.host, port=args.port)
        return 0
    finally:
        close_mongo_client()


if __name__ == "__main__":
    raise SystemExit(main())
