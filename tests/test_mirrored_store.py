"""Unit tests for unified dual-write MirroredDatabase (MongoDB Primary + In-Memory Hot Backup)."""

from __future__ import annotations

import subprocess
import sys
from typing import Any

import mongomock
from pymongo import ReplaceOne
from pymongo.errors import ConnectionFailure

from src.config import GridSettings
from src.db.mirrored_store import MirroredDatabase
from src.ui.components import _clean_lineage_token
from src.ui.data import (
    UNIFIED_STORAGE_MODE,
    can_trigger_live_actions,
    create_unified_mirrored_database,
)


class _FailingCollectionProxy:
    """Wraps a collection and optionally raises ConnectionFailure to simulate Atlas outage."""

    def __init__(self, inner: Any, state: dict[str, bool]) -> None:
        self._inner = inner
        self._state = state
        self.name = inner.name

    def _guard(self) -> None:
        if self._state["down"]:
            raise ConnectionFailure("simulated Atlas network timeout")

    def insert_one(self, *args: Any, **kwargs: Any) -> Any:
        self._guard()
        return self._inner.insert_one(*args, **kwargs)

    def insert_many(self, *args: Any, **kwargs: Any) -> Any:
        self._guard()
        return self._inner.insert_many(*args, **kwargs)

    def replace_one(self, *args: Any, **kwargs: Any) -> Any:
        self._guard()
        return self._inner.replace_one(*args, **kwargs)

    def update_one(self, *args: Any, **kwargs: Any) -> Any:
        self._guard()
        return self._inner.update_one(*args, **kwargs)

    def delete_one(self, *args: Any, **kwargs: Any) -> Any:
        self._guard()
        return self._inner.delete_one(*args, **kwargs)

    def delete_many(self, *args: Any, **kwargs: Any) -> Any:
        self._guard()
        return self._inner.delete_many(*args, **kwargs)

    def bulk_write(self, *args: Any, **kwargs: Any) -> Any:
        self._guard()
        return self._inner.bulk_write(*args, **kwargs)

    def find(self, *args: Any, **kwargs: Any) -> Any:
        self._guard()
        return self._inner.find(*args, **kwargs)

    def find_one(self, *args: Any, **kwargs: Any) -> Any:
        self._guard()
        return self._inner.find_one(*args, **kwargs)

    def count_documents(self, *args: Any, **kwargs: Any) -> int:
        self._guard()
        return int(self._inner.count_documents(*args, **kwargs))


class _FailingDatabaseProxy:
    """Database wrapper supporting simulated primary outage and recovery."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner
        self.name = inner.name
        self.state = {"down": False}

    def __getitem__(self, name: str) -> _FailingCollectionProxy:
        return _FailingCollectionProxy(self._inner[name], self.state)

    def list_collection_names(self, *args: Any, **kwargs: Any) -> list[str]:
        if self.state["down"]:
            raise ConnectionFailure("simulated Atlas outage")
        return list(self._inner.list_collection_names(*args, **kwargs))

    def create_collection(self, name: str, *args: Any, **kwargs: Any) -> Any:
        if self.state["down"]:
            raise ConnectionFailure("simulated Atlas outage")
        return self._inner.create_collection(name, *args, **kwargs)

    def command(self, cmd: Any, *args: Any, **kwargs: Any) -> Any:
        if self.state["down"]:
            raise ConnectionFailure("simulated Atlas outage")
        if cmd == "ping":
            return {"ok": 1.0}
        return self._inner.command(cmd, *args, **kwargs)


def test_mirrored_database_dual_write_and_hydrate_parity() -> None:
    settings = GridSettings()
    primary = mongomock.MongoClient(tz_aware=True)[settings.mongodb_db]
    mirror = mongomock.MongoClient(tz_aware=True)[settings.mongodb_db]

    # Seed an existing primary doc before connecting to test startup hydration
    primary[settings.topology_collection].insert_one(
        {"asset_id": "SUB-HYD-01", "asset_name": "Hydrated Station"}
    )

    unified = MirroredDatabase(primary, mirror, db_name=settings.mongodb_db)
    hres = unified.hydrate_mirror_from_primary(settings)
    assert hres["ok"] is True
    assert mirror[settings.topology_collection].count_documents({"asset_id": "SUB-HYD-01"}) == 1

    # Dual-write insert_one, replace_one, update_one, bulk_write, delete_one
    unified[settings.topology_collection].insert_one({"asset_id": "SUB-DW-02", "asset_name": "DualWrite Station"})
    unified[settings.control_state_collection].replace_one(
        {"state_id": "live_sim"},
        {"state_id": "live_sim", "scenario_mode": "overload_fault"},
        upsert=True,
    )
    unified[settings.control_state_collection].update_one(
        {"state_id": "live_sim"},
        {"$set": {"scenario_mode": "normal"}},
    )
    unified[settings.topology_collection].bulk_write(
        [
            ReplaceOne(
                {"asset_id": "SUB-DW-03"},
                {"asset_id": "SUB-DW-03", "asset_name": "Bulk Station"},
                upsert=True,
            )
        ],
        ordered=False,
    )

    assert primary[settings.topology_collection].count_documents({}) == 3
    assert mirror[settings.topology_collection].count_documents({}) == 3
    assert primary[settings.control_state_collection].find_one({"state_id": "live_sim"})["scenario_mode"] == "normal"
    assert mirror[settings.control_state_collection].find_one({"state_id": "live_sim"})["scenario_mode"] == "normal"

    summary = unified.mirror_health_summary(settings)
    assert summary["mode_label"] == "ATLAS + RAM MIRROR"
    assert summary["primary_active"] is True
    assert summary["dual_writes_total"] >= 4
    assert summary["total_primary_docs"] == summary["total_mirror_docs"]


def test_mirrored_database_automatic_failover_and_resync() -> None:
    settings = GridSettings()
    raw_primary = mongomock.MongoClient(tz_aware=True)[settings.mongodb_db]
    failing_primary = _FailingDatabaseProxy(raw_primary)
    mirror = mongomock.MongoClient(tz_aware=True)[settings.mongodb_db]
    unified = MirroredDatabase(failing_primary, mirror, db_name=settings.mongodb_db)

    unified[settings.topology_collection].insert_one({"asset_id": "SUB-01", "asset_name": "Primary Live"})
    assert unified.is_primary_active is True

    # Simulate MongoDB Atlas outage -> writes & reads must seamlessly fail over to RAM backup
    failing_primary.state["down"] = True
    unified[settings.topology_collection].replace_one(
        {"asset_id": "SUB-02"},
        {"asset_id": "SUB-02", "asset_name": "Saved During Outage"},
        upsert=True,
    )
    assert unified.failover_active is True
    assert unified.is_mirror_only is True
    assert unified.mirror_fallbacks_total >= 1
    assert unified[settings.topology_collection].count_documents({}) == 2
    assert unified.mirror_health_summary(settings)["mode_label"] == "RAM BACKUP (FAILOVER)"

    # Simulate MongoDB Atlas recovery -> resync idempotently pushes RAM backup up to Primary
    failing_primary.state["down"] = False
    resync = unified.resync_mirror_to_primary(settings)
    assert resync["ok"] is True
    assert unified.is_primary_active is True
    assert raw_primary[settings.topology_collection].count_documents({"asset_id": "SUB-02"}) == 1


def test_unified_factory_offline_backup_and_lineage_cleaner() -> None:
    settings = GridSettings()
    assert can_trigger_live_actions(UNIFIED_STORAGE_MODE, live_reachable=False) is True

    unified = create_unified_mirrored_database(
        settings,
        live_reachable=False,
        fault_profile="normal",
        use_real_osm=False,
        use_live_feeds=False,
    )
    summary = unified.mirror_health_summary(settings)
    assert summary["has_primary"] is False
    assert summary["mode_label"] == "IN-MEMORY ONLY"
    assert summary["total_mirror_docs"] > 0

    assert _clean_lineage_token(float("nan")) == ""
    assert _clean_lineage_token("nan") == ""
    assert _clean_lineage_token(None) == ""
    assert _clean_lineage_token("BUS-IND-02") == "BUS-IND-02"


def test_mirrored_store_cli_help_and_dry_run() -> None:
    for flag in ("--help", "--dry-run"):
        proc = subprocess.run(
            [sys.executable, "-m", "src.db.mirrored_store", flag],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"mirrored_store {flag} failed: {proc.stderr}"


def test_failover_buffer_replay_delta_sync_compaction_and_health_diagnostics() -> None:
    from datetime import datetime, timedelta, timezone

    from src.ui.data import (
        compact_historical_snapshots,
        execute_control_action,
        run_system_health_diagnostics,
    )

    settings = GridSettings()
    raw_primary = mongomock.MongoClient(tz_aware=True)[settings.mongodb_db]
    failing_primary = _FailingDatabaseProxy(raw_primary)
    mirror = mongomock.MongoClient(tz_aware=True)[settings.mongodb_db]
    unified = MirroredDatabase(failing_primary, mirror, db_name=settings.mongodb_db)

    # 1. Failover append buffer captures telemetry + external feeds and replays on Atlas reconnect
    failing_primary.state["down"] = True
    now = datetime.now(timezone.utc).replace(microsecond=0)
    unified[settings.external_feeds_collection].insert_one(
        {"timestamp": now, "source": "kptcl_sldc", "status": "LIVE", "payload": {"state_demand_mw": 15000.0}}
    )
    unified[settings.telemetry_collection].insert_many(
        [{"timestamp": now, "metadata": {"asset_id": "SUB-01"}, "load_mw": 25.0}]
    )
    assert unified.pending_failover_buffer_count() == 2

    failing_primary.state["down"] = False
    resync = unified.resync_mirror_to_primary(settings)
    assert resync["ok"] is True
    assert resync["replayed_append"] == 2
    assert unified.pending_failover_buffer_count() == 0
    assert raw_primary[settings.external_feeds_collection].count_documents({}) == 1
    assert raw_primary[settings.telemetry_collection].count_documents({}) == 1

    # 2. Delta window sync pulls only the latest window_end slice cleanly
    old_win = now - timedelta(minutes=10)
    new_win = now
    raw_primary[settings.risk_collection].insert_many(
        [
            {"asset_id": "A1", "window_end": old_win, "risk_score": 10.0},
            {"asset_id": "A1", "window_end": new_win, "risk_score": 88.5},
        ]
    )
    synced_n = unified.sync_latest_window_to_mirror(settings.risk_collection)
    assert synced_n == 1
    assert mirror[settings.risk_collection].find_one({"asset_id": "A1", "window_end": new_win})["risk_score"] == 88.5

    # 3. Compact historical snapshots prunes old windows while retaining the latest N
    for i in range(1, 6):
        unified[settings.risk_collection].replace_one(
            {"asset_id": "A1", "window_end": now - timedelta(minutes=i * 5)},
            {"asset_id": "A1", "window_end": now - timedelta(minutes=i * 5), "risk_score": 15.0 + i},
            upsert=True,
        )
    comp = compact_historical_snapshots(unified, settings, keep_latest_windows=2)
    assert comp["ok"] is True
    assert comp["deleted_docs"] >= 4
    assert unified[settings.risk_collection].count_documents({}) == 2

    # 4. End-to-end health diagnostics & 11kV feeder fault dispatch with upstream cascading
    ram_unified = create_unified_mirrored_database(
        settings,
        live_reachable=False,
        fault_profile="normal",
        use_real_osm=True,
        use_live_feeds=False,
    )
    cycle = execute_control_action(
        ram_unified,
        settings,
        scenario_mode="overload_fault",
        target_feeder="FDR11-COM-01-01-01",
        operator_name="qa-shift",
        offline_only=True,
    )
    assert cycle["scenario_mode"] == "overload_fault"
    assert cycle["risk_level_counts"].get("CRITICAL", 0) + cycle["risk_level_counts"].get("HIGH", 0) >= 1

    health = run_system_health_diagnostics(ram_unified, settings)
    assert len(health["rows"]) == 6
    assert any(r["Subsystem"] == "In-Memory Hot Backup" for r in health["rows"])
    assert any(r["Subsystem"] == "Risk + $graphLookup Pipeline" and r["Status"] == "HEALTHY" for r in health["rows"])


def test_ist_timezone_display_helpers() -> None:
    from datetime import datetime, timezone
    import pandas as pd

    from src.ui.styles import ensure_ist, now_ist_str, to_ist_series

    utc_dt = datetime(2026, 12, 24, 7, 31, 52, tzinfo=timezone.utc)
    ist_dt = ensure_ist(utc_dt)
    assert ist_dt.strftime("%Y-%m-%d %H:%M:%S") == "2026-12-24 13:01:52"

    # Naive UTC datetime also shifts +05:30 cleanly
    naive_utc = datetime(2026, 12, 24, 7, 31, 52)
    assert ensure_ist(naive_utc).strftime("%H:%M:%S") == "13:01:52"

    # Pandas series conversion for Plotly x-axes produces wall-clock IST
    s = pd.Series([utc_dt, naive_utc])
    ist_s = to_ist_series(s)
    assert ist_s.iloc[0].strftime("%H:%M:%S") == "13:01:52"
    assert ist_s.iloc[1].strftime("%H:%M:%S") == "13:01:52"
    assert now_ist_str().endswith("IST")

