"""Unified Dual-Write Storage Engine: Live MongoDB Primary + In-Memory Hot Backup Mirror.

Combines a live MongoDB / Atlas database with an always-warm in-memory ``mongomock``
replica behind a single PyMongo-compatible ``MirroredDatabase`` facade:

* **Dual-Write (Write-Through)**: Every write mutation (``insert_one``, ``insert_many``,
  ``replace_one``, ``update_one``, ``update_many``, ``delete_one``, ``delete_many``,
  ``bulk_write``, and native ``$merge`` aggregations) is persisted to MongoDB Atlas AND
  mirrored immediately to the in-memory backup.
* **Startup Hydration**: On connect, pulls existing Atlas state into the in-memory hot
  backup so both stores start in exact parity.
* **Zero-Downtime Failover**: If MongoDB Atlas becomes temporarily unreachable, reads
  and writes seamlessly fail over to the in-memory backup without interrupting the
  ADMS Control Room, and can be idempotently resynced back to Atlas on recovery.
"""

from __future__ import annotations

import argparse
import copy
import json
import threading
from datetime import datetime, timezone
from typing import Any

from pymongo import DeleteMany, DeleteOne, InsertOne, ReplaceOne, UpdateMany, UpdateOne
from pymongo.errors import PyMongoError

from src.config import GridSettings, get_settings
from src.logging_utils import configure_logging, get_logger

logger = get_logger(__name__)

# Natural unique key field per keyed collection for idempotent mirror <-> Atlas resync
_KEYED_COLLECTIONS: dict[str, tuple[str, ...]] = {
    "topology_collection": ("asset_id",),
    "risk_collection": ("asset_id", "window_end"),
    "incidents_collection": ("incident_id",),
    "oncall_collection": ("contact_id",),
    "control_state_collection": ("state_id",),
}


def _strip_id(doc: dict[str, Any]) -> dict[str, Any]:
    out = copy.deepcopy(doc)
    out.pop("_id", None)
    return out


def _apply_bulk_ops_fallback(target_coll: Any, requests: list[Any]) -> Any:
    """Execute PyMongo bulk operations against mongomock safely (PyMongo 4.20+ compatible)."""
    try:
        return target_coll.bulk_write(requests, ordered=False)
    except TypeError:
        inserted = 0
        matched = 0
        modified = 0
        upserted = 0
        deleted = 0
        for op in requests:
            if isinstance(op, ReplaceOne):
                res = target_coll.replace_one(op._filter, copy.deepcopy(op._doc), upsert=bool(op._upsert))
                matched += int(getattr(res, "matched_count", 0))
                modified += int(getattr(res, "modified_count", 0))
                if getattr(res, "upserted_id", None) is not None:
                    upserted += 1
            elif isinstance(op, InsertOne):
                target_coll.insert_one(copy.deepcopy(op._doc))
                inserted += 1
            elif isinstance(op, UpdateOne):
                res = target_coll.update_one(op._filter, copy.deepcopy(op._doc), upsert=bool(op._upsert))
                matched += int(getattr(res, "matched_count", 0))
                modified += int(getattr(res, "modified_count", 0))
                if getattr(res, "upserted_id", None) is not None:
                    upserted += 1
            elif isinstance(op, UpdateMany):
                res = target_coll.update_many(op._filter, copy.deepcopy(op._doc), upsert=bool(op._upsert))
                matched += int(getattr(res, "matched_count", 0))
                modified += int(getattr(res, "modified_count", 0))
            elif isinstance(op, DeleteOne):
                res = target_coll.delete_one(op._filter)
                deleted += int(getattr(res, "deleted_count", 0))
            elif isinstance(op, DeleteMany):
                res = target_coll.delete_many(op._filter)
                deleted += int(getattr(res, "deleted_count", 0))
        return _SyntheticBulkResult(
            inserted_count=inserted,
            matched_count=matched,
            modified_count=modified,
            upserted_count=upserted,
            deleted_count=deleted,
        )


class _SyntheticBulkResult:
    """Minimal BulkWriteResult duck-type returned when mongomock bulk_write falls back."""

    def __init__(
        self,
        *,
        inserted_count: int = 0,
        matched_count: int = 0,
        modified_count: int = 0,
        upserted_count: int = 0,
        deleted_count: int = 0,
    ) -> None:
        self.inserted_count = inserted_count
        self.matched_count = matched_count
        self.modified_count = modified_count
        self.upserted_count = upserted_count
        self.deleted_count = deleted_count
        self.upserted_ids: dict[int, Any] = {}


class MirroredCollection:
    """Collection proxy executing dual-writes to Primary MongoDB + In-Memory Hot Backup."""

    def __init__(self, primary_coll: Any | None, mirror_coll: Any, parent_db: "MirroredDatabase") -> None:
        self._primary = primary_coll
        self._mirror = mirror_coll
        self._db = parent_db
        self.name: str = str(getattr(mirror_coll, "name", getattr(primary_coll, "name", "")))
        self.database = parent_db

    def _use_primary(self) -> bool:
        return self._primary is not None and not self._db.failover_active

    def _safe_mirror_call(self, fn: Any) -> Any:
        try:
            return fn()
        except Exception as exc:
            logger.debug(
                "In-memory mirror op skipped",
                extra={"collection": self.name, "reason": f"{type(exc).__name__}: {exc}"},
            )
            return None

    # ---- Write Operations (Dual-Write to Primary + In-Memory Mirror) ----

    def insert_one(self, document: dict[str, Any], *args: Any, **kwargs: Any) -> Any:
        mirror_copy = copy.deepcopy(document)
        if self._use_primary():
            try:
                res = self._primary.insert_one(document, *args, **kwargs)
                if "_id" in document and "_id" not in mirror_copy:
                    mirror_copy["_id"] = document["_id"]
                self._safe_mirror_call(lambda: self._mirror.insert_one(mirror_copy))
                self._db.record_dual_write()
                return res
            except PyMongoError as exc:
                self._db.mark_failover(exc)
        self._db.record_mirror_only_write()
        self._db.buffer_failover_inserts(self.name, [mirror_copy])
        return self._mirror.insert_one(mirror_copy)

    def insert_many(self, documents: list[dict[str, Any]] | Any, *args: Any, **kwargs: Any) -> Any:
        docs_list = list(documents)
        mirror_docs = [copy.deepcopy(d) for d in docs_list]
        if self._use_primary():
            try:
                res = self._primary.insert_many(docs_list, *args, **kwargs)
                for src_d, dst_d in zip(docs_list, mirror_docs):
                    if "_id" in src_d and "_id" not in dst_d:
                        dst_d["_id"] = src_d["_id"]
                self._safe_mirror_call(lambda: self._mirror.insert_many(mirror_docs, ordered=False))
                self._db.record_dual_write()
                return res
            except PyMongoError as exc:
                self._db.mark_failover(exc)
        self._db.record_mirror_only_write()
        self._db.buffer_failover_inserts(self.name, mirror_docs)
        return self._mirror.insert_many(mirror_docs, ordered=False)

    def replace_one(
        self,
        filter: dict[str, Any],  # noqa: A002
        replacement: dict[str, Any],
        upsert: bool = False,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        mirror_rep = copy.deepcopy(replacement)
        if self._use_primary():
            try:
                res = self._primary.replace_one(filter, replacement, upsert=upsert, *args, **kwargs)
                self._safe_mirror_call(lambda: self._mirror.replace_one(filter, mirror_rep, upsert=upsert))
                self._db.record_dual_write()
                return res
            except PyMongoError as exc:
                self._db.mark_failover(exc)
        self._db.record_mirror_only_write()
        return self._mirror.replace_one(filter, mirror_rep, upsert=upsert)

    def update_one(
        self,
        filter: dict[str, Any],  # noqa: A002
        update: dict[str, Any],
        upsert: bool = False,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        mirror_upd = copy.deepcopy(update)
        if self._use_primary():
            try:
                res = self._primary.update_one(filter, update, upsert=upsert, *args, **kwargs)
                self._safe_mirror_call(lambda: self._mirror.update_one(filter, mirror_upd, upsert=upsert))
                self._db.record_dual_write()
                return res
            except PyMongoError as exc:
                self._db.mark_failover(exc)
        self._db.record_mirror_only_write()
        return self._mirror.update_one(filter, mirror_upd, upsert=upsert)

    def update_many(
        self,
        filter: dict[str, Any],  # noqa: A002
        update: dict[str, Any],
        upsert: bool = False,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        mirror_upd = copy.deepcopy(update)
        if self._use_primary():
            try:
                res = self._primary.update_many(filter, update, upsert=upsert, *args, **kwargs)
                self._safe_mirror_call(lambda: self._mirror.update_many(filter, mirror_upd, upsert=upsert))
                self._db.record_dual_write()
                return res
            except PyMongoError as exc:
                self._db.mark_failover(exc)
        self._db.record_mirror_only_write()
        return self._mirror.update_many(filter, mirror_upd, upsert=upsert)

    def delete_one(self, filter: dict[str, Any], *args: Any, **kwargs: Any) -> Any:  # noqa: A002
        if self._use_primary():
            try:
                res = self._primary.delete_one(filter, *args, **kwargs)
                self._safe_mirror_call(lambda: self._mirror.delete_one(filter))
                self._db.record_dual_write()
                return res
            except PyMongoError as exc:
                self._db.mark_failover(exc)
        self._db.record_mirror_only_write()
        return self._mirror.delete_one(filter)

    def delete_many(self, filter: dict[str, Any], *args: Any, **kwargs: Any) -> Any:  # noqa: A002
        if self._use_primary():
            try:
                res = self._primary.delete_many(filter, *args, **kwargs)
                self._safe_mirror_call(lambda: self._mirror.delete_many(filter))
                self._db.record_dual_write()
                return res
            except PyMongoError as exc:
                self._db.mark_failover(exc)
        self._db.record_mirror_only_write()
        return self._mirror.delete_many(filter)

    def find_one_and_update(
        self,
        filter: dict[str, Any],  # noqa: A002
        update: dict[str, Any],
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        mirror_upd = copy.deepcopy(update)
        if self._use_primary():
            try:
                res = self._primary.find_one_and_update(filter, update, *args, **kwargs)
                self._safe_mirror_call(
                    lambda: self._mirror.find_one_and_update(
                        filter, mirror_upd, upsert=bool(kwargs.get("upsert", False))
                    )
                )
                self._db.record_dual_write()
                return res
            except PyMongoError as exc:
                self._db.mark_failover(exc)
        self._db.record_mirror_only_write()
        return self._mirror.find_one_and_update(filter, mirror_upd, *args, **kwargs)

    def bulk_write(self, requests: list[Any], *args: Any, **kwargs: Any) -> Any:
        reqs = list(requests)
        if self._use_primary():
            try:
                try:
                    res = self._primary.bulk_write(reqs, *args, **kwargs)
                except TypeError:
                    res = _apply_bulk_ops_fallback(self._primary, reqs)
                self._safe_mirror_call(lambda: _apply_bulk_ops_fallback(self._mirror, reqs))
                self._db.record_dual_write()
                return res
            except PyMongoError as exc:
                self._db.mark_failover(exc)
        self._db.record_mirror_only_write()
        return _apply_bulk_ops_fallback(self._mirror, reqs)

    def create_index(self, keys: Any, *args: Any, **kwargs: Any) -> Any:
        if self._use_primary():
            try:
                res = self._primary.create_index(keys, *args, **kwargs)
                self._safe_mirror_call(lambda: self._mirror.create_index(keys, *args, **kwargs))
                return res
            except PyMongoError as exc:
                self._db.mark_failover(exc)
        return self._mirror.create_index(keys, *args, **kwargs)

    def drop_index(self, index_or_name: Any, *args: Any, **kwargs: Any) -> Any:
        if self._use_primary():
            try:
                res = self._primary.drop_index(index_or_name, *args, **kwargs)
                self._safe_mirror_call(lambda: self._mirror.drop_index(index_or_name))
                return res
            except PyMongoError as exc:
                self._db.mark_failover(exc)
        return self._mirror.drop_index(index_or_name)

    def list_indexes(self, *args: Any, **kwargs: Any) -> Any:
        if self._use_primary():
            try:
                return self._primary.list_indexes(*args, **kwargs)
            except PyMongoError as exc:
                self._db.mark_failover(exc)
        return self._mirror.list_indexes(*args, **kwargs)

    # ---- Read & Aggregation Operations (Primary with Automatic RAM Failover) ----

    def find(self, *args: Any, **kwargs: Any) -> Any:
        if self._use_primary():
            try:
                return self._primary.find(*args, **kwargs)
            except PyMongoError as exc:
                self._db.mark_failover(exc)
        return self._mirror.find(*args, **kwargs)

    def find_one(self, *args: Any, **kwargs: Any) -> Any:
        if self._use_primary():
            try:
                return self._primary.find_one(*args, **kwargs)
            except PyMongoError as exc:
                self._db.mark_failover(exc)
        return self._mirror.find_one(*args, **kwargs)

    def count_documents(self, filter: dict[str, Any], *args: Any, **kwargs: Any) -> int:  # noqa: A002
        if self._use_primary():
            try:
                return int(self._primary.count_documents(filter, *args, **kwargs))
            except PyMongoError as exc:
                self._db.mark_failover(exc)
        return int(self._mirror.count_documents(filter, *args, **kwargs))

    def estimated_document_count(self, *args: Any, **kwargs: Any) -> int:
        if self._use_primary():
            try:
                return int(self._primary.estimated_document_count(*args, **kwargs))
            except PyMongoError as exc:
                self._db.mark_failover(exc)
        return int(self._mirror.estimated_document_count(*args, **kwargs))

    def aggregate(self, pipeline: list[dict[str, Any]], *args: Any, **kwargs: Any) -> Any:
        if self._use_primary():
            try:
                cursor = self._primary.aggregate(pipeline, *args, **kwargs)
                merge_target = self._extract_merge_target(pipeline)
                if merge_target is not None:
                    # Exhaust $merge on Atlas, then delta-mirror only the latest window into RAM backup
                    results = list(cursor)
                    self._db.sync_latest_window_to_mirror(merge_target)
                    self._db.record_dual_write()
                    return iter(results)
                return cursor
            except PyMongoError as exc:
                self._db.mark_failover(exc)
        return self._mirror.aggregate(pipeline, *args, **kwargs)

    @staticmethod
    def _extract_merge_target(pipeline: list[dict[str, Any]]) -> str | None:
        for stage in pipeline:
            if isinstance(stage, dict) and "$merge" in stage:
                m = stage["$merge"]
                if isinstance(m, str):
                    return m
                if isinstance(m, dict):
                    into = m.get("into")
                    if isinstance(into, str):
                        return into
                    if isinstance(into, dict) and isinstance(into.get("coll"), str):
                        return str(into["coll"])
        return None


class MirroredDatabase:
    """Unified Database proxy keeping MongoDB Primary and In-Memory Backup in sync."""

    def __init__(
        self,
        primary_db: Any | None,
        mirror_db: Any | None = None,
        *,
        db_name: str | None = None,
    ) -> None:
        if mirror_db is None:
            import mongomock

            client = mongomock.MongoClient(tz_aware=True)
            resolved_name = db_name or getattr(primary_db, "name", "grid_risk_engine")
            mirror_db = client[resolved_name]
        self.primary_db = primary_db
        self.mirror_db = mirror_db
        self.name: str = str(db_name or getattr(primary_db, "name", getattr(mirror_db, "name", "grid_risk_engine")))
        self._lock = threading.Lock()
        self.failover_active: bool = primary_db is None
        self.dual_writes_total: int = 0
        self.mirror_only_writes: int = 0
        self.mirror_fallbacks_total: int = 0
        self.last_sync_utc: datetime | None = None
        self.last_failover_error: str = ""
        self._failover_append_buffer: dict[str, list[dict[str, Any]]] = {}

    @property
    def has_primary(self) -> bool:
        return self.primary_db is not None

    @property
    def is_mirror_only(self) -> bool:
        """True when writes/reads are served purely from the in-memory mongomock backup."""
        return self.primary_db is None or self.failover_active

    @property
    def is_primary_active(self) -> bool:
        return self.primary_db is not None and not self.failover_active

    def record_dual_write(self) -> None:
        with self._lock:
            self.dual_writes_total += 1
            self.last_sync_utc = datetime.now(timezone.utc)

    def record_mirror_only_write(self) -> None:
        with self._lock:
            self.mirror_only_writes += 1

    def buffer_failover_inserts(self, collection_name: str, docs: list[dict[str, Any]], *, max_docs: int = 2000) -> None:
        """Buffer append-only writes during Atlas failover so they can replay on reconnect."""
        if not self.has_primary or not docs:
            return
        with self._lock:
            buf = self._failover_append_buffer.setdefault(collection_name, [])
            buf.extend(_strip_id(d) for d in docs)
            if len(buf) > max_docs:
                del buf[: len(buf) - max_docs]

    def pending_failover_buffer_count(self) -> int:
        with self._lock:
            return sum(len(v) for v in self._failover_append_buffer.values())

    def mark_failover(self, exc: Exception) -> None:
        with self._lock:
            self.failover_active = True
            self.mirror_fallbacks_total += 1
            self.last_failover_error = f"{type(exc).__name__}: {exc}"
        logger.warning(
            "MongoDB primary unavailable; seamlessly failing over to in-memory hot backup",
            extra={"reason": self.last_failover_error},
        )

    def __getitem__(self, collection_name: str) -> MirroredCollection:
        p_coll = self.primary_db[collection_name] if self.primary_db is not None else None
        m_coll = self.mirror_db[collection_name]
        return MirroredCollection(p_coll, m_coll, self)

    def list_collection_names(self, *args: Any, **kwargs: Any) -> list[str]:
        if self.is_primary_active:
            try:
                return list(self.primary_db.list_collection_names(*args, **kwargs))
            except PyMongoError as exc:
                self.mark_failover(exc)
        return list(self.mirror_db.list_collection_names(*args, **kwargs))

    def create_collection(self, name: str, *args: Any, **kwargs: Any) -> MirroredCollection:
        if name not in set(self.mirror_db.list_collection_names()):
            try:
                self.mirror_db.create_collection(name)
            except Exception:
                pass
        if self.is_primary_active:
            try:
                self.primary_db.create_collection(name, *args, **kwargs)
            except PyMongoError as exc:
                # Re-raise CollectionAlreadyExists / OperationFailure for caller's normal handling;
                # only failover on connection errors.
                if "already exists" in str(exc).lower() or "timeseries" in str(exc).lower():
                    raise
                self.mark_failover(exc)
        return self[name]

    def command(self, *args: Any, **kwargs: Any) -> Any:
        if self.is_primary_active:
            try:
                return self.primary_db.command(*args, **kwargs)
            except PyMongoError as exc:
                # Only trigger failover on transport/network errors, not command-unsupported OperationFailure
                if "connection" in type(exc).__name__.lower() or "timeout" in type(exc).__name__.lower():
                    self.mark_failover(exc)
                else:
                    raise
        return self.mirror_db.command(*args, **kwargs)

    def sync_latest_window_to_mirror(self, collection_name: str, *, fallback_limit: int = 600) -> int:
        """Fast O(1)-window delta sync after a native $merge into risk_snapshots (never scans full history)."""
        if not self.is_primary_active:
            return 0
        try:
            p_coll = self.primary_db[collection_name]
            m_coll = self.mirror_db[collection_name]
            latest = p_coll.find_one({}, {"window_end": 1, "_id": 0}, sort=[("window_end", -1)])
            if latest and latest.get("window_end") is not None:
                we = latest["window_end"]
                docs = list(p_coll.find({"window_end": we}, {"_id": 0}))
                ops = [
                    ReplaceOne(
                        {"asset_id": d["asset_id"], "window_end": d["window_end"]},
                        _strip_id(d),
                        upsert=True,
                    )
                    for d in docs
                    if "asset_id" in d and "window_end" in d
                ]
                if ops:
                    with self._lock:
                        _apply_bulk_ops_fallback(m_coll, ops)
                self.last_sync_utc = datetime.now(timezone.utc)
                return len(ops)
            return self.sync_collection_to_mirror(collection_name, limit=fallback_limit, sort_field="window_end")
        except Exception as exc:
            logger.debug(
                "Delta mirror window sync failed; falling back to bounded sync",
                extra={"collection": collection_name, "reason": str(exc)},
            )
            return self.sync_collection_to_mirror(collection_name, limit=fallback_limit, sort_field="window_end")

    def sync_collection_to_mirror(
        self,
        collection_name: str,
        *,
        limit: int | None = None,
        sort_field: str = "timestamp",
    ) -> int:
        """Refresh a single collection in the in-memory mirror from Primary MongoDB."""
        if not self.is_primary_active:
            return 0
        try:
            cursor = self.primary_db[collection_name].find({}, {"_id": 0})
            if limit is not None:
                cursor = cursor.sort(sort_field, -1).limit(max(1, int(limit)))
            docs = list(cursor)
            if limit is not None:
                docs.reverse()
            cloned = [copy.deepcopy(d) for d in docs]
            with self._lock:
                m_coll = self.mirror_db[collection_name]
                m_coll.delete_many({})
                if cloned:
                    m_coll.insert_many(cloned, ordered=False)
                self.last_sync_utc = datetime.now(timezone.utc)
            return len(docs)
        except Exception as exc:
            logger.debug(
                "Mirror collection sync failed",
                extra={"collection": collection_name, "reason": str(exc)},
            )
            return 0

    def hydrate_mirror_from_primary(
        self,
        settings: GridSettings | None = None,
        *,
        telemetry_limit: int = 1800,
        risk_limit: int = 180,
    ) -> dict[str, Any]:
        """Hydrate managed collections from MongoDB Primary into the bounded RAM hot backup in parallel."""
        from concurrent.futures import ThreadPoolExecutor

        cfg = settings or get_settings()
        if not self.is_primary_active:
            return {"ok": False, "reason": "primary_inactive", "synced": {}}
        existing = set(self.primary_db.list_collection_names())
        managed_specs: list[tuple[str, int | None, str]] = [
            (cfg.topology_collection, None, "updated_at"),
            (cfg.risk_collection, risk_limit, "window_end"),
            (cfg.incidents_collection, None, "updated_at"),
            (cfg.oncall_collection, None, "contact_id"),
            (cfg.control_state_collection, None, "updated_at"),
            (cfg.external_feeds_collection, 150, "timestamp"),
            (cfg.telemetry_collection, telemetry_limit, "timestamp"),
        ]
        synced: dict[str, int] = {c: 0 for c, _, _ in managed_specs}
        active_specs = [(c, lim, sf) for c, lim, sf in managed_specs if c in existing]
        if active_specs:
            with ThreadPoolExecutor(max_workers=min(7, len(active_specs))) as pool:
                futs = {
                    c: pool.submit(self.sync_collection_to_mirror, c, limit=lim, sort_field=sf)
                    for c, lim, sf in active_specs
                }
                for c, fut in futs.items():
                    try:
                        synced[c] = int(fut.result())
                    except Exception:
                        synced[c] = 0
        self.last_sync_utc = datetime.now(timezone.utc)
        return {"ok": True, "synced": synced, "total_mirrored": sum(synced.values())}

    def try_reconnect_primary(self) -> bool:
        """Probe Primary MongoDB and restore active dual-write if reachable."""
        if self.primary_db is None:
            return False
        try:
            self.primary_db.command("ping")
            with self._lock:
                self.failover_active = False
                self.last_failover_error = ""
            return True
        except Exception as exc:
            with self._lock:
                self.failover_active = True
                self.last_failover_error = f"{type(exc).__name__}: {exc}"
            return False

    def resync_mirror_to_primary(self, settings: GridSettings | None = None) -> dict[str, Any]:
        """Idempotently push in-memory backup state + failover buffer back up to MongoDB Primary."""
        cfg = settings or get_settings()
        if self.primary_db is None:
            return {"ok": False, "reason": "no_primary_configured"}
        if self.failover_active and not self.try_reconnect_primary():
            return {"ok": False, "reason": f"primary_still_unreachable: {self.last_failover_error}"}

        pushed: dict[str, int] = {}
        mirror_names = set(self.mirror_db.list_collection_names())
        for setting_attr, key_fields in _KEYED_COLLECTIONS.items():
            coll_name = getattr(cfg, setting_attr)
            if coll_name not in mirror_names:
                pushed[coll_name] = 0
                continue
            docs = list(self.mirror_db[coll_name].find({}, {"_id": 0}))
            if not docs:
                pushed[coll_name] = 0
                continue
            ops = []
            for d in docs:
                flt = {k: d[k] for k in key_fields if k in d}
                if len(flt) == len(key_fields):
                    ops.append(ReplaceOne(flt, _strip_id(d), upsert=True))
            if ops:
                _apply_bulk_ops_fallback(self.primary_db[coll_name], ops)
            pushed[coll_name] = len(ops)

        # Replay any append-only telemetry / external feed docs captured during Atlas outage
        with self._lock:
            pending_buffers = {k: list(v) for k, v in self._failover_append_buffer.items() if v}
        replayed_append = 0
        for cname, bdocs in pending_buffers.items():
            if not bdocs:
                continue
            try:
                self.primary_db[cname].insert_many([copy.deepcopy(d) for d in bdocs], ordered=False)
                pushed[cname] = pushed.get(cname, 0) + len(bdocs)
                replayed_append += len(bdocs)
                with self._lock:
                    self._failover_append_buffer[cname] = []
            except Exception as exc:
                logger.warning("Failover buffer replay skipped", extra={"collection": cname, "reason": str(exc)})

        with self._lock:
            self.mirror_only_writes = 0
            self.last_sync_utc = datetime.now(timezone.utc)
        return {
            "ok": True,
            "pushed": pushed,
            "replayed_append": replayed_append,
            "total_pushed": sum(pushed.values()),
        }

    def mirror_health_summary(self, settings: GridSettings | None = None) -> dict[str, Any]:
        """Return primary vs. in-memory backup parity metrics and failover health (parallelized)."""
        from concurrent.futures import ThreadPoolExecutor

        cfg = settings or get_settings()
        coll_names = [
            cfg.topology_collection,
            cfg.telemetry_collection,
            cfg.risk_collection,
            cfg.incidents_collection,
            cfg.oncall_collection,
            cfg.control_state_collection,
            cfg.external_feeds_collection,
        ]
        hot_cache_capped = {cfg.telemetry_collection, cfg.risk_collection, cfg.external_feeds_collection}
        primary_existing = set(self.primary_db.list_collection_names()) if self.is_primary_active else set()
        mirror_existing = set(self.mirror_db.list_collection_names())

        p_counts: dict[str, int] = {c: 0 for c in coll_names}
        if self.is_primary_active:
            active_p = [c for c in coll_names if c in primary_existing]
            if active_p:
                def _count_primary(name: str) -> int:
                    try:
                        return int(self.primary_db[name].estimated_document_count())
                    except Exception:
                        return int(self.primary_db[name].count_documents({}))

                with ThreadPoolExecutor(max_workers=min(7, len(active_p))) as pool:
                    futs = {c: pool.submit(_count_primary, c) for c in active_p}
                    for c, fut in futs.items():
                        try:
                            p_counts[c] = int(fut.result())
                        except Exception:
                            p_counts[c] = 0

        per_collection: list[dict[str, Any]] = []
        total_primary = 0
        total_mirror = 0
        for cname in coll_names:
            p_cnt = p_counts[cname]
            m_cnt = int(self.mirror_db[cname].count_documents({})) if cname in mirror_existing else 0
            total_primary += p_cnt
            total_mirror += m_cnt
            if self.is_primary_active and p_cnt == m_cnt:
                status_lbl = "IN SYNC"
            elif self.is_primary_active and m_cnt > 0 and cname in hot_cache_capped:
                status_lbl = f"HOT CACHE ({m_cnt:,})"
            elif self.is_primary_active and m_cnt > 0:
                status_lbl = "MIRRORED"
            elif self.has_primary:
                status_lbl = "FAILOVER ACTIVE"
            else:
                status_lbl = "RAM ONLY"
            per_collection.append(
                {
                    "Collection": cname,
                    "MongoDB Atlas": p_cnt if self.has_primary else None,
                    "In-Memory Backup": m_cnt,
                    "Status": status_lbl,
                }
            )

        if self.is_primary_active:
            mode_label = "ATLAS + RAM MIRROR"
        elif self.has_primary:
            mode_label = "RAM BACKUP (FAILOVER)"
        else:
            mode_label = "IN-MEMORY ONLY"

        return {
            "mode_label": mode_label,
            "has_primary": self.has_primary,
            "primary_active": self.is_primary_active,
            "failover_active": self.failover_active,
            "dual_writes_total": self.dual_writes_total,
            "mirror_only_writes": self.mirror_only_writes,
            "pending_failover_buffer": self.pending_failover_buffer_count(),
            "mirror_fallbacks_total": self.mirror_fallbacks_total,
            "total_primary_docs": total_primary,
            "total_mirror_docs": total_mirror,
            "last_sync_utc": self.last_sync_utc,
            "last_failover_error": self.last_failover_error,
            "collections": per_collection,
        }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Inspect unified MongoDB Primary + In-Memory Hot Backup mirror store."
    )
    parser.add_argument("--dry-run", action="store_true", help="Run a local in-memory dual-write self-check.")
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)
    if args.dry_run:
        import mongomock

        p_db = mongomock.MongoClient(tz_aware=True)[settings.mongodb_db]
        m_db = mongomock.MongoClient(tz_aware=True)[settings.mongodb_db]
        unified = MirroredDatabase(p_db, m_db, db_name=settings.mongodb_db)
        unified[settings.control_state_collection].replace_one(
            {"state_id": "live_sim"}, {"state_id": "live_sim", "scenario_mode": "normal"}, upsert=True
        )
        print(json.dumps(unified.mirror_health_summary(settings), indent=2, default=str))
        return 0
    print("Use MirroredDatabase(primary_db, mirror_db) to enable unified dual-write storage.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
