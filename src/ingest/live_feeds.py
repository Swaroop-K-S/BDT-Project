"""Live external telemetry connectors for the Bengaluru Hybrid Digital Twin.

Provides:
- ``OpenMeteoWeatherClient``: Batch-fetches live ``temperature_2m``,
  ``relative_humidity_2m``, and ``wind_speed_10m`` from Open-Meteo (no API key)
  for real substation coordinates with 5-minute in-memory TTL caching and
  MongoDB ``external_grid_feeds`` persistence.
- ``KptclSldcClient``: Defensively scrapes live Karnataka state demand (MW),
  BESCOM load (MW), total generation (MW), and grid frequency (Hz) from
  ``https://kptclsldc.in/Snapshot.aspx`` (with ``https://kptclsldc.in/``
  fallback), caching the last valid live snapshot in MongoDB
  ``external_grid_feeds`` so transient portal outages never interrupt streaming.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import requests
from bs4 import BeautifulSoup
from pymongo.database import Database

from src.config import GridSettings, get_settings
from src.db.connection import get_external_feeds_collection
from src.logging_utils import configure_logging, get_logger
from src.models import AssetType, GridAsset

logger = get_logger(__name__)

OPEN_METEO_FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
KPTCL_SLDC_SNAPSHOT_URL = "https://kptclsldc.in/Snapshot.aspx"
KPTCL_SLDC_FALLBACK_URL = "https://kptclsldc.in/"

SLDC_FEED_ID = "kptcl_sldc_latest"
WEATHER_FEED_ID = "open_meteo_weather"


@dataclass(frozen=True)
class SubstationWeather:
    """Live or fallback ambient weather metrics for one substation."""

    substation_id: str
    lat: float
    lon: float
    temperature_c: float
    relative_humidity_pct: float
    wind_speed_kmh: float
    source: str  # "open-meteo" | "open-meteo-cached" | "synthetic_fallback"
    fetched_at: datetime


@dataclass(frozen=True)
class KptclSldcSnapshot:
    """Live or cached Karnataka SLDC / BESCOM grid operating snapshot."""

    karnataka_demand_mw: float
    bescom_mw: float
    generation_mw: float
    grid_freq_hz: float
    source: str  # "kptcl_sldc_live" | "kptcl_sldc_cached" | "synthetic_fallback"
    fetched_at: datetime
    source_url: str | None = None


@dataclass(frozen=True)
class HybridExternalContext:
    """Combined live external telemetry context consumed by the hybrid physics engine."""

    sldc: KptclSldcSnapshot
    weather_by_substation: dict[str, SubstationWeather] = field(default_factory=dict)
    avg_ambient_c: float = 29.5
    avg_wind_speed_kmh: float = 9.0
    weather_source: str = "synthetic_fallback"

    @property
    def is_live(self) -> bool:
        return (
            self.sldc.source in {"kptcl_sldc_live", "kptcl_sldc_cached"}
            or self.weather_source in {"open-meteo", "open-meteo-cached"}
        )


def _diurnal_bengaluru_ambient(now_utc: datetime) -> tuple[float, float, float]:
    """Deterministic realistic Bengaluru ambient weather fallback (IST = UTC+5:30)."""
    ist_hour = (now_utc.hour + 5.5 + now_utc.minute / 60.0) % 24.0
    # Coolest ~05:30 (~22.5C), warmest ~14:30 (~31.5C)
    temp_c = round(27.0 + 4.5 * math.sin((ist_hour - 8.5) * math.pi / 12.0), 2)
    humidity = round(max(35.0, min(88.0, 66.0 - 16.0 * math.sin((ist_hour - 8.5) * math.pi / 12.0))), 1)
    wind_kmh = round(9.5 + 3.0 * math.cos((ist_hour - 15.0) * math.pi / 12.0), 1)
    return temp_c, humidity, wind_kmh


def _diurnal_bengaluru_sldc_fallback(now_utc: datetime) -> KptclSldcSnapshot:
    """Deterministic realistic Karnataka / BESCOM MW & 50Hz fallback when SLDC portal is unreachable."""
    ist_hour = (now_utc.hour + 5.5 + now_utc.minute / 60.0) % 24.0
    # BESCOM typical range: ~3,200 MW night to ~5,400 MW afternoon/evening peak
    diurnal = 0.78 + 0.24 * math.sin((ist_hour - 7.5) * math.pi / 12.0)
    bescom_mw = round(4350.0 * diurnal, 1)
    karnataka_mw = round(bescom_mw * 2.45, 1)
    gen_mw = round(karnataka_mw * 0.985, 1)
    return KptclSldcSnapshot(
        karnataka_demand_mw=karnataka_mw,
        bescom_mw=bescom_mw,
        generation_mw=gen_mw,
        grid_freq_hz=50.01,
        source="synthetic_fallback",
        fetched_at=now_utc,
        source_url=None,
    )


class OpenMeteoWeatherClient:
    """Batch Open-Meteo ambient weather client with 5-minute TTL cache & graceful fallback."""

    def __init__(
        self,
        *,
        base_url: str = OPEN_METEO_FORECAST_URL,
        ttl_seconds: float = 300.0,
        timeout_seconds: float = 8.0,
        offline_only: bool = False,
    ) -> None:
        self.base_url = base_url
        self.ttl_seconds = max(1.0, float(ttl_seconds))
        self.timeout_seconds = max(1.0, float(timeout_seconds))
        self.offline_only = offline_only
        self._cache_key: tuple[tuple[str, float, float], ...] | None = None
        self._cache_expires_mono: float = 0.0
        self._cached_result: dict[str, SubstationWeather] | None = None

    def clear_cache(self) -> None:
        self._cache_key = None
        self._cache_expires_mono = 0.0
        self._cached_result = None

    def fetch_for_substations(
        self,
        substations: list[tuple[str, float, float]],
        *,
        db: Database[dict[str, Any]] | None = None,
        settings: GridSettings | None = None,
        now: datetime | None = None,
    ) -> dict[str, SubstationWeather]:
        """Batch-fetch current ambient temperature, humidity, and wind speed per substation."""
        ts = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        if not substations:
            return {}

        norm_key = tuple((sid, round(float(lat), 4), round(float(lon), 4)) for sid, lat, lon in substations)
        mono_now = time.monotonic()
        if (
            self._cached_result is not None
            and self._cache_key == norm_key
            and mono_now < self._cache_expires_mono
        ):
            return dict(self._cached_result)

        if not self.offline_only:
            try:
                lats = ",".join(f"{lat:.4f}" for _, lat, _ in norm_key)
                lons = ",".join(f"{lon:.4f}" for _, _, lon in norm_key)
                resp = requests.get(
                    self.base_url,
                    params={
                        "latitude": lats,
                        "longitude": lons,
                        "current": "temperature_2m,relative_humidity_2m,wind_speed_10m",
                        "timezone": "UTC",
                    },
                    headers={"User-Agent": "GridRiskEngine-ADMS/2.4"},
                    timeout=self.timeout_seconds,
                )
                resp.raise_for_status()
                payload = resp.json()
                entries = payload if isinstance(payload, list) else [payload]

                result: dict[str, SubstationWeather] = {}
                for idx, (sid, lat, lon) in enumerate(norm_key):
                    item = entries[idx] if idx < len(entries) else entries[0]
                    curr = item.get("current") or {}
                    t_val = curr.get("temperature_2m")
                    h_val = curr.get("relative_humidity_2m")
                    w_val = curr.get("wind_speed_10m")
                    if t_val is None:
                        raise ValueError("Missing temperature_2m in Open-Meteo response")
                    result[sid] = SubstationWeather(
                        substation_id=sid,
                        lat=lat,
                        lon=lon,
                        temperature_c=round(float(t_val), 2),
                        relative_humidity_pct=round(float(h_val if h_val is not None else 55.0), 1),
                        wind_speed_kmh=round(float(w_val if w_val is not None else 8.0), 1),
                        source="open-meteo",
                        fetched_at=ts,
                    )

                self._cache_key = norm_key
                self._cached_result = dict(result)
                self._cache_expires_mono = mono_now + self.ttl_seconds
                self._persist_mongo_cache(db, settings, result, ts)
                logger.info(
                    "Fetched live Open-Meteo weather batch",
                    extra={
                        "substations": len(result),
                        "avg_temp_c": round(
                            sum(w.temperature_c for w in result.values()) / len(result), 2
                        ),
                    },
                )
                return result
            except Exception as exc:
                logger.warning(
                    "Open-Meteo weather fetch failed; falling back to cache/synthetic",
                    extra={"reason": f"{type(exc).__name__}: {exc}"},
                )

        # Fallback 1: in-memory stale cache if available
        if self._cached_result is not None and self._cache_key == norm_key:
            return {
                sid: SubstationWeather(
                    substation_id=w.substation_id,
                    lat=w.lat,
                    lon=w.lon,
                    temperature_c=w.temperature_c,
                    relative_humidity_pct=w.relative_humidity_pct,
                    wind_speed_kmh=w.wind_speed_kmh,
                    source="open-meteo-cached",
                    fetched_at=w.fetched_at,
                )
                for sid, w in self._cached_result.items()
            }

        # Fallback 2: MongoDB external_grid_feeds cached weather
        cached_mongo = self._load_mongo_cache(db, settings, norm_key)
        if cached_mongo:
            return cached_mongo

        # Fallback 3: deterministic Bengaluru seasonal profile
        base_t, base_h, base_w = _diurnal_bengaluru_ambient(ts)
        fallback: dict[str, SubstationWeather] = {}
        for idx, (sid, lat, lon) in enumerate(norm_key):
            offset = round(((idx % 3) - 1) * 0.4, 2)
            fallback[sid] = SubstationWeather(
                substation_id=sid,
                lat=lat,
                lon=lon,
                temperature_c=round(base_t + offset, 2),
                relative_humidity_pct=base_h,
                wind_speed_kmh=base_w,
                source="synthetic_fallback",
                fetched_at=ts,
            )
        return fallback

    def _persist_mongo_cache(
        self,
        db: Database[dict[str, Any]] | None,
        settings: GridSettings | None,
        weather_map: dict[str, SubstationWeather],
        fetched_at: datetime,
    ) -> None:
        if db is None or not weather_map:
            return
        try:
            cfg = settings or get_settings()
            avg_t = round(sum(w.temperature_c for w in weather_map.values()) / len(weather_map), 2)
            avg_h = round(sum(w.relative_humidity_pct for w in weather_map.values()) / len(weather_map), 1)
            avg_w = round(sum(w.wind_speed_kmh for w in weather_map.values()) / len(weather_map), 1)
            doc = {
                "feed_id": WEATHER_FEED_ID,
                "provider": "open-meteo",
                "fetched_at": fetched_at,
                "avg_ambient_c": avg_t,
                "avg_humidity_pct": avg_h,
                "avg_wind_speed_kmh": avg_w,
                "substations": {
                    sid: {
                        "lat": w.lat,
                        "lon": w.lon,
                        "temperature_c": w.temperature_c,
                        "relative_humidity_pct": w.relative_humidity_pct,
                        "wind_speed_kmh": w.wind_speed_kmh,
                    }
                    for sid, w in weather_map.items()
                },
            }
            get_external_feeds_collection(db=db, settings=cfg).replace_one(
                {"feed_id": WEATHER_FEED_ID}, doc, upsert=True
            )
        except Exception as exc:
            logger.debug("Could not persist Open-Meteo cache to MongoDB", extra={"reason": str(exc)})

    def _load_mongo_cache(
        self,
        db: Database[dict[str, Any]] | None,
        settings: GridSettings | None,
        norm_key: tuple[tuple[str, float, float], ...],
    ) -> dict[str, SubstationWeather] | None:
        if db is None:
            return None
        try:
            cfg = settings or get_settings()
            doc = get_external_feeds_collection(db=db, settings=cfg).find_one(
                {"feed_id": WEATHER_FEED_ID}, {"_id": 0}
            )
            if not doc or not isinstance(doc.get("substations"), dict):
                return None
            fetched_at = doc.get("fetched_at") or datetime.now(timezone.utc)
            avg_t = float(doc.get("avg_ambient_c", 29.0))
            avg_h = float(doc.get("avg_humidity_pct", 55.0))
            avg_w = float(doc.get("avg_wind_speed_kmh", 8.0))
            out: dict[str, SubstationWeather] = {}
            for sid, lat, lon in norm_key:
                entry = doc["substations"].get(sid) or {}
                out[sid] = SubstationWeather(
                    substation_id=sid,
                    lat=lat,
                    lon=lon,
                    temperature_c=round(float(entry.get("temperature_c", avg_t)), 2),
                    relative_humidity_pct=round(float(entry.get("relative_humidity_pct", avg_h)), 1),
                    wind_speed_kmh=round(float(entry.get("wind_speed_kmh", avg_w)), 1),
                    source="open-meteo-cached",
                    fetched_at=fetched_at,
                )
            return out
        except Exception:
            return None


def _extract_float(text: str) -> float | None:
    cleaned = text.replace(",", "").strip()
    m = re.search(r"-?\d+(?:\.\d+)?", cleaned)
    return float(m.group(0)) if m else None


def parse_kptcl_sldc_html(html_text: str) -> dict[str, float]:
    """Defensively extract Karnataka demand (MW), BESCOM (MW), generation (MW), and frequency (Hz)."""
    soup = BeautifulSoup(html_text, "html.parser")
    extracted: dict[str, float] = {}

    def _consider_pair(label: str, val_text: str) -> None:
        low = re.sub(r"\s+", " ", label).strip().lower()
        val = _extract_float(val_text)
        if val is None:
            return
        if "bescom" in low and 400.0 <= val <= 15000.0:
            extracted.setdefault("bescom_mw", val)
        elif (
            ("state demand" in low or "karnataka demand" in low or "total demand" in low or low == "demand")
            and 1500.0 <= val <= 35000.0
        ):
            extracted.setdefault("karnataka_demand_mw", val)
        elif (
            ("total generation" in low or "state generation" in low or "generation" in low)
            and 1000.0 <= val <= 35000.0
        ):
            extracted.setdefault("generation_mw", val)
        elif ("freq" in low or "frequency" in low) and 47.0 <= val <= 53.0:
            extracted.setdefault("grid_freq_hz", val)

    # Pass 1: HTML table rows (label cell -> numeric value cell)
    for row in soup.find_all("tr"):
        cells = [c.get_text(" ", strip=True) for c in row.find_all(["th", "td"])]
        for i in range(len(cells) - 1):
            _consider_pair(cells[i], cells[i + 1])

    # Pass 2: Flat visible text regex fallback (for ASP.NET labels / spans / cards)
    flat_text = re.sub(r"\s+", " ", soup.get_text(" ", strip=True))
    regex_rules: list[tuple[str, str, float, float]] = [
        ("bescom_mw", r"BESCOM(?:\s*(?:Load|Demand|MW))?\s*[:\-]?\s*([\d,]+(?:\.\d+)?)", 400.0, 15000.0),
        (
            "karnataka_demand_mw",
            r"(?:Karnataka\s+State\s+Demand|State\s+Demand|Total\s+Demand)\s*[:\-]?\s*([\d,]+(?:\.\d+)?)",
            1500.0,
            35000.0,
        ),
        (
            "generation_mw",
            r"(?:Total\s+Generation|State\s+Generation|Generation)\s*[:\-]?\s*([\d,]+(?:\.\d+)?)",
            1000.0,
            35000.0,
        ),
        (
            "grid_freq_hz",
            r"(?:Grid\s+)?Freq(?:uency)?\s*[:\-]?\s*(\d{2}(?:\.\d+)?)\s*(?:Hz)?",
            47.0,
            53.0,
        ),
    ]
    for key, pattern, lo, hi in regex_rules:
        if key in extracted:
            continue
        m = re.search(pattern, flat_text, flags=re.IGNORECASE)
        if m:
            val = float(m.group(1).replace(",", ""))
            if lo <= val <= hi:
                extracted[key] = val

    return extracted


class KptclSldcClient:
    """Live Karnataka SLDC & BESCOM load/frequency client with MongoDB cache fallback."""

    def __init__(
        self,
        *,
        snapshot_url: str = KPTCL_SLDC_SNAPSHOT_URL,
        fallback_url: str = KPTCL_SLDC_FALLBACK_URL,
        timeout_seconds: float = 8.0,
        ttl_seconds: float = 60.0,
        offline_only: bool = False,
    ) -> None:
        self.snapshot_url = snapshot_url
        self.fallback_url = fallback_url
        self.timeout_seconds = max(1.0, float(timeout_seconds))
        self.ttl_seconds = max(1.0, float(ttl_seconds))
        self.offline_only = offline_only
        self._last_mono: float = 0.0
        self._cached_snap: KptclSldcSnapshot | None = None

    def fetch_latest(
        self,
        *,
        db: Database[dict[str, Any]] | None = None,
        settings: GridSettings | None = None,
        now: datetime | None = None,
    ) -> KptclSldcSnapshot:
        """Fetch live KPTCL SLDC telemetry or fall back to cached MongoDB snapshot / synthetic baseline."""
        ts = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        mono_now = time.monotonic()
        if self._cached_snap is not None and (mono_now - self._last_mono) < self.ttl_seconds:
            return self._cached_snap

        if not self.offline_only:
            for url in (self.snapshot_url, self.fallback_url):
                try:
                    resp = requests.get(
                        url,
                        headers={"User-Agent": "GridRiskEngine-ADMS/2.4 (KPTCL-SLDC Monitor)"},
                        timeout=self.timeout_seconds,
                    )
                    resp.raise_for_status()
                    parsed = parse_kptcl_sldc_html(resp.text)
                    if parsed and ("bescom_mw" in parsed or "karnataka_demand_mw" in parsed or "grid_freq_hz" in parsed):
                        fallback_ref = _diurnal_bengaluru_sldc_fallback(ts)
                        karnataka_mw = parsed.get("karnataka_demand_mw")
                        bescom_mw = parsed.get("bescom_mw")
                        if bescom_mw is None and karnataka_mw is not None:
                            bescom_mw = round(karnataka_mw * 0.41, 1)
                        elif karnataka_mw is None and bescom_mw is not None:
                            karnataka_mw = round(bescom_mw * 2.44, 1)
                        elif bescom_mw is None and karnataka_mw is None:
                            bescom_mw = fallback_ref.bescom_mw
                            karnataka_mw = fallback_ref.karnataka_demand_mw

                        gen_mw = parsed.get("generation_mw", round(float(karnataka_mw) * 0.985, 1))
                        freq_hz = parsed.get("grid_freq_hz", fallback_ref.grid_freq_hz)

                        snap = KptclSldcSnapshot(
                            karnataka_demand_mw=round(float(karnataka_mw), 1),
                            bescom_mw=round(float(bescom_mw), 1),
                            generation_mw=round(float(gen_mw), 1),
                            grid_freq_hz=round(float(freq_hz), 3),
                            source="kptcl_sldc_live",
                            fetched_at=ts,
                            source_url=url,
                        )
                        self._cached_snap = snap
                        self._last_mono = mono_now
                        self._persist_mongo_snapshot(db, settings, snap)
                        logger.info(
                            "Fetched live KPTCL SLDC snapshot",
                            extra={
                                "bescom_mw": snap.bescom_mw,
                                "karnataka_demand_mw": snap.karnataka_demand_mw,
                                "grid_freq_hz": snap.grid_freq_hz,
                                "url": url,
                            },
                        )
                        return snap
                except Exception as exc:
                    logger.warning(
                        "KPTCL SLDC endpoint unavailable",
                        extra={"url": url, "reason": f"{type(exc).__name__}: {exc}"},
                    )

        # Fallback 1: Last valid live snapshot cached in MongoDB external_grid_feeds
        mongo_cached = self._load_mongo_snapshot(db, settings)
        if mongo_cached is not None:
            return mongo_cached

        # Fallback 2: Deterministic realistic Bengaluru diurnal profile
        return _diurnal_bengaluru_sldc_fallback(ts)

    def _persist_mongo_snapshot(
        self,
        db: Database[dict[str, Any]] | None,
        settings: GridSettings | None,
        snap: KptclSldcSnapshot,
    ) -> None:
        if db is None:
            return
        try:
            cfg = settings or get_settings()
            doc = {
                "feed_id": SLDC_FEED_ID,
                "provider": "kptcl_sldc",
                "source": snap.source,
                "source_url": snap.source_url,
                "karnataka_demand_mw": snap.karnataka_demand_mw,
                "bescom_mw": snap.bescom_mw,
                "generation_mw": snap.generation_mw,
                "grid_freq_hz": snap.grid_freq_hz,
                "fetched_at": snap.fetched_at,
            }
            get_external_feeds_collection(db=db, settings=cfg).replace_one(
                {"feed_id": SLDC_FEED_ID}, doc, upsert=True
            )
        except Exception as exc:
            logger.debug("Could not persist KPTCL SLDC snapshot to MongoDB", extra={"reason": str(exc)})

    def _load_mongo_snapshot(
        self,
        db: Database[dict[str, Any]] | None,
        settings: GridSettings | None,
    ) -> KptclSldcSnapshot | None:
        if db is None:
            return None
        try:
            cfg = settings or get_settings()
            doc = get_external_feeds_collection(db=db, settings=cfg).find_one(
                {"feed_id": SLDC_FEED_ID}, {"_id": 0}
            )
            if not doc or doc.get("bescom_mw") is None:
                return None
            return KptclSldcSnapshot(
                karnataka_demand_mw=round(float(doc["karnataka_demand_mw"]), 1),
                bescom_mw=round(float(doc["bescom_mw"]), 1),
                generation_mw=round(float(doc.get("generation_mw", doc["karnataka_demand_mw"])), 1),
                grid_freq_hz=round(float(doc.get("grid_freq_hz", 50.0)), 3),
                source="kptcl_sldc_cached",
                fetched_at=doc.get("fetched_at") or datetime.now(timezone.utc),
                source_url=doc.get("source_url"),
            )
        except Exception:
            return None


def fetch_live_hybrid_context(
    db: Database[dict[str, Any]] | None,
    assets: list[GridAsset],
    *,
    settings: GridSettings | None = None,
    weather_client: OpenMeteoWeatherClient | None = None,
    sldc_client: KptclSldcClient | None = None,
    now: datetime | None = None,
    offline_only: bool = False,
) -> HybridExternalContext:
    """Gather live/cached KPTCL SLDC demand+frequency and Open-Meteo weather per substation."""
    ts = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    w_client = weather_client or OpenMeteoWeatherClient(offline_only=offline_only)
    s_client = sldc_client or KptclSldcClient(offline_only=offline_only)

    sub_coords: list[tuple[str, float, float]] = []
    seen_subs: set[str] = set()
    for asset in assets:
        if asset.asset_type == AssetType.SUBSTATION and asset.substation_id not in seen_subs:
            lon, lat = asset.location.coordinates
            sub_coords.append((asset.substation_id, lat, lon))
            seen_subs.add(asset.substation_id)
    if not sub_coords:
        for asset in assets:
            if asset.substation_id not in seen_subs:
                lon, lat = asset.location.coordinates
                sub_coords.append((asset.substation_id, lat, lon))
                seen_subs.add(asset.substation_id)

    sldc = s_client.fetch_latest(db=db, settings=settings, now=ts)
    weather_map = w_client.fetch_for_substations(sub_coords, db=db, settings=settings, now=ts)

    if weather_map:
        avg_temp = round(sum(w.temperature_c for w in weather_map.values()) / len(weather_map), 2)
        avg_wind = round(sum(w.wind_speed_kmh for w in weather_map.values()) / len(weather_map), 1)
        sources = {w.source for w in weather_map.values()}
        w_source = (
            "open-meteo"
            if "open-meteo" in sources
            else "open-meteo-cached"
            if "open-meteo-cached" in sources
            else "synthetic_fallback"
        )
    else:
        avg_temp, _, avg_wind = _diurnal_bengaluru_ambient(ts)
        w_source = "synthetic_fallback"

    return HybridExternalContext(
        sldc=sldc,
        weather_by_substation=weather_map,
        avg_ambient_c=avg_temp,
        avg_wind_speed_kmh=avg_wind,
        weather_source=w_source,
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Inspect live Open-Meteo ambient weather and KPTCL SLDC grid feeds for Bengaluru."
    )
    parser.add_argument("--offline-only", action="store_true", help="Skip external HTTP calls and emit fallback.")
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)

    sldc = KptclSldcClient(offline_only=args.offline_only).fetch_latest()
    weather = OpenMeteoWeatherClient(offline_only=args.offline_only).fetch_for_substations(
        [("SUB-BLR-CENTER", 12.9716, 77.5946)]
    )
    sample_w = weather["SUB-BLR-CENTER"]
    print(
        json.dumps(
            {
                "sldc": {
                    "karnataka_demand_mw": sldc.karnataka_demand_mw,
                    "bescom_mw": sldc.bescom_mw,
                    "generation_mw": sldc.generation_mw,
                    "grid_freq_hz": sldc.grid_freq_hz,
                    "source": sldc.source,
                },
                "weather_bengaluru": {
                    "temperature_c": sample_w.temperature_c,
                    "relative_humidity_pct": sample_w.relative_humidity_pct,
                    "wind_speed_kmh": sample_w.wind_speed_kmh,
                    "source": sample_w.source,
                },
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
