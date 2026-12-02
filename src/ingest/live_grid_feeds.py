"""Production-resilient Live Karnataka (KPTCL SLDC) & Bengaluru Weather collectors.

Provides:
- ``KptclSldcCollector``: Polls KPTCL SLDC every 60s (8s timeout, realistic
  User-Agent, defensive BeautifulSoup parsing) across:
    * ``https://kptclsldc.in/``: State Demand (MW), State Generation (MW),
      NCEP Renewables (MW), Pavagada Solar (MW), and all 5 ESCOM loads
      (``BESCOM``, ``HESCOM``, ``GESCOM``, ``CESC``, ``MESCOM``).
    * ``https://kptclsldc.in/Snapshot.aspx``: Grid Frequency (Hz), Schedule vs.
      Actual drawal (MW), CGS (MW), and UI Deviation (MW), validating
      ``47.0 <= freq_hz <= 53.0`` and filtering ``0.000`` sensor dropouts back
      to the last valid live reading.
    * ``https://kptclsldc.in/bescom.aspx``: Best-effort 220kV BESCOM station loads.
    * ``https://kptclsldc.in/maxminvolt.aspx``: Best-effort Max/Min voltage excursions.
- ``OpenMeteoWeatherCollector``: Batch-fetches live ``temperature_2m``,
  ``relative_humidity_2m``, and ``wind_speed_10m`` for real substation coordinates
  every 5 minutes (no API key required).
- Persists every fetched snapshot in MongoDB ``external_grid_feeds`` with schema
  ``{timestamp, source, status, payload}`` so MongoDB retains live provenance
  history and automatically supplies the last valid live reading on outages.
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
from pymongo import DESCENDING
from pymongo.database import Database

from src.config import GridSettings, get_settings
from src.db.connection import get_external_feeds_collection
from src.logging_utils import configure_logging, get_logger
from src.models import AssetType, GridAsset

logger = get_logger(__name__)

KPTCL_HOME_URL = "https://kptclsldc.in/"
KPTCL_SNAPSHOT_URL = "https://kptclsldc.in/Snapshot.aspx"
KPTCL_BESCOM_URL = "https://kptclsldc.in/bescom.aspx"
KPTCL_MAXMINVOLT_URL = "https://kptclsldc.in/maxminvolt.aspx"
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"

DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36 GridRiskEngine-ADMS/2.4"
)

ESCOM_NAMES: tuple[str, ...] = ("BESCOM", "HESCOM", "GESCOM", "CESC", "MESCOM")
FREQ_MIN_VALID_HZ = 47.0
FREQ_MAX_VALID_HZ = 53.0


def is_valid_grid_frequency(freq_hz: float | None) -> bool:
    """Validate Indian grid frequency and reject 0.000 Hz / out-of-range sensor dropouts."""
    if freq_hz is None:
        return False
    return FREQ_MIN_VALID_HZ <= float(freq_hz) <= FREQ_MAX_VALID_HZ


def _extract_number(text: str) -> float | None:
    cleaned = text.replace(",", "").strip()
    match = re.search(r"-?\d+(?:\.\d+)?", cleaned)
    return float(match.group(0)) if match else None


def parse_kptcl_home_html(html_text: str) -> dict[str, Any]:
    """Parse State Demand, Generation, NCEP Renewables, Pavagada Solar, and 5 ESCOM loads."""
    soup = BeautifulSoup(html_text, "html.parser")
    data: dict[str, Any] = {"escoms": {}}

    def _match_kv(label: str, val_str: str) -> None:
        low = re.sub(r"\s+", " ", label).strip().lower()
        val = _extract_number(val_str)
        if val is None or val < 0:
            return
        for escom in ESCOM_NAMES:
            if escom.lower() in low and 50.0 <= val <= 15000.0:
                data["escoms"].setdefault(escom, round(val, 1))
                return
        if "pavagada" in low and 0.0 <= val <= 5000.0:
            data.setdefault("pavagada_solar_mw", round(val, 1))
        elif ("ncep" in low or "renewable" in low) and 0.0 <= val <= 20000.0:
            data.setdefault("ncep_renewables_mw", round(val, 1))
        elif (
            ("state demand" in low or "karnataka demand" in low or "total demand" in low or low == "demand")
            and 1500.0 <= val <= 35000.0
        ):
            data.setdefault("state_demand_mw", round(val, 1))
        elif (
            ("state generation" in low or "total generation" in low or low == "generation")
            and 1000.0 <= val <= 35000.0
        ):
            data.setdefault("state_generation_mw", round(val, 1))

    for row in soup.find_all("tr"):
        cells = [c.get_text(" ", strip=True) for c in row.find_all(["th", "td"])]
        for idx in range(len(cells) - 1):
            _match_kv(cells[idx], cells[idx + 1])

    flat = re.sub(r"\s+", " ", soup.get_text(" ", strip=True))
    regex_map: list[tuple[str, str, float, float]] = [
        ("state_demand_mw", r"(?:State|Karnataka|Total)\s+Demand\s*[:\-]?\s*([\d,]+(?:\.\d+)?)", 1500.0, 35000.0),
        ("state_generation_mw", r"(?:State|Total)\s+Generation\s*[:\-]?\s*([\d,]+(?:\.\d+)?)", 1000.0, 35000.0),
        ("ncep_renewables_mw", r"(?:NCEP(?:\s+Renewables)?|Renewables)\s*[:\-]?\s*([\d,]+(?:\.\d+)?)", 0.0, 20000.0),
        ("pavagada_solar_mw", r"Pavagada(?:\s+Solar)?\s*[:\-]?\s*([\d,]+(?:\.\d+)?)", 0.0, 5000.0),
    ]
    for key, pattern, lo, hi in regex_map:
        if key not in data:
            m = re.search(pattern, flat, flags=re.IGNORECASE)
            if m:
                val = float(m.group(1).replace(",", ""))
                if lo <= val <= hi:
                    data[key] = round(val, 1)

    for escom in ESCOM_NAMES:
        if escom not in data["escoms"]:
            m = re.search(
                rf"\b{escom}\b(?:\s*(?:Load|Demand|MW))?\s*[:\-]?\s*([\d,]+(?:\.\d+)?)",
                flat,
                flags=re.IGNORECASE,
            )
            if m:
                val = float(m.group(1).replace(",", ""))
                if 50.0 <= val <= 15000.0:
                    data["escoms"][escom] = round(val, 1)

    if "BESCOM" in data["escoms"]:
        data["bescom_mw"] = data["escoms"]["BESCOM"]
    return data


def parse_kptcl_snapshot_html(html_text: str) -> dict[str, Any]:
    """Parse Grid Frequency (Hz), Schedule vs. Actual drawal, CGS, and UI Deviation (MW)."""
    soup = BeautifulSoup(html_text, "html.parser")
    data: dict[str, Any] = {"freq_dropout_detected": False}

    def _record_freq(raw_val: float) -> None:
        if raw_val == 0.0 or not is_valid_grid_frequency(raw_val):
            data["freq_dropout_detected"] = True
            return
        data.setdefault("grid_freq_hz", round(raw_val, 3))

    def _match_kv(label: str, val_str: str) -> None:
        low = re.sub(r"\s+", " ", label).strip().lower()
        val = _extract_number(val_str)
        if val is None:
            return
        if "freq" in low:
            _record_freq(val)
        elif "schedule" in low and "unscheduled" not in low and 0.0 <= val <= 35000.0:
            data.setdefault("schedule_mw", round(val, 1))
        elif ("actual" in low and "drawal" in low) or low == "actual":
            if 0.0 <= val <= 35000.0:
                data.setdefault("actual_drawal_mw", round(val, 1))
        elif "cgs" in low and -5000.0 <= val <= 20000.0:
            data.setdefault("cgs_mw", round(val, 1))
        elif (
            "unscheduled" in low
            or re.search(r"\bui\b", low) is not None
            or "overdrawal" in low
            or "deviation" in low
        ) and -5000.0 <= val <= 5000.0:
            data.setdefault("ui_deviation_mw", round(val, 1))
        elif "bescom" in low and 50.0 <= val <= 15000.0:
            data.setdefault("bescom_mw", round(val, 1))
        elif ("state demand" in low or "total demand" in low) and 1500.0 <= val <= 35000.0:
            data.setdefault("state_demand_mw", round(val, 1))

    for row in soup.find_all("tr"):
        cells = [c.get_text(" ", strip=True) for c in row.find_all(["th", "td"])]
        for idx in range(len(cells) - 1):
            _match_kv(cells[idx], cells[idx + 1])

    flat = re.sub(r"\s+", " ", soup.get_text(" ", strip=True))
    if "grid_freq_hz" not in data:
        m = re.search(r"(?:Grid\s+)?Freq(?:uency)?\s*[:\-]?\s*(-?\d+(?:\.\d+)?)\s*(?:Hz)?", flat, flags=re.IGNORECASE)
        if m:
            _record_freq(float(m.group(1)))

    for key, pattern, lo, hi in (
        ("schedule_mw", r"Schedule(?:\s+Drawal)?\s*[:\-]?\s*([\d,]+(?:\.\d+)?)", 0.0, 35000.0),
        ("actual_drawal_mw", r"Actual(?:\s+Drawal)?\s*[:\-]?\s*([\d,]+(?:\.\d+)?)", 0.0, 35000.0),
        ("cgs_mw", r"\bCGS\b(?:\s+Drawal)?\s*[:\-]?\s*(-?[\d,]+(?:\.\d+)?)", -5000.0, 20000.0),
        ("ui_deviation_mw", r"(?:Unscheduled\s+Interchange|\bUI\b(?:\s+Deviation)?)\s*[:\-]?\s*(-?[\d,]+(?:\.\d+)?)", -5000.0, 5000.0),
    ):
        if key not in data:
            m = re.search(pattern, flat, flags=re.IGNORECASE)
            if m:
                val = float(m.group(1).replace(",", ""))
                if lo <= val <= hi:
                    data[key] = round(val, 1)

    if "ui_deviation_mw" not in data and "actual_drawal_mw" in data and "schedule_mw" in data:
        data["ui_deviation_mw"] = round(data["actual_drawal_mw"] - data["schedule_mw"], 1)

    return data


def parse_kptcl_bescom_stations_html(html_text: str) -> dict[str, float]:
    """Best-effort parser for 220kV BESCOM station MW loads from bescom.aspx."""
    soup = BeautifulSoup(html_text, "html.parser")
    stations: dict[str, float] = {}
    for row in soup.find_all("tr"):
        cells = [c.get_text(" ", strip=True) for c in row.find_all(["th", "td"])]
        if len(cells) < 2:
            continue
        name = cells[0].strip()
        if not name or name.lower() in {"station", "substation", "sl no", "s.no", "total", "name"}:
            continue
        for cell in cells[1:]:
            val = _extract_number(cell)
            if val is not None and 5.0 <= val <= 1500.0:
                stations[name[:64]] = round(val, 1)
                break
    return stations


def parse_kptcl_maxmin_voltage_html(html_text: str) -> dict[str, Any]:
    """Best-effort parser for Max/Min 220kV/400kV bus voltage excursions from maxminvolt.aspx."""
    soup = BeautifulSoup(html_text, "html.parser")
    excursions: list[dict[str, Any]] = []
    for row in soup.find_all("tr"):
        cells = [c.get_text(" ", strip=True) for c in row.find_all(["th", "td"])]
        if len(cells) < 3:
            continue
        station = cells[0].strip()
        if not station or any(h in station.lower() for h in ("station", "substation", "voltage", "sl")):
            continue
        nums = [_extract_number(c) for c in cells[1:]]
        valid_kv = [n for n in nums if n is not None and 55.0 <= n <= 440.0]
        if len(valid_kv) >= 2:
            excursions.append(
                {
                    "station": station[:64],
                    "max_kv": round(max(valid_kv), 1),
                    "min_kv": round(min(valid_kv), 1),
                }
            )
    return {
        "station_count": len(excursions),
        "excursions": excursions[:12],
    }


@dataclass(frozen=True)
class KptclGridSnapshot:
    """Unified KPTCL SLDC live/cached grid operating snapshot."""

    timestamp: datetime
    status: str  # "LIVE" | "CACHED" | "FALLBACK"
    state_demand_mw: float
    state_generation_mw: float
    bescom_mw: float
    ncep_renewables_mw: float
    pavagada_solar_mw: float
    grid_freq_hz: float
    schedule_mw: float
    actual_drawal_mw: float
    cgs_mw: float
    ui_deviation_mw: float
    escoms: dict[str, float] = field(default_factory=dict)
    bescom_220kv_stations: dict[str, float] = field(default_factory=dict)
    voltage_excursions: list[dict[str, Any]] = field(default_factory=list)
    freq_dropout_filtered: bool = False

    def to_payload(self) -> dict[str, Any]:
        return {
            "state_demand_mw": self.state_demand_mw,
            "state_generation_mw": self.state_generation_mw,
            "bescom_mw": self.bescom_mw,
            "ncep_renewables_mw": self.ncep_renewables_mw,
            "pavagada_solar_mw": self.pavagada_solar_mw,
            "grid_freq_hz": self.grid_freq_hz,
            "schedule_mw": self.schedule_mw,
            "actual_drawal_mw": self.actual_drawal_mw,
            "cgs_mw": self.cgs_mw,
            "ui_deviation_mw": self.ui_deviation_mw,
            "escoms": dict(self.escoms),
            "bescom_220kv_stations": dict(self.bescom_220kv_stations),
            "voltage_excursions": list(self.voltage_excursions),
            "freq_dropout_filtered": self.freq_dropout_filtered,
        }


@dataclass(frozen=True)
class WeatherPoint:
    """Ambient weather reading for one substation."""

    substation_id: str
    lat: float
    lon: float
    temperature_c: float
    relative_humidity_pct: float
    wind_speed_kmh: float
    status: str  # "LIVE" | "CACHED" | "FALLBACK"
    timestamp: datetime


@dataclass(frozen=True)
class LiveGridFeedBundle:
    """Combined KPTCL SLDC + Open-Meteo snapshot driving the hybrid digital twin."""

    kptcl: KptclGridSnapshot
    weather_by_substation: dict[str, WeatherPoint]
    avg_ambient_c: float
    avg_wind_speed_kmh: float
    weather_status: str  # "LIVE" | "CACHED" | "FALLBACK"

    @property
    def overall_status(self) -> str:
        if self.kptcl.status == "LIVE" or self.weather_status == "LIVE":
            return "LIVE"
        if self.kptcl.status == "CACHED" or self.weather_status == "CACHED":
            return "CACHED"
        return "FALLBACK"


def _diurnal_kptcl_fallback(now_utc: datetime, last_valid_freq: float | None = None) -> KptclGridSnapshot:
    ist_hour = (now_utc.hour + 5.5 + now_utc.minute / 60.0) % 24.0
    diurnal = 0.78 + 0.24 * math.sin((ist_hour - 7.5) * math.pi / 12.0)
    bescom = round(4350.0 * diurnal, 1)
    hescom = round(2150.0 * diurnal, 1)
    gescom = round(1620.0 * diurnal, 1)
    cesc = round(1480.0 * diurnal, 1)
    mescom = round(1060.0 * diurnal, 1)
    state_demand = round(bescom + hescom + gescom + cesc + mescom, 1)
    solar_curve = max(0.0, math.sin((ist_hour - 6.0) * math.pi / 12.0)) if 6.0 <= ist_hour <= 18.0 else 0.0
    pavagada = round(1650.0 * solar_curve, 1)
    ncep = round(2900.0 * (0.45 + 0.55 * solar_curve), 1)
    schedule = round(state_demand * 0.992, 1)
    actual = state_demand
    freq = last_valid_freq if is_valid_grid_frequency(last_valid_freq) else 50.01
    return KptclGridSnapshot(
        timestamp=now_utc,
        status="FALLBACK",
        state_demand_mw=state_demand,
        state_generation_mw=round(state_demand * 0.985, 1),
        bescom_mw=bescom,
        ncep_renewables_mw=ncep,
        pavagada_solar_mw=pavagada,
        grid_freq_hz=round(float(freq), 3),
        schedule_mw=schedule,
        actual_drawal_mw=actual,
        cgs_mw=round(state_demand * 0.28, 1),
        ui_deviation_mw=round(actual - schedule, 1),
        escoms={
            "BESCOM": bescom,
            "HESCOM": hescom,
            "GESCOM": gescom,
            "CESC": cesc,
            "MESCOM": mescom,
        },
        bescom_220kv_stations={},
        voltage_excursions=[],
        freq_dropout_filtered=False,
    )


def _diurnal_weather_fallback(now_utc: datetime) -> tuple[float, float, float]:
    ist_hour = (now_utc.hour + 5.5 + now_utc.minute / 60.0) % 24.0
    temp_c = round(27.0 + 4.5 * math.sin((ist_hour - 8.5) * math.pi / 12.0), 2)
    humidity = round(max(35.0, min(88.0, 66.0 - 16.0 * math.sin((ist_hour - 8.5) * math.pi / 12.0))), 1)
    wind_kmh = round(9.5 + 3.0 * math.cos((ist_hour - 15.0) * math.pi / 12.0), 1)
    return temp_c, humidity, wind_kmh


class KptclSldcCollector:
    """Multi-endpoint KPTCL SLDC collector with 60s TTL, 0.000 Hz filtering & MongoDB cache."""

    def __init__(
        self,
        *,
        home_url: str = KPTCL_HOME_URL,
        snapshot_url: str = KPTCL_SNAPSHOT_URL,
        bescom_url: str = KPTCL_BESCOM_URL,
        maxminvolt_url: str = KPTCL_MAXMINVOLT_URL,
        poll_interval_seconds: float = 60.0,
        timeout_seconds: float = 8.0,
        offline_only: bool = False,
    ) -> None:
        self.home_url = home_url
        self.snapshot_url = snapshot_url
        self.bescom_url = bescom_url
        self.maxminvolt_url = maxminvolt_url
        self.poll_interval_seconds = max(1.0, float(poll_interval_seconds))
        self.timeout_seconds = max(1.0, float(timeout_seconds))
        self.offline_only = offline_only
        self._last_poll_mono: float = 0.0
        self._last_snapshot: KptclGridSnapshot | None = None
        self._last_valid_freq_hz: float | None = None

    def _http_get(self, url: str) -> str | None:
        try:
            resp = requests.get(
                url,
                headers={"User-Agent": DEFAULT_USER_AGENT},
                timeout=self.timeout_seconds,
            )
            resp.raise_for_status()
            return resp.text
        except Exception as exc:
            logger.warning(
                "KPTCL SLDC request failed",
                extra={"url": url, "reason": f"{type(exc).__name__}: {exc}"},
            )
            return None

    def _load_last_live_from_mongo(
        self,
        db: Database[dict[str, Any]] | None,
        settings: GridSettings | None,
    ) -> KptclGridSnapshot | None:
        if db is None:
            return None
        try:
            cfg = settings or get_settings()
            doc = get_external_feeds_collection(db=db, settings=cfg).find_one(
                {"source": "kptcl_sldc", "status": "LIVE"},
                {"_id": 0},
                sort=[("timestamp", DESCENDING)],
            )
            if not doc or not isinstance(doc.get("payload"), dict):
                return None
            p = doc["payload"]
            freq = float(p.get("grid_freq_hz", 50.0))
            if not is_valid_grid_frequency(freq):
                freq = self._last_valid_freq_hz or 50.0
            return KptclGridSnapshot(
                timestamp=doc.get("timestamp") or datetime.now(timezone.utc),
                status="CACHED",
                state_demand_mw=round(float(p.get("state_demand_mw", 0.0)), 1),
                state_generation_mw=round(float(p.get("state_generation_mw", 0.0)), 1),
                bescom_mw=round(float(p.get("bescom_mw", 0.0)), 1),
                ncep_renewables_mw=round(float(p.get("ncep_renewables_mw", 0.0)), 1),
                pavagada_solar_mw=round(float(p.get("pavagada_solar_mw", 0.0)), 1),
                grid_freq_hz=round(freq, 3),
                schedule_mw=round(float(p.get("schedule_mw", 0.0)), 1),
                actual_drawal_mw=round(float(p.get("actual_drawal_mw", 0.0)), 1),
                cgs_mw=round(float(p.get("cgs_mw", 0.0)), 1),
                ui_deviation_mw=round(float(p.get("ui_deviation_mw", 0.0)), 1),
                escoms=dict(p.get("escoms") or {}),
                bescom_220kv_stations=dict(p.get("bescom_220kv_stations") or {}),
                voltage_excursions=list(p.get("voltage_excursions") or []),
                freq_dropout_filtered=bool(p.get("freq_dropout_filtered", False)),
            )
        except Exception:
            return None

    def _store_snapshot_in_mongo(
        self,
        db: Database[dict[str, Any]] | None,
        settings: GridSettings | None,
        snap: KptclGridSnapshot,
    ) -> None:
        if db is None:
            return
        try:
            cfg = settings or get_settings()
            get_external_feeds_collection(db=db, settings=cfg).insert_one(
                {
                    "timestamp": snap.timestamp,
                    "source": "kptcl_sldc",
                    "status": snap.status,
                    "payload": snap.to_payload(),
                }
            )
        except Exception as exc:
            logger.debug("Could not persist KPTCL SLDC snapshot", extra={"reason": str(exc)})

    def collect(
        self,
        *,
        db: Database[dict[str, Any]] | None = None,
        settings: GridSettings | None = None,
        now: datetime | None = None,
        force_refresh: bool = False,
    ) -> KptclGridSnapshot:
        """Poll KPTCL SLDC endpoints (respecting 60s cadence) with automatic MongoDB cached fallback."""
        ts = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        mono_now = time.monotonic()
        if (
            not force_refresh
            and self._last_snapshot is not None
            and (mono_now - self._last_poll_mono) < self.poll_interval_seconds
        ):
            return self._last_snapshot

        mongo_prev = self._load_last_live_from_mongo(db, settings)
        if self._last_valid_freq_hz is None and mongo_prev is not None and is_valid_grid_frequency(mongo_prev.grid_freq_hz):
            self._last_valid_freq_hz = mongo_prev.grid_freq_hz

        if not self.offline_only:
            home_html = self._http_get(self.home_url)
            snap_html = self._http_get(self.snapshot_url)
            bescom_html = self._http_get(self.bescom_url)
            volt_html = self._http_get(self.maxminvolt_url)

            home_data = parse_kptcl_home_html(home_html) if home_html else {}
            snap_data = parse_kptcl_snapshot_html(snap_html) if snap_html else {}
            bescom_stations = parse_kptcl_bescom_stations_html(bescom_html) if bescom_html else {}
            volt_data = parse_kptcl_maxmin_voltage_html(volt_html) if volt_html else {"excursions": []}

            has_live_signal = bool(
                home_data.get("state_demand_mw")
                or home_data.get("bescom_mw")
                or snap_data.get("grid_freq_hz")
                or snap_data.get("schedule_mw")
                or snap_data.get("actual_drawal_mw")
                or snap_data.get("bescom_mw")
            )

            if has_live_signal:
                ref = mongo_prev or _diurnal_kptcl_fallback(ts, self._last_valid_freq_hz)
                escoms = dict(ref.escoms)
                escoms.update(home_data.get("escoms") or {})

                bescom_mw = (
                    home_data.get("bescom_mw")
                    or snap_data.get("bescom_mw")
                    or escoms.get("BESCOM")
                    or ref.bescom_mw
                )
                escoms["BESCOM"] = round(float(bescom_mw), 1)
                state_demand = (
                    home_data.get("state_demand_mw")
                    or snap_data.get("state_demand_mw")
                    or (round(sum(escoms.values()), 1) if len(escoms) >= 4 else ref.state_demand_mw)
                )
                state_gen = home_data.get("state_generation_mw", ref.state_generation_mw)
                ncep = home_data.get("ncep_renewables_mw", ref.ncep_renewables_mw)
                pavagada = home_data.get("pavagada_solar_mw", ref.pavagada_solar_mw)

                raw_freq = snap_data.get("grid_freq_hz")
                dropout_filtered = bool(snap_data.get("freq_dropout_detected", False))
                if is_valid_grid_frequency(raw_freq):
                    freq_hz = round(float(raw_freq), 3)
                    self._last_valid_freq_hz = freq_hz
                else:
                    # Sensor dropout (e.g. 0.000 Hz) -> retain last valid frequency reading
                    freq_hz = round(float(self._last_valid_freq_hz or ref.grid_freq_hz), 3)

                schedule_mw = float(snap_data.get("schedule_mw", ref.schedule_mw))
                actual_mw = float(snap_data.get("actual_drawal_mw", ref.actual_drawal_mw))
                cgs_mw = float(snap_data.get("cgs_mw", ref.cgs_mw))
                ui_mw = float(snap_data.get("ui_deviation_mw", round(actual_mw - schedule_mw, 1)))

                live_snap = KptclGridSnapshot(
                    timestamp=ts,
                    status="LIVE",
                    state_demand_mw=round(float(state_demand), 1),
                    state_generation_mw=round(float(state_gen), 1),
                    bescom_mw=round(float(bescom_mw), 1),
                    ncep_renewables_mw=round(float(ncep), 1),
                    pavagada_solar_mw=round(float(pavagada), 1),
                    grid_freq_hz=freq_hz,
                    schedule_mw=round(schedule_mw, 1),
                    actual_drawal_mw=round(actual_mw, 1),
                    cgs_mw=round(cgs_mw, 1),
                    ui_deviation_mw=round(ui_mw, 1),
                    escoms=escoms,
                    bescom_220kv_stations=bescom_stations,
                    voltage_excursions=list(volt_data.get("excursions") or []),
                    freq_dropout_filtered=dropout_filtered,
                )
                self._last_snapshot = live_snap
                self._last_poll_mono = mono_now
                self._store_snapshot_in_mongo(db, settings, live_snap)
                logger.info(
                    "Collected live KPTCL SLDC snapshot",
                    extra={
                        "state_demand_mw": live_snap.state_demand_mw,
                        "bescom_mw": live_snap.bescom_mw,
                        "grid_freq_hz": live_snap.grid_freq_hz,
                        "ui_deviation_mw": live_snap.ui_deviation_mw,
                        "freq_dropout_filtered": dropout_filtered,
                    },
                )
                return live_snap

        # Fallback 1: Last valid LIVE reading cached in MongoDB external_grid_feeds
        if mongo_prev is not None:
            self._last_snapshot = mongo_prev
            self._last_poll_mono = mono_now
            return mongo_prev

        # Fallback 2: Deterministic Bengaluru diurnal baseline
        fallback = _diurnal_kptcl_fallback(ts, self._last_valid_freq_hz)
        self._last_snapshot = fallback
        self._last_poll_mono = mono_now
        self._store_snapshot_in_mongo(db, settings, fallback)
        return fallback


class OpenMeteoWeatherCollector:
    """Batch Open-Meteo ambient weather collector (5-min TTL + MongoDB provenance cache)."""

    def __init__(
        self,
        *,
        base_url: str = OPEN_METEO_URL,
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
        self._cached_map: dict[str, WeatherPoint] | None = None

    def _load_last_live_from_mongo(
        self,
        db: Database[dict[str, Any]] | None,
        settings: GridSettings | None,
        coords: tuple[tuple[str, float, float], ...],
    ) -> dict[str, WeatherPoint] | None:
        if db is None:
            return None
        try:
            cfg = settings or get_settings()
            doc = get_external_feeds_collection(db=db, settings=cfg).find_one(
                {"source": "open_meteo", "status": "LIVE"},
                {"_id": 0},
                sort=[("timestamp", DESCENDING)],
            )
            if not doc or not isinstance(doc.get("payload"), dict):
                return None
            p = doc["payload"]
            subs = p.get("substations") or {}
            avg_t = float(p.get("avg_ambient_c", 29.0))
            avg_h = float(p.get("avg_humidity_pct", 55.0))
            avg_w = float(p.get("avg_wind_speed_kmh", 8.5))
            ts = doc.get("timestamp") or datetime.now(timezone.utc)
            out: dict[str, WeatherPoint] = {}
            for sid, lat, lon in coords:
                item = subs.get(sid) or {}
                out[sid] = WeatherPoint(
                    substation_id=sid,
                    lat=lat,
                    lon=lon,
                    temperature_c=round(float(item.get("temperature_c", avg_t)), 2),
                    relative_humidity_pct=round(float(item.get("relative_humidity_pct", avg_h)), 1),
                    wind_speed_kmh=round(float(item.get("wind_speed_kmh", avg_w)), 1),
                    status="CACHED",
                    timestamp=ts,
                )
            return out
        except Exception:
            return None

    def _store_in_mongo(
        self,
        db: Database[dict[str, Any]] | None,
        settings: GridSettings | None,
        weather_map: dict[str, WeatherPoint],
        status: str,
        ts: datetime,
    ) -> None:
        if db is None or not weather_map:
            return
        try:
            cfg = settings or get_settings()
            avg_t = round(sum(w.temperature_c for w in weather_map.values()) / len(weather_map), 2)
            avg_h = round(sum(w.relative_humidity_pct for w in weather_map.values()) / len(weather_map), 1)
            avg_w = round(sum(w.wind_speed_kmh for w in weather_map.values()) / len(weather_map), 1)
            get_external_feeds_collection(db=db, settings=cfg).insert_one(
                {
                    "timestamp": ts,
                    "source": "open_meteo",
                    "status": status,
                    "payload": {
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
                    },
                }
            )
        except Exception as exc:
            logger.debug("Could not persist Open-Meteo snapshot", extra={"reason": str(exc)})

    def collect(
        self,
        substations: list[tuple[str, float, float]],
        *,
        db: Database[dict[str, Any]] | None = None,
        settings: GridSettings | None = None,
        now: datetime | None = None,
        force_refresh: bool = False,
    ) -> dict[str, WeatherPoint]:
        """Batch-fetch current weather for real substation coordinates (5-min TTL + MongoDB cache)."""
        ts = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        if not substations:
            return {}

        coords = tuple((sid, round(float(lat), 4), round(float(lon), 4)) for sid, lat, lon in substations)
        mono_now = time.monotonic()
        if (
            not force_refresh
            and self._cached_map is not None
            and self._cache_key == coords
            and mono_now < self._cache_expires_mono
        ):
            return dict(self._cached_map)

        if not self.offline_only:
            try:
                resp = requests.get(
                    self.base_url,
                    params={
                        "latitude": ",".join(f"{lat:.4f}" for _, lat, _ in coords),
                        "longitude": ",".join(f"{lon:.4f}" for _, _, lon in coords),
                        "current": "temperature_2m,relative_humidity_2m,wind_speed_10m",
                        "timezone": "UTC",
                    },
                    headers={"User-Agent": DEFAULT_USER_AGENT},
                    timeout=self.timeout_seconds,
                )
                resp.raise_for_status()
                raw = resp.json()
                items = raw if isinstance(raw, list) else [raw]

                out: dict[str, WeatherPoint] = {}
                for idx, (sid, lat, lon) in enumerate(coords):
                    entry = items[idx] if idx < len(items) else items[0]
                    curr = entry.get("current") or {}
                    if curr.get("temperature_2m") is None:
                        raise ValueError("Missing temperature_2m in Open-Meteo payload")
                    out[sid] = WeatherPoint(
                        substation_id=sid,
                        lat=lat,
                        lon=lon,
                        temperature_c=round(float(curr["temperature_2m"]), 2),
                        relative_humidity_pct=round(float(curr.get("relative_humidity_2m", 55.0)), 1),
                        wind_speed_kmh=round(float(curr.get("wind_speed_10m", 8.5)), 1),
                        status="LIVE",
                        timestamp=ts,
                    )
                self._cache_key = coords
                self._cached_map = dict(out)
                self._cache_expires_mono = mono_now + self.ttl_seconds
                self._store_in_mongo(db, settings, out, "LIVE", ts)
                return out
            except Exception as exc:
                logger.warning(
                    "Open-Meteo weather request failed; checking MongoDB cache",
                    extra={"reason": f"{type(exc).__name__}: {exc}"},
                )

        cached_mongo = self._load_last_live_from_mongo(db, settings, coords)
        if cached_mongo:
            self._cache_key = coords
            self._cached_map = dict(cached_mongo)
            self._cache_expires_mono = mono_now + 60.0
            return cached_mongo

        base_t, base_h, base_w = _diurnal_weather_fallback(ts)
        fallback: dict[str, WeatherPoint] = {}
        for idx, (sid, lat, lon) in enumerate(coords):
            fallback[sid] = WeatherPoint(
                substation_id=sid,
                lat=lat,
                lon=lon,
                temperature_c=round(base_t + ((idx % 3) - 1) * 0.35, 2),
                relative_humidity_pct=base_h,
                wind_speed_kmh=base_w,
                status="FALLBACK",
                timestamp=ts,
            )
        self._store_in_mongo(db, settings, fallback, "FALLBACK", ts)
        return fallback


def collect_live_grid_feeds(
    db: Database[dict[str, Any]] | None,
    assets: list[GridAsset],
    *,
    settings: GridSettings | None = None,
    kptcl_collector: KptclSldcCollector | None = None,
    weather_collector: OpenMeteoWeatherCollector | None = None,
    now: datetime | None = None,
    offline_only: bool = False,
) -> LiveGridFeedBundle:
    """Collect KPTCL SLDC + Open-Meteo feeds for all substations in ``assets``."""
    ts = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    k_coll = kptcl_collector or KptclSldcCollector(offline_only=offline_only)
    w_coll = weather_collector or OpenMeteoWeatherCollector(offline_only=offline_only)

    sub_coords: list[tuple[str, float, float]] = []
    seen: set[str] = set()
    for a in assets:
        if a.asset_type == AssetType.SUBSTATION and a.substation_id not in seen:
            lon, lat = a.location.coordinates
            sub_coords.append((a.substation_id, lat, lon))
            seen.add(a.substation_id)
    if not sub_coords:
        for a in assets:
            if a.substation_id not in seen:
                lon, lat = a.location.coordinates
                sub_coords.append((a.substation_id, lat, lon))
                seen.add(a.substation_id)

    kptcl = k_coll.collect(db=db, settings=settings, now=ts)
    weather_map = w_coll.collect(sub_coords, db=db, settings=settings, now=ts)

    if weather_map:
        avg_t = round(sum(w.temperature_c for w in weather_map.values()) / len(weather_map), 2)
        avg_w = round(sum(w.wind_speed_kmh for w in weather_map.values()) / len(weather_map), 1)
        statuses = {w.status for w in weather_map.values()}
        w_status = "LIVE" if "LIVE" in statuses else "CACHED" if "CACHED" in statuses else "FALLBACK"
    else:
        avg_t, _, avg_w = _diurnal_weather_fallback(ts)
        w_status = "FALLBACK"

    return LiveGridFeedBundle(
        kptcl=kptcl,
        weather_by_substation=weather_map,
        avg_ambient_c=avg_t,
        avg_wind_speed_kmh=avg_w,
        weather_status=w_status,
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Poll KPTCL SLDC live Karnataka/BESCOM telemetry and Open-Meteo Bengaluru weather."
    )
    parser.add_argument("--offline-only", action="store_true", help="Skip live HTTP calls and emit fallback.")
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)

    kptcl = KptclSldcCollector(offline_only=args.offline_only).collect()
    weather = OpenMeteoWeatherCollector(offline_only=args.offline_only).collect(
        [("SUB-BLR-01", 12.9716, 77.5946)]
    )
    w = weather["SUB-BLR-01"]
    print(
        json.dumps(
            {
                "kptcl_sldc": {"status": kptcl.status, **kptcl.to_payload()},
                "open_meteo": {
                    "status": w.status,
                    "temperature_c": w.temperature_c,
                    "relative_humidity_pct": w.relative_humidity_pct,
                    "wind_speed_kmh": w.wind_speed_kmh,
                },
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
