"""Real Bengaluru substation topology fetcher backed by OpenStreetMap Overpass API.

Queries ``power=substation`` nodes and ways inside the Bengaluru metropolitan
bounding box ``(12.80, 77.45, 13.18, 77.78)``, extracts real substation names,
coordinates, KPTCL/BESCOM operators, and voltage classes (66kV/110kV/220kV),
caches results to ``data/bengaluru_osm_substations.json``, and builds downstream
feeders & distribution transformers anchored to those real locations.
"""

from __future__ import annotations

import argparse
import json
import math
import random
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

from src.config import GridSettings
from src.logging_utils import configure_logging, get_logger
from src.models import AssetType, GeoPoint, GridAsset, ZoneType

logger = get_logger(__name__)

OVERPASS_API_URL = "https://overpass-api.de/api/interpreter"
BENGALURU_BBOX: tuple[float, float, float, float] = (12.80, 77.45, 13.18, 77.78)
DEFAULT_OSM_CACHE_PATH = Path(__file__).resolve().parents[2] / "data" / "bengaluru_osm_substations.json"

_INDUSTRIAL_KEYWORDS = (
    "peenya",
    "hoodi",
    "whitefield",
    "electronic",
    "bommasandra",
    "jigani",
    "bidadi",
    "industrial",
    "kiadb",
    "mahadevapura",
    "doddanekundi",
    "yeshwanthpur",
)
_COMMERCIAL_KEYWORDS = (
    "koramangala",
    "indiranagar",
    "mg road",
    "ulsoor",
    "halasuru",
    "domlur",
    "shantinagar",
    "shivajinagar",
    "bellandur",
    "marathahalli",
    "hebbal",
    "manyata",
    "central",
    "cbd",
    "trinity",
    "richmond",
)


def build_overpass_query(bbox: tuple[float, float, float, float] = BENGALURU_BBOX) -> str:
    """Build an Overpass QL query for power substations inside the given bounding box."""
    s, w, n, e = bbox
    return (
        f"[out:json][timeout:15];"
        f"("
        f'node["power"="substation"]({s},{w},{n},{e});'
        f'way["power"="substation"]({s},{w},{n},{e});'
        f");"
        f"out center tags;"
    )


def parse_voltage_kv(raw_voltage: Any) -> float:
    """Parse OSM ``voltage`` tag (e.g. ``'220000;66000'`` or ``'66kV'``) into primary kV."""
    if raw_voltage is None:
        return 66.0
    text = str(raw_voltage).strip().lower()
    if not text:
        return 66.0
    nums = [float(m) for m in re.findall(r"\d+(?:\.\d+)?", text)]
    if not nums:
        return 66.0
    top = max(nums)
    if "kv" in text or top <= 765.0:
        kv = top
    else:
        kv = top / 1000.0
    # Clamp to valid GridAsset voltage_kv bounds (11kV .. 400kV)
    return round(max(11.0, min(400.0, kv)), 1)


def normalize_operator(raw_operator: Any, name: str = "", voltage_kv: float = 66.0) -> str:
    """Normalize Bengaluru grid operator label to KPTCL or BESCOM."""
    combined = f"{raw_operator or ''} {name}".upper()
    if "KPTCL" in combined or "KARNATAKA POWER TRANSMISSION" in combined:
        return "KPTCL"
    if "BESCOM" in combined or "BANGALORE ELECTRICITY" in combined:
        return "BESCOM"
    if "PGCIL" in combined or "POWERGRID" in combined:
        return "KPTCL"
    # Transmission (>=110kV) is operated by KPTCL; 66/11kV distribution primarily BESCOM
    return "KPTCL" if voltage_kv >= 110.0 else "BESCOM"


def classify_bengaluru_zone(name: str, lat: float, lon: float) -> ZoneType:
    """Classify a Bengaluru substation into industrial, commercial, or residential zone."""
    lower = name.lower()
    if any(kw in lower for kw in _INDUSTRIAL_KEYWORDS):
        return ZoneType.INDUSTRIAL
    if any(kw in lower for kw in _COMMERCIAL_KEYWORDS):
        return ZoneType.COMMERCIAL
    # Spatial fallback across Bengaluru metro quadrants
    if lon <= 77.545 and lat >= 12.99:
        return ZoneType.INDUSTRIAL
    if lon >= 77.67:
        return ZoneType.INDUSTRIAL
    if 77.585 <= lon <= 77.665 and 12.93 <= lat <= 13.01:
        return ZoneType.COMMERCIAL
    return ZoneType.RESIDENTIAL


def parse_overpass_elements(elements: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Extract normalized Bengaluru substation records from raw Overpass API elements."""
    parsed: list[dict[str, Any]] = []
    seen_coords: list[tuple[float, float]] = []

    for elem in elements:
        tags = elem.get("tags") or {}
        if tags.get("power") != "substation":
            continue
        lat = elem.get("lat")
        lon = elem.get("lon")
        if (lat is None or lon is None) and isinstance(elem.get("center"), dict):
            lat = elem["center"].get("lat")
            lon = elem["center"].get("lon")
        if lat is None or lon is None:
            continue
        lat_f = round(float(lat), 5)
        lon_f = round(float(lon), 5)
        if not (BENGALURU_BBOX[0] <= lat_f <= BENGALURU_BBOX[2] and BENGALURU_BBOX[1] <= lon_f <= BENGALURU_BBOX[3]):
            continue

        # Deduplicate substations within ~250m of an already accepted node/way
        if any(abs(lat_f - slat) < 0.0022 and abs(lon_f - slon) < 0.0022 for slat, slon in seen_coords):
            continue

        raw_name = str(tags.get("name") or tags.get("name:en") or tags.get("ref") or "").strip()
        voltage_kv = parse_voltage_kv(tags.get("voltage"))
        operator = normalize_operator(tags.get("operator"), raw_name, voltage_kv)
        if not raw_name:
            raw_name = f"{operator} {int(voltage_kv)}kV Substation ({lat_f:.3f}, {lon_f:.3f})"

        zone = classify_bengaluru_zone(raw_name, lat_f, lon_f)
        osm_id = f"{elem.get('type', 'node')}/{elem.get('id', 'unknown')}"
        seen_coords.append((lat_f, lon_f))
        parsed.append(
            {
                "osm_id": osm_id,
                "name": raw_name[:120],
                "operator": operator,
                "voltage_kv": voltage_kv,
                "voltages_raw": str(tags.get("voltage", "")),
                "lat": lat_f,
                "lon": lon_f,
                "zone_type": zone.value,
            }
        )

    # Prioritize named KPTCL/BESCOM high-voltage stations first
    parsed.sort(
        key=lambda r: (
            0 if "(" not in r["name"] else 1,
            -float(r["voltage_kv"]),
            r["name"],
        )
    )
    return parsed


def load_cached_osm_substations(cache_path: Path = DEFAULT_OSM_CACHE_PATH) -> list[dict[str, Any]]:
    """Load cached real Bengaluru substations from JSON."""
    if not cache_path.exists():
        return []
    payload = json.loads(cache_path.read_text(encoding="utf-8"))
    rows = payload.get("substations", []) if isinstance(payload, dict) else payload
    return [dict(r) for r in rows if isinstance(r, dict) and "lat" in r and "lon" in r]


def save_cached_osm_substations(
    substations: list[dict[str, Any]],
    *,
    cache_path: Path = DEFAULT_OSM_CACHE_PATH,
    source: str = "openstreetmap_overpass_live",
) -> Path:
    """Persist fetched real Bengaluru substations to the local JSON cache."""
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "source": source,
        "bbox": list(BENGALURU_BBOX),
        "region": "Bengaluru, Karnataka, India",
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "substations": substations,
    }
    cache_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return cache_path


def fetch_osm_bengaluru_substations(
    *,
    timeout: float = 15.0,
    cache_path: Path = DEFAULT_OSM_CACHE_PATH,
    offline_only: bool = False,
    overpass_url: str = OVERPASS_API_URL,
) -> tuple[list[dict[str, Any]], str]:
    """Fetch real Bengaluru substations from Overpass API with automatic cached JSON fallback.

    Returns ``(substations, source_label)`` where ``source_label`` is either
    ``"osm_overpass_live"`` or ``"osm_bengaluru_cached"``.
    """
    if not offline_only:
        try:
            resp = requests.post(
                overpass_url,
                data={"data": build_overpass_query(BENGALURU_BBOX)},
                headers={"User-Agent": "GridRiskEngine-ADMS/2.4 (Bengaluru Digital Twin)"},
                timeout=timeout,
            )
            resp.raise_for_status()
            data = resp.json()
            elements = data.get("elements") or []
            parsed = parse_overpass_elements(elements)
            if len(parsed) >= 3:
                save_cached_osm_substations(parsed, cache_path=cache_path, source="openstreetmap_overpass_live")
                logger.info(
                    "Fetched live Bengaluru substations from OpenStreetMap Overpass API",
                    extra={"count": len(parsed), "cache_path": str(cache_path)},
                )
                return parsed, "osm_overpass_live"
            logger.warning(
                "Overpass API returned fewer than 3 Bengaluru substations; falling back to local cache",
                extra={"returned": len(parsed)},
            )
        except Exception as exc:
            logger.warning(
                "Overpass API unavailable; falling back to cached real Bengaluru OSM substations",
                extra={"reason": f"{type(exc).__name__}: {exc}", "cache_path": str(cache_path)},
            )

    cached = load_cached_osm_substations(cache_path)
    if not cached:
        raise RuntimeError(
            f"No cached Bengaluru OSM substations found at {cache_path} and live Overpass fetch failed."
        )
    return cached, "osm_bengaluru_cached"


def _rated_three_phase_current_a(rated_kva: float, line_voltage_kv: float) -> float:
    return round(rated_kva / (math.sqrt(3.0) * line_voltage_kv), 1)


def _select_balanced_substations(
    substations: list[dict[str, Any]],
    max_substations: int = 6,
) -> list[dict[str, Any]]:
    """Select up to ``max_substations`` covering industrial, commercial, and residential zones."""
    by_zone: dict[str, list[dict[str, Any]]] = {"industrial": [], "commercial": [], "residential": []}
    for sub in substations:
        z = str(sub.get("zone_type", "residential")).lower()
        by_zone.setdefault(z, []).append(sub)

    selected: list[dict[str, Any]] = []
    zone_order = ("industrial", "commercial", "residential")
    round_idx = 0
    while len(selected) < max_substations:
        added_any = False
        for z in zone_order:
            pool = by_zone.get(z) or []
            if round_idx < len(pool) and len(selected) < max_substations:
                selected.append(pool[round_idx])
                added_any = True
        if not added_any:
            break
        round_idx += 1
    return selected


_ZONE_RATINGS: dict[ZoneType, dict[str, Any]] = {
    ZoneType.INDUSTRIAL: {
        "code": "IND",
        "feeder_33kv_kva": 18_000.0,
        "feeder_11kv_kva": 6_000.0,
        "tx_choices": [1000.0, 1600.0, 2500.0],
        "max_oil_temp_c": 98.0,
        "crit_sub": 1.50,
        "crit_fdr": 1.35,
        "crit_tx": 1.25,
    },
    ZoneType.COMMERCIAL: {
        "code": "COM",
        "feeder_33kv_kva": 14_000.0,
        "feeder_11kv_kva": 4_500.0,
        "tx_choices": [500.0, 750.0, 1000.0],
        "max_oil_temp_c": 94.0,
        "crit_sub": 1.40,
        "crit_fdr": 1.25,
        "crit_tx": 1.15,
    },
    ZoneType.RESIDENTIAL: {
        "code": "RES",
        "feeder_33kv_kva": 10_000.0,
        "feeder_11kv_kva": 3_200.0,
        "tx_choices": [250.0, 315.0, 500.0],
        "max_oil_temp_c": 90.0,
        "crit_sub": 1.25,
        "crit_fdr": 1.10,
        "crit_tx": 1.00,
    },
}


def build_osm_hierarchical_topology(
    substations: list[dict[str, Any]],
    *,
    max_substations: int = 6,
    feeders_33kv_per_sub: int = 1,
    feeders_11kv_per_33kv: int = 2,
    transformers_per_11kv: int = 3,
    seed: int = 42,
    as_of: datetime | None = None,
    topology_source: str = "osm_bengaluru",
) -> list[GridAsset]:
    """Anchor hierarchical feeders and distribution transformers to real OSM Bengaluru substations."""
    chosen = _select_balanced_substations(substations, max_substations=max(3, max_substations))
    rng = random.Random(seed)
    now = (as_of or datetime.now(timezone.utc)).astimezone(timezone.utc)
    assets: list[GridAsset] = []
    zone_counters: dict[str, int] = {"industrial": 0, "commercial": 0, "residential": 0}

    for sub in chosen:
        z_str = str(sub.get("zone_type", "residential")).lower()
        zone_type = ZoneType(z_str) if z_str in {"industrial", "commercial", "residential"} else ZoneType.RESIDENTIAL
        zone_counters[zone_type.value] = zone_counters.get(zone_type.value, 0) + 1
        s_idx = zone_counters[zone_type.value]

        prof = _ZONE_RATINGS[zone_type]
        code = prof["code"]
        sub_id = f"SUB-{code}-{s_idx:02d}"
        sub_bus_feeder = f"BUS-{code}-{s_idx:02d}"
        sub_lat = round(float(sub["lat"]), 5)
        sub_lon = round(float(sub["lon"]), 5)
        sub_kv = parse_voltage_kv(sub.get("voltage_kv", 66.0))
        sub_kva = 100_000.0 if sub_kv >= 200.0 else 60_000.0 if sub_kv >= 100.0 else 40_000.0
        operator = str(sub.get("operator") or normalize_operator(None, str(sub.get("name", "")), sub_kv))
        osm_id = str(sub.get("osm_id") or "") or None
        sub_name = str(sub.get("name") or f"{operator} {int(sub_kv)}kV Substation #{s_idx}")[:124]

        assets.append(
            GridAsset(
                asset_id=sub_id,
                name=sub_name,
                asset_type=AssetType.SUBSTATION,
                feeder_id=sub_bus_feeder,
                substation_id=sub_id,
                zone_type=zone_type,
                voltage_kv=sub_kv,
                rated_kva=sub_kva,
                max_current_a=_rated_three_phase_current_a(sub_kva, sub_kv),
                max_oil_temp_c=prof["max_oil_temp_c"],
                upstream_feeder_id=None,
                criticality_weight=prof["crit_sub"],
                location=GeoPoint(coordinates=(sub_lon, sub_lat)),
                operator=operator,
                topology_source=topology_source,
                osm_id=osm_id,
                updated_at=now,
            )
        )

        for f33_idx in range(1, feeders_33kv_per_sub + 1):
            f33_id = f"FDR33-{code}-{s_idx:02d}-{f33_idx:02d}"
            f33_kva = prof["feeder_33kv_kva"]
            f33_lon = round(sub_lon + rng.uniform(-0.014, 0.014), 5)
            f33_lat = round(sub_lat + rng.uniform(-0.014, 0.014), 5)

            assets.append(
                GridAsset(
                    asset_id=f33_id,
                    name=f"{sub_name[:42]} 33kV Feeder {f33_idx}",
                    asset_type=AssetType.FEEDER,
                    feeder_id=f33_id,
                    substation_id=sub_id,
                    zone_type=zone_type,
                    voltage_kv=33.0,
                    rated_kva=f33_kva,
                    max_current_a=_rated_three_phase_current_a(f33_kva, 33.0),
                    max_oil_temp_c=85.0,
                    upstream_feeder_id=sub_bus_feeder,
                    criticality_weight=prof["crit_fdr"],
                    location=GeoPoint(coordinates=(f33_lon, f33_lat)),
                    operator=operator,
                    topology_source=topology_source,
                    osm_id=osm_id,
                    updated_at=now,
                )
            )

            for f11_idx in range(1, feeders_11kv_per_33kv + 1):
                f11_id = f"FDR11-{code}-{s_idx:02d}-{f33_idx:02d}-{f11_idx:02d}"
                f11_kva = prof["feeder_11kv_kva"]
                f11_lon = round(f33_lon + rng.uniform(-0.010, 0.010), 5)
                f11_lat = round(f33_lat + rng.uniform(-0.010, 0.010), 5)

                assets.append(
                    GridAsset(
                        asset_id=f11_id,
                        name=f"{sub_name[:38]} 11kV Feeder {f33_idx}.{f11_idx}",
                        asset_type=AssetType.FEEDER,
                        feeder_id=f11_id,
                        substation_id=sub_id,
                        zone_type=zone_type,
                        voltage_kv=11.0,
                        rated_kva=f11_kva,
                        max_current_a=_rated_three_phase_current_a(f11_kva, 11.0),
                        max_oil_temp_c=85.0,
                        upstream_feeder_id=f33_id,
                        criticality_weight=round(prof["crit_fdr"] - 0.05, 2),
                        location=GeoPoint(coordinates=(f11_lon, f11_lat)),
                        operator="BESCOM",
                        topology_source=topology_source,
                        osm_id=osm_id,
                        updated_at=now,
                    )
                )

                for tx_idx in range(1, transformers_per_11kv + 1):
                    tx_id = f"TX-{code}-{s_idx:02d}-{f33_idx:02d}{f11_idx:02d}-{tx_idx:02d}"
                    tx_kva = float(rng.choice(prof["tx_choices"]))
                    tx_lon = round(f11_lon + rng.uniform(-0.008, 0.008), 5)
                    tx_lat = round(f11_lat + rng.uniform(-0.008, 0.008), 5)
                    assets.append(
                        GridAsset(
                            asset_id=tx_id,
                            name=f"{sub_name[:34]} {int(tx_kva)}kVA DTR #{tx_idx}",
                            asset_type=AssetType.TRANSFORMER,
                            feeder_id=f11_id,
                            substation_id=sub_id,
                            zone_type=zone_type,
                            voltage_kv=11.0,
                            rated_kva=tx_kva,
                            max_current_a=_rated_three_phase_current_a(tx_kva, 0.415),
                            max_oil_temp_c=prof["max_oil_temp_c"],
                            upstream_feeder_id=f11_id,
                            criticality_weight=prof["crit_tx"],
                            location=GeoPoint(coordinates=(tx_lon, tx_lat)),
                            operator="BESCOM",
                            topology_source=topology_source,
                            osm_id=osm_id,
                            updated_at=now,
                        )
                    )

    return assets


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Fetch and cache real Bengaluru KPTCL/BESCOM substations from OpenStreetMap Overpass API."
    )
    parser.add_argument("--cache-path", type=Path, default=DEFAULT_OSM_CACHE_PATH)
    parser.add_argument("--offline-only", action="store_true", help="Read cached JSON without calling Overpass API.")
    parser.add_argument("--max-substations", type=int, default=6, help="Substations to include in preview topology.")
    parser.add_argument("--timeout", type=float, default=15.0, help="Overpass HTTP timeout in seconds.")
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(level=settings.log_level, log_format=args.log_format or settings.log_format)

    subs, source = fetch_osm_bengaluru_substations(
        timeout=args.timeout,
        cache_path=args.cache_path,
        offline_only=args.offline_only,
    )
    assets = build_osm_hierarchical_topology(subs, max_substations=args.max_substations)
    print(
        json.dumps(
            {
                "source": source,
                "substations_found": len(subs),
                "assets_generated": len(assets),
                "sample_substations": subs[:5],
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
