"""Deterministic multi-factor power grid risk scoring model."""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass

from src.config import GridSettings, get_settings
from src.logging_utils import configure_logging, get_logger
from src.models import RiskFactors, RiskTier

logger = get_logger(__name__)

# Component weights sum to 1.0
WEIGHT_THERMAL = 0.30
WEIGHT_VOLTAGE = 0.22
WEIGHT_FREQUENCY = 0.16
WEIGHT_TEMPERATURE = 0.17
WEIGHT_BREAKER = 0.15


def _clamp(value: float, low: float = 0.0, high: float = 100.0) -> float:
    return max(low, min(high, value))


def score_thermal_utilization(max_utilization_pct: float, avg_utilization_pct: float) -> float:
    """Score thermal loading stress (0 at <=70%, ~60 at 95%, 100 at >=115%)."""
    effective = 0.75 * max_utilization_pct + 0.25 * avg_utilization_pct
    if effective <= 70.0:
        return 0.0
    if effective <= 95.0:
        return round(((effective - 70.0) / 25.0) * 60.0, 2)
    return round(_clamp(60.0 + ((effective - 95.0) / 20.0) * 40.0), 2)


def score_voltage_deviation(max_voltage_dev_pu: float) -> float:
    """Score voltage deviation from 1.00 p.u. (ANSI C84.1 +/-5% band)."""
    dev = abs(max_voltage_dev_pu)
    if dev <= 0.02:
        return 0.0
    if dev <= 0.06:
        return round(((dev - 0.02) / 0.04) * 60.0, 2)
    return round(_clamp(60.0 + ((dev - 0.06) / 0.06) * 40.0), 2)


def score_frequency_deviation(max_freq_dev_hz: float) -> float:
    """Score frequency instability from nominal grid frequency."""
    dev = abs(max_freq_dev_hz)
    if dev <= 0.05:
        return 0.0
    if dev <= 0.25:
        return round(((dev - 0.05) / 0.20) * 60.0, 2)
    return round(_clamp(60.0 + ((dev - 0.25) / 0.25) * 40.0), 2)


def score_temperature(max_temperature_c: float, thermal_limit_c: float = 95.0) -> float:
    """Score oil/conductor over-temperature relative to rated thermal limit."""
    safe_floor = thermal_limit_c - 25.0
    if max_temperature_c <= safe_floor:
        return 0.0
    if max_temperature_c <= thermal_limit_c:
        return round(((max_temperature_c - safe_floor) / 25.0) * 70.0, 2)
    return round(_clamp(70.0 + ((max_temperature_c - thermal_limit_c) / 15.0) * 30.0), 2)


def score_breaker_trips(breaker_trips: int) -> float:
    """Score protective relay breaker trips during the observation window."""
    if breaker_trips <= 0:
        return 0.0
    if breaker_trips == 1:
        return 85.0
    return 100.0


def classify_risk_tier(risk_score: float, settings: GridSettings | None = None) -> RiskTier:
    """Map composite 0-100 risk score into an operational RiskTier."""
    cfg = settings or get_settings()
    if risk_score >= cfg.critical_risk_threshold:
        return RiskTier.CRITICAL
    if risk_score >= cfg.high_risk_threshold:
        return RiskTier.HIGH
    if risk_score >= cfg.moderate_risk_threshold:
        return RiskTier.MODERATE
    return RiskTier.LOW


@dataclass(frozen=True)
class RiskEvaluation:
    factors: RiskFactors
    risk_score: float
    risk_tier: RiskTier
    dominant_driver: str


def evaluate_asset_risk(
    *,
    avg_utilization_pct: float,
    max_utilization_pct: float,
    max_voltage_dev_pu: float,
    max_freq_dev_hz: float,
    max_temperature_c: float,
    breaker_trips: int,
    thermal_limit_c: float = 95.0,
    criticality_weight: float = 1.0,
    settings: GridSettings | None = None,
) -> RiskEvaluation:
    """Compute component sub-scores, composite risk score, tier, and dominant driver."""
    thermal = score_thermal_utilization(max_utilization_pct, avg_utilization_pct)
    voltage = score_voltage_deviation(max_voltage_dev_pu)
    frequency = score_frequency_deviation(max_freq_dev_hz)
    temperature = score_temperature(max_temperature_c, thermal_limit_c)
    breaker = score_breaker_trips(breaker_trips)

    factors = RiskFactors(
        thermal_score=thermal,
        voltage_score=voltage,
        frequency_score=frequency,
        temperature_score=temperature,
        breaker_trip_score=breaker,
    )

    weighted = (
        WEIGHT_THERMAL * thermal
        + WEIGHT_VOLTAGE * voltage
        + WEIGHT_FREQUENCY * frequency
        + WEIGHT_TEMPERATURE * temperature
        + WEIGHT_BREAKER * breaker
    )
    peak_factor = max(thermal, voltage, frequency, temperature, breaker)
    # Preserve severe single-point hazards via a peak floor blended with weighted sum
    base_score = max(weighted, 0.82 * peak_factor)
    # Gentle N-1 topological criticality multiplier (1.0 -> 1.0, 1.5 -> ~1.125)
    crit_multiplier = 1.0 + 0.25 * (criticality_weight - 1.0)
    final_score = round(_clamp(base_score * crit_multiplier), 2)
    tier = classify_risk_tier(final_score, settings=settings)

    driver_map = {
        "thermal_overload": thermal,
        "voltage_instability": voltage,
        "frequency_excursion": frequency,
        "thermal_overtemperature": temperature,
        "breaker_trip": breaker,
    }
    top_driver, top_val = max(driver_map.items(), key=lambda kv: kv[1])
    dominant_driver = top_driver if top_val >= 20.0 else "nominal"

    return RiskEvaluation(
        factors=factors,
        risk_score=final_score,
        risk_tier=tier,
        dominant_driver=dominant_driver,
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Evaluate power grid asset risk score from ad-hoc telemetry metrics."
    )
    parser.add_argument("--avg-util", type=float, default=65.0, help="Average utilization %%.")
    parser.add_argument("--max-util", type=float, default=80.0, help="Peak utilization %%.")
    parser.add_argument("--voltage-dev", type=float, default=0.02, help="Max |voltage - 1.0| p.u.")
    parser.add_argument("--freq-dev", type=float, default=0.03, help="Max |freq - nominal| Hz.")
    parser.add_argument("--max-temp", type=float, default=75.0, help="Peak temperature in °C.")
    parser.add_argument("--thermal-limit", type=float, default=95.0, help="Asset thermal limit °C.")
    parser.add_argument("--trips", type=int, default=0, help="Breaker trip count in window.")
    parser.add_argument("--criticality", type=float, default=1.0, help="Topological criticality weight.")
    parser.add_argument("--log-format", choices=["json", "text"], default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    settings = GridSettings()
    configure_logging(
        level=settings.log_level,
        log_format=args.log_format or settings.log_format,
    )
    result = evaluate_asset_risk(
        avg_utilization_pct=args.avg_util,
        max_utilization_pct=args.max_util,
        max_voltage_dev_pu=args.voltage_dev,
        max_freq_dev_hz=args.freq_dev,
        max_temperature_c=args.max_temp,
        breaker_trips=args.trips,
        thermal_limit_c=args.thermal_limit,
        criticality_weight=args.criticality,
        settings=settings,
    )
    payload = {
        "risk_score": result.risk_score,
        "risk_tier": result.risk_tier.value,
        "dominant_driver": result.dominant_driver,
        "factors": result.factors.model_dump(),
    }
    logger.info("Ad-hoc risk scoring evaluated", extra=payload)
    print(json.dumps(payload, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
