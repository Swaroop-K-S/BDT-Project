"""Deterministic multi-factor power grid risk scoring model."""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from typing import Any, Literal

from src.config import GridSettings, get_settings
from src.logging_utils import configure_logging, get_logger
from src.models import RiskFactors, RiskTier

logger = get_logger(__name__)

RiskLevel = Literal["NORMAL", "WATCH", "HIGH", "CRITICAL"]

# Component weights sum to 1.0
WEIGHT_THERMAL = 0.30
WEIGHT_VOLTAGE = 0.22
WEIGHT_FREQUENCY = 0.16
WEIGHT_TEMPERATURE = 0.17
WEIGHT_BREAKER = 0.15

# Operational risk_level thresholds (0-100 scale) for windowed trend assessment
WATCH_THRESHOLD = 35.0
HIGH_THRESHOLD = 60.0
CRITICAL_THRESHOLD = 80.0

LEVEL_TO_TIER: dict[str, str] = {
    "NORMAL": "LOW",
    "WATCH": "MODERATE",
    "HIGH": "HIGH",
    "CRITICAL": "CRITICAL",
}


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


def score_windowed_asset_metrics(
    *,
    peak_apparent_kva: float,
    peak_current_a: float,
    rated_kva: float,
    max_current_a: float,
    current_slope_a_per_hr: float,
    max_oil_temp_c: float | None,
    max_oil_temp_limit_c: float,
    oil_slope_c_per_hr: float,
    max_voltage_dev_pu: float,
    min_power_factor: float | None,
    voltage_sag_count: int,
    harmonic_spike_count: int,
    breaker_trip_count: int,
    criticality_weight: float = 1.0,
) -> dict[str, Any]:
    """Compute windowed operational sub-scores, risk_level, reasons, and operator action.

    Matches the exact mathematical semantics of the MongoDB ``$setWindowFields``
    aggregation pipeline in ``src.risk.pipeline_builder.build_risk_pipeline``.
    """
    safe_rated_kva = max(1.0, float(rated_kva))
    safe_max_curr = max(1.0, float(max_current_a))
    safe_oil_limit = max(1.0, float(max_oil_temp_limit_c))
    has_oil = max_oil_temp_c is not None
    safe_min_pf = float(min_power_factor) if min_power_factor is not None else 1.0

    load_util_ratio = round(max(peak_apparent_kva / safe_rated_kva, peak_current_a / safe_max_curr), 4)
    current_ramp_ratio = max(0.0, current_slope_a_per_hr / safe_max_curr)

    if load_util_ratio <= 0.65:
        base_load = 0.0
    elif load_util_ratio <= 1.0:
        base_load = ((load_util_ratio - 0.65) / 0.35) * 60.0
    else:
        base_load = 60.0 + ((load_util_ratio - 1.0) / 0.30) * 40.0
    ramp_add = min(12.0, max(0.0, current_ramp_ratio - 0.20) * 15.0)
    load_stress_score = round(_clamp(base_load + ramp_add), 2)

    oil_ratio = (float(max_oil_temp_c) / safe_oil_limit) if (has_oil and max_oil_temp_c is not None) else 0.0
    if not has_oil:
        thermal_stress_index = 0.0
    else:
        if oil_ratio <= 0.65:
            base_th = 0.0
        elif oil_ratio <= 0.95:
            base_th = ((oil_ratio - 0.65) / 0.30) * 65.0
        else:
            base_th = 65.0 + ((oil_ratio - 0.95) / 0.20) * 35.0
        slope_add = min(25.0, max(0.0, oil_slope_c_per_hr - 3.0) * 2.0)
        thermal_stress_index = round(_clamp(base_th + slope_add), 2)

    v_pen = min(35.0, max(0.0, max_voltage_dev_pu - 0.03) / 0.09 * 35.0)
    pf_pen = min(20.0, max(0.0, 0.92 - safe_min_pf) / 0.14 * 20.0)
    pq_penalty = round(
        _clamp(
            v_pen
            + pf_pen
            + min(30.0, voltage_sag_count * 10.0)
            + min(25.0, harmonic_spike_count * 12.0)
            + min(65.0, breaker_trip_count * 45.0)
        ),
        2,
    )

    if has_oil:
        weighted = 0.40 * load_stress_score + 0.35 * thermal_stress_index + 0.25 * pq_penalty
    else:
        weighted = 0.55 * load_stress_score + 0.45 * pq_penalty
    peak_sub = max(load_stress_score, thermal_stress_index, pq_penalty)
    crit_mult = 1.0 + 0.15 * (criticality_weight - 1.0)
    risk_score = round(_clamp(max(weighted, 0.85 * peak_sub) * crit_mult), 2)

    if risk_score >= CRITICAL_THRESHOLD:
        risk_level: RiskLevel = "CRITICAL"
    elif risk_score >= HIGH_THRESHOLD:
        risk_level = "HIGH"
    elif risk_score >= WATCH_THRESHOLD:
        risk_level = "WATCH"
    else:
        risk_level = "NORMAL"

    reasons: list[str] = []
    if breaker_trip_count > 0:
        reasons.append(f"Breaker trip event(s) detected ({breaker_trip_count} trips in window)")
    if load_util_ratio >= 0.85:
        reasons.append(f"Elevated load utilization at {load_util_ratio * 100.0:.1f}% of rated capacity")
    if current_ramp_ratio >= 0.25:
        reasons.append(f"Rapid load ramp detected (+{current_slope_a_per_hr:.1f} A/hr)")
    if has_oil and max_oil_temp_c is not None and oil_ratio >= 0.85:
        reasons.append(
            f"Oil temperature reached {max_oil_temp_c:.1f}C ({oil_ratio * 100.0:.1f}% of {safe_oil_limit:.1f}C limit)"
        )
    if has_oil and oil_slope_c_per_hr >= 5.0:
        reasons.append(f"Rapid oil temperature rise (+{oil_slope_c_per_hr:.1f} C/hr)")
    if voltage_sag_count > 0 or max_voltage_dev_pu >= 0.06:
        reasons.append(
            f"Voltage sag/deviation observed (max {max_voltage_dev_pu:.3f} pu, {voltage_sag_count} sag events)"
        )
    if harmonic_spike_count > 0:
        reasons.append(f"Harmonic distortion spike(s) recorded ({harmonic_spike_count} events)")
    if safe_min_pf < 0.88:
        reasons.append(f"Low power factor observed (min PF {safe_min_pf:.3f})")
    if not reasons:
        reasons.append("All monitored electrical and thermal parameters within nominal operating limits")

    if breaker_trip_count > 0:
        dominant = "breaker_trip"
        action = (
            "Dispatch field crew for fault patrol, inspect relay trip logs, "
            "and execute feeder reconfiguration via adjacent tie switches."
        )
    elif has_oil and thermal_stress_index >= 65.0:
        dominant = "thermal_stress"
        action = (
            "Shift downstream load to adjacent feeder, inspect transformer "
            "cooling fans/radiators, and schedule oil DGA inspection."
        )
    elif load_util_ratio >= 1.0:
        dominant = "load_overload"
        action = (
            "Initiate immediate load shifting via tie-switch reconfiguration "
            "or demand-response curtailment to relieve overloaded asset."
        )
    elif voltage_sag_count > 0 or safe_min_pf < 0.88:
        dominant = "power_quality"
        action = (
            "Switch in feeder capacitor banks, verify substation OLTC tap "
            "range, and inspect upstream feeder for voltage drop sources."
        )
    elif harmonic_spike_count > 0:
        dominant = "power_quality"
        action = (
            "Inspect nonlinear industrial/commercial loads on feeder and "
            "verify harmonic filter bank status."
        )
    elif risk_score >= WATCH_THRESHOLD:
        dominant = "thermal_stress" if thermal_stress_index >= load_stress_score else "load_overload"
        action = (
            "Increase SCADA monitoring cadence, track 15-minute load/oil "
            "trends, and pre-stage feeder load-transfer switching plan."
        )
    else:
        dominant = "nominal"
        action = "Continue standard automated SCADA monitoring; no operator action required."

    return {
        "load_utilization_ratio": load_util_ratio,
        "load_stress_score": load_stress_score,
        "thermal_stress_index": thermal_stress_index,
        "power_quality_penalty": pq_penalty,
        "risk_score": risk_score,
        "risk_level": risk_level,
        "risk_tier": LEVEL_TO_TIER[risk_level],
        "dominant_driver": dominant,
        "triggered_reasons": reasons,
        "recommended_action": action,
    }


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
