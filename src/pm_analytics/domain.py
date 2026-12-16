"""Pure Python business and data-quality rules for predictive maintenance."""

from __future__ import annotations

from datetime import date

RISK_LEVEL_ORDER: tuple[str, ...] = ("CRITICAL", "HIGH", "MEDIUM", "LOW")
RISK_LEVEL_RANK_MAP: dict[str, int] = {
    "CRITICAL": 1,
    "HIGH": 2,
    "MEDIUM": 3,
    "LOW": 4,
}
DEFAULT_BACKTEST_DAYS: int = 28
DEFAULT_FEATURE_WINDOW_HOURS: int = 24


def _validate_probability(value: float, name: str = "probability") -> None:
    if not 0.0 <= value <= 1.0:
        raise ValueError(f"{name} must be between 0.0 and 1.0, got {value}")


def classify_risk_level(
    failure_probability: float,
    critical_threshold: float = 0.75,
    high_threshold: float = 0.50,
    medium_threshold: float = 0.25,
) -> str:
    """Classify probability into semantic risk tier independent of binary alert threshold."""
    _validate_probability(failure_probability, "failure_probability")
    _validate_probability(critical_threshold, "critical_threshold")
    _validate_probability(high_threshold, "high_threshold")
    _validate_probability(medium_threshold, "medium_threshold")

    if not (medium_threshold <= high_threshold <= critical_threshold):
        raise ValueError(
            "Thresholds must satisfy medium_threshold <= high_threshold <= critical_threshold"
        )

    if failure_probability >= critical_threshold:
        return "CRITICAL"
    if failure_probability >= high_threshold:
        return "HIGH"
    if failure_probability >= medium_threshold:
        return "MEDIUM"
    return "LOW"


def is_model_alert(failure_probability: float, decision_threshold: float) -> bool:
    """Determine binary operational alert flag from calibrated probability and threshold."""
    _validate_probability(failure_probability, "failure_probability")
    _validate_probability(decision_threshold, "decision_threshold")
    return failure_probability >= decision_threshold


def compute_maintenance_recency(
    reference_date: date,
    last_maintenance_date: date | None,
) -> tuple[bool, int | None]:
    """Compute maintenance history flag and elapsed days without masking missing history as 0."""
    if last_maintenance_date is None:
        return False, None
    if last_maintenance_date > reference_date:
        raise ValueError(
            f"last_maintenance_date ({last_maintenance_date}) cannot be after "
            f"reference_date ({reference_date})"
        )
    return True, (reference_date - last_maintenance_date).days


def validate_dq_metrics(
    total_rows: int,
    quarantined_rows: int,
    max_quarantine_ratio: float = 0.05,
) -> dict[str, int | float | bool]:
    """Evaluate Silver ingestion data-quality gate and quarantine ratio."""
    if total_rows < 0 or quarantined_rows < 0:
        raise ValueError("Row counts must be non-negative")
    if quarantined_rows > total_rows:
        raise ValueError("quarantined_rows cannot exceed total_rows")
    if not 0.0 <= max_quarantine_ratio <= 1.0:
        raise ValueError("max_quarantine_ratio must be between 0.0 and 1.0")

    valid_rows = total_rows - quarantined_rows
    quarantine_ratio = 0.0 if total_rows == 0 else round(quarantined_rows / total_rows, 6)
    dq_passed = total_rows > 0 and quarantine_ratio <= max_quarantine_ratio

    return {
        "total_rows": total_rows,
        "valid_rows": valid_rows,
        "quarantined_rows": quarantined_rows,
        "quarantine_ratio": quarantine_ratio,
        "dq_passed": dq_passed,
    }


def validate_backtest_window(
    window_days: int,
    machine_count: int,
    actual_row_count: int,
) -> bool:
    """Verify exact grain cardinality (window_days * machine_count) for backtest history."""
    if window_days <= 0 or machine_count <= 0 or actual_row_count < 0:
        raise ValueError("window_days and machine_count must be > 0, actual_row_count >= 0")
    return actual_row_count == window_days * machine_count
