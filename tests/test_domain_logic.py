"""Unit tests (positive and negative) for pm_analytics.domain."""

from datetime import date

import pytest

from pm_analytics.domain import (
    classify_risk_level,
    compute_maintenance_recency,
    is_model_alert,
    validate_backtest_window,
    validate_dq_metrics,
)


@pytest.mark.parametrize(
    ("probability", "expected"),
    [
        (0.95, "CRITICAL"),
        (0.75, "CRITICAL"),
        (0.60, "HIGH"),
        (0.50, "HIGH"),
        (0.30, "MEDIUM"),
        (0.25, "MEDIUM"),
        (0.10, "LOW"),
        (0.0, "LOW"),
    ],
)
def test_classify_risk_level_boundaries(probability: float, expected: str) -> None:
    assert classify_risk_level(probability) == expected


@pytest.mark.parametrize("invalid_prob", [-0.01, 1.01])
def test_classify_risk_level_rejects_out_of_range_probability(invalid_prob: float) -> None:
    with pytest.raises(ValueError, match="failure_probability"):
        classify_risk_level(invalid_prob)


def test_classify_risk_level_rejects_unsorted_thresholds() -> None:
    with pytest.raises(ValueError, match="Thresholds must satisfy"):
        classify_risk_level(0.5, critical_threshold=0.4, high_threshold=0.6)


def test_is_model_alert_positive_and_negative() -> None:
    assert is_model_alert(0.7203, 0.7203) is True
    assert is_model_alert(0.7202, 0.7203) is False


def test_compute_maintenance_recency_handles_missing_history_explicitly() -> None:
    has_history, days = compute_maintenance_recency(date(2026, 12, 16), None)
    assert has_history is False
    assert days is None


def test_compute_maintenance_recency_valid_and_future_date() -> None:
    has_history, days = compute_maintenance_recency(date(2026, 12, 16), date(2026, 12, 10))
    assert has_history is True
    assert days == 6

    with pytest.raises(ValueError, match="cannot be after"):
        compute_maintenance_recency(date(2026, 12, 16), date(2026, 12, 17))


def test_validate_dq_metrics_pass_fail_and_invalid_inputs() -> None:
    passed = validate_dq_metrics(total_rows=1000, quarantined_rows=12)
    assert passed["valid_rows"] == 988
    assert passed["quarantine_ratio"] == 0.012
    assert passed["dq_passed"] is True

    failed = validate_dq_metrics(total_rows=100, quarantined_rows=10)
    assert failed["dq_passed"] is False

    empty_failed = validate_dq_metrics(total_rows=0, quarantined_rows=0)
    assert empty_failed["dq_passed"] is False

    with pytest.raises(ValueError, match="cannot exceed"):
        validate_dq_metrics(total_rows=10, quarantined_rows=11)


def test_validate_backtest_window_detects_cumulative_leakage() -> None:
    assert validate_backtest_window(window_days=28, machine_count=100, actual_row_count=2800)
    assert not validate_backtest_window(window_days=28, machine_count=100, actual_row_count=3100)

    with pytest.raises(ValueError):
        validate_backtest_window(window_days=0, machine_count=100, actual_row_count=0)
