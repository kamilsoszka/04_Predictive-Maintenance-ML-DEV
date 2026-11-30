from datetime import date, timedelta
from pathlib import Path
from statistics import mean

EXPECTED_SAMPLES_PER_DAY = 96
REPO_ROOT = Path(__file__).resolve().parents[1]
FEATURE_NB = (
    REPO_ROOT
    / "02_feature_engineering_fabric.Notebook"
    / "notebook-content.py"
)


def is_complete_day(sample_count: int) -> bool:
    return sample_count == EXPECTED_SAMPLES_PER_DAY


def in_maintenance_30d_window(feature_date: date, maint_date: date) -> bool:
    start_date = feature_date - timedelta(days=29)
    return start_date <= maint_date <= feature_date


def in_failure_7d_target_window(feature_date: date, fail_date: date) -> bool:
    end_date = feature_date + timedelta(days=7)
    return feature_date < fail_date <= end_date


def compute_change_1d_and_rolling_7d(
    values: list[float],
) -> list[tuple[float, float]]:
    result = []
    for idx, val in enumerate(values):
        change_1d = 0.0 if idx == 0 else val - values[idx - 1]
        start = max(0, idx - 6)
        window = values[start : idx + 1]
        result.append((change_1d, mean(window)))
    return result


def test_feature_notebook_leakage_guards_exist() -> None:
    source = FEATURE_NB.read_text(encoding="utf-8")
    compile(source, str(FEATURE_NB), "exec")

    assert "EXPECTED_SAMPLES_PER_DAY = 96" in source
    for col in [
        "failure_date",
        "failure_id",
        "next_failure_date",
        "pre_failure_signal",
        "degradation_strength",
    ]:
        assert col in source

    assert 'F.col("f.failure_date") > F.col("x.feature_date")' in source
    assert 'F.col("m.maintenance_date") <= F.col("d.feature_date")' in source


def test_completeness_filter_requires_96_samples() -> None:
    assert is_complete_day(96) is True
    assert is_complete_day(95) is False
    assert is_complete_day(97) is False


def test_maintenance_window_is_inclusive_30_days() -> None:
    d = date(2026, 10, 30)
    assert in_maintenance_30d_window(d, d) is True
    assert in_maintenance_30d_window(d, d - timedelta(days=29)) is True
    assert in_maintenance_30d_window(d, d - timedelta(days=30)) is False
    assert in_maintenance_30d_window(d, d + timedelta(days=1)) is False


def test_target_window_excludes_same_day_and_day_8() -> None:
    d = date(2026, 10, 30)
    assert in_failure_7d_target_window(d, d) is False
    assert in_failure_7d_target_window(d, d + timedelta(days=1)) is True
    assert in_failure_7d_target_window(d, d + timedelta(days=7)) is True
    assert in_failure_7d_target_window(d, d + timedelta(days=8)) is False


def test_change_1d_and_rolling_7d() -> None:
    series = [10.0, 12.0, 15.0, 13.0, 14.0, 16.0, 18.0, 20.0]
    out = compute_change_1d_and_rolling_7d(series)

    assert out[0] == (0.0, 10.0)
    assert out[1] == (2.0, 11.0)
    assert out[7] == (2.0, mean([12.0, 15.0, 13.0, 14.0, 16.0, 18.0, 20.0]))
