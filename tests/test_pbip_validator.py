"""Positive and negative contract tests for pm_analytics.pbip_validator."""

from pathlib import Path

from pm_analytics.pbip_validator import (
    has_page_navigation,
    validate_measure_tmdl_text,
    validate_model_tmdl_text,
    validate_report_json,
    validate_visual_json,
)


def test_validate_model_tmdl_passes_clean_definition() -> None:
    clean_model = """
model Model
    annotation __PBI_TimeIntelligenceEnabled = 0
ref table gold_maintenance_risk_current
ref table gold_failure_predictions_history
"""
    assert validate_model_tmdl_text(clean_model) == []


def test_validate_model_tmdl_flags_auto_datetime_and_deprecated_table() -> None:
    bad_model = """
model Model
    annotation __PBI_TimeIntelligenceEnabled = 1
ref table gold_failure_predictions
"""
    issues = validate_model_tmdl_text(bad_model)
    rule_ids = {issue.rule_id for issue in issues}
    assert rule_ids == {"TMDL001", "TMDL002"}


def test_validate_measure_tmdl_flags_unguarded_rankx_and_missing_format() -> None:
    bad_table = """
table gold_maintenance_risk_current
    measure 'Machine Risk Rank' =
            IF(
                NOT ISBLANK(MAX(gold_maintenance_risk_current[failure_probability])),
                RANKX(ALLSELECTED(gold_dim_machine[machine_id]), [Avg Failure Prob], , DESC)
            )
    measure 'Model Alert Rate' = DIVIDE([Active Alerts Current], [Total Machines Current], 0)
"""
    issues = validate_measure_tmdl_text(bad_table, "gold_maintenance_risk_current.tmdl")
    rule_ids = {issue.rule_id for issue in issues}
    assert rule_ids == {"TMDL003", "TMDL004"}


def test_validate_measure_tmdl_passes_guarded_rankx_and_formatted_rate() -> None:
    good_table = """
table gold_maintenance_risk_current
    measure 'Machine Risk Rank' =
            IF(
                ISINSCOPE(gold_dim_machine[machine_id]),
                RANKX(ALLSELECTED(gold_dim_machine[machine_id]), [Avg Failure Prob], , DESC)
            )
    measure 'Model Alert Rate' = DIVIDE([Active Alerts Current], [Total Machines Current], 0)
        formatString: 0.0%
"""
    assert validate_measure_tmdl_text(good_table, "gold_maintenance_risk_current.tmdl") == []


def test_validate_visual_json_detects_implicit_aggregation_and_deprecated_table() -> None:
    bad_visual = {
        "visual": {
            "query": {
                "queryState": {
                    "Values": {
                        "projections": [
                            {
                                "queryRef": "Sum(gold_failure_predictions.model_alert)",
                                "field": {"Aggregation": {"Function": 0}},
                            }
                        ]
                    }
                }
            }
        }
    }
    issues = validate_visual_json(bad_visual, "visual.json")
    rule_ids = {issue.rule_id for issue in issues}
    assert rule_ids == {"PBIR001", "PBIR002"}


def test_validate_visual_json_passes_explicit_measure() -> None:
    good_visual = {
        "visual": {
            "query": {
                "queryState": {
                    "Values": {
                        "projections": [
                            {
                                "queryRef": "gold_maintenance_risk_current.Active Alerts Current",
                                "field": {"Measure": {"Property": "Active Alerts Current"}},
                            }
                        ]
                    }
                }
            }
        }
    }
    assert validate_visual_json(good_visual, "visual.json") == []


def test_has_page_navigation_positive_and_negative() -> None:
    button_visual = {
        "visual": {
            "visualContainerObjects": {
                "visualLink": [
                    {"properties": {"type": {"expr": {"Literal": {"Value": "'PageNavigation'"}}}}}
                ]
            }
        }
    }
    assert has_page_navigation([button_visual]) is True
    assert has_page_navigation([{"visual": {}}]) is False


def test_validate_report_json_detects_missing_registered_theme(tmp_path: Path) -> None:
    report_data = {
        "themeCollection": {
            "customTheme": {
                "name": "CopilotDefault.json",
                "type": "RegisteredResources",
            }
        }
    }
    issues = validate_report_json(report_data, report_root=tmp_path)
    assert len(issues) == 1
    assert issues[0].rule_id == "PBIR003"

    theme_dir = tmp_path / "StaticResources" / "RegisteredResources"
    theme_dir.mkdir(parents=True)
    (theme_dir / "CopilotDefault.json").write_text("{}", encoding="utf-8")
    assert validate_report_json(report_data, report_root=tmp_path) == []
