"""Contract validators for Power BI Semantic Model (TMDL) and Report (PBIR) artifacts."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

DEPRECATED_TABLE_PATTERN = re.compile(r"\bgold_failure_predictions\b(?!_history)")
RANKX_PATTERN = re.compile(r"\bRANKX\s*\(", re.IGNORECASE)
SCOPE_GUARD_PATTERN = re.compile(r"\b(ISINSCOPE|HASONEVALUE)\s*\(", re.IGNORECASE)


@dataclass(frozen=True)
class ValidationIssue:
    """Single contract violation detected in TMDL or PBIR files."""

    severity: str
    file_path: str
    rule_id: str
    message: str


def validate_model_tmdl_text(content: str, file_path: str = "model.tmdl") -> list[ValidationIssue]:
    """Validate global model.tmdl settings and deprecated table references."""
    issues: list[ValidationIssue] = []

    if "__PBI_TimeIntelligenceEnabled = 1" in content:
        issues.append(
            ValidationIssue(
                severity="ERROR",
                file_path=file_path,
                rule_id="TMDL001",
                message="Auto Date/Time must be disabled (__PBI_TimeIntelligenceEnabled = 0).",
            )
        )
    elif "__PBI_TimeIntelligenceEnabled = 0" not in content:
        issues.append(
            ValidationIssue(
                severity="WARNING",
                file_path=file_path,
                rule_id="TMDL001",
                message="Explicit __PBI_TimeIntelligenceEnabled = 0 annotation is missing.",
            )
        )

    if DEPRECATED_TABLE_PATTERN.search(content):
        issues.append(
            ValidationIssue(
                severity="ERROR",
                file_path=file_path,
                rule_id="TMDL002",
                message="Deprecated table reference 'gold_failure_predictions' found.",
            )
        )

    return issues


def validate_measure_tmdl_text(content: str, file_path: str) -> list[ValidationIssue]:
    """Validate DAX measure contracts inside a table TMDL file."""
    issues: list[ValidationIssue] = []

    if DEPRECATED_TABLE_PATTERN.search(content):
        issues.append(
            ValidationIssue(
                severity="ERROR",
                file_path=file_path,
                rule_id="TMDL002",
                message="Deprecated table 'gold_failure_predictions' referenced in table TMDL.",
            )
        )

    measure_blocks = re.split(r"(?m)^\s*measure\s+", content)
    for block in measure_blocks[1:]:
        header_line = block.splitlines()[0].strip()
        measure_name = header_line.split("=")[0].strip().strip("'")

        if RANKX_PATTERN.search(block) and not SCOPE_GUARD_PATTERN.search(block):
            issues.append(
                ValidationIssue(
                    severity="ERROR",
                    file_path=file_path,
                    rule_id="TMDL003",
                    message=(
                        f"Measure '{measure_name}' uses RANKX without ISINSCOPE/HASONEVALUE "
                        "guard, causing Rank=1 in Total rows."
                    ),
                )
            )

        if measure_name == "Model Alert Rate" and "formatString:" not in block:
            issues.append(
                ValidationIssue(
                    severity="ERROR",
                    file_path=file_path,
                    rule_id="TMDL004",
                    message="Measure 'Model Alert Rate' is missing an explicit formatString.",
                )
            )

    return issues


def _collect_query_projections(visual_data: dict[str, Any]) -> list[dict[str, Any]]:
    projections: list[dict[str, Any]] = []
    query_state = visual_data.get("visual", {}).get("query", {}).get("queryState", {})
    if not isinstance(query_state, dict):
        return projections
    for bucket in query_state.values():
        if isinstance(bucket, dict):
            items = bucket.get("projections", [])
            if isinstance(items, list):
                projections.extend(item for item in items if isinstance(item, dict))
    return projections


def validate_visual_json(visual_data: dict[str, Any], file_path: str) -> list[ValidationIssue]:
    """Validate PBIR visual.json for implicit aggregations and orphaned references."""
    issues: list[ValidationIssue] = []
    raw_text = json.dumps(visual_data)

    if DEPRECATED_TABLE_PATTERN.search(raw_text):
        issues.append(
            ValidationIssue(
                severity="ERROR",
                file_path=file_path,
                rule_id="PBIR001",
                message="Visual references deprecated table 'gold_failure_predictions'.",
            )
        )

    for projection in _collect_query_projections(visual_data):
        field = projection.get("field", {})
        if isinstance(field, dict) and "Aggregation" in field:
            query_ref = projection.get("queryRef", "<unknown>")
            issues.append(
                ValidationIssue(
                    severity="ERROR",
                    file_path=file_path,
                    rule_id="PBIR002",
                    message=(
                        f"Implicit aggregation used in projection '{query_ref}'. "
                        "Use an explicit DAX Measure instead."
                    ),
                )
            )

    return issues


def has_page_navigation(visuals: list[dict[str, Any]]) -> bool:
    """Return True if at least one visual defines a PageNavigation action."""
    for visual_data in visuals:
        objects = visual_data.get("visual", {}).get("visualContainerObjects", {})
        if not isinstance(objects, dict):
            continue
        for entries in objects.get("visualLink", []):
            if not isinstance(entries, dict):
                continue
            link_type = entries.get("properties", {}).get("type", {})
            literal_value = link_type.get("expr", {}).get("Literal", {}).get("Value", "")
            if "PageNavigation" in str(literal_value):
                return True
    return False


def validate_report_json(
    report_data: dict[str, Any],
    report_root: Path | None = None,
    file_path: str = "report.json",
) -> list[ValidationIssue]:
    """Validate PBIR report.json theme references against registered resources."""
    issues: list[ValidationIssue] = []
    theme_collection = report_data.get("themeCollection", {})
    if not isinstance(theme_collection, dict):
        return issues

    for theme_key in ("customTheme", "baseTheme"):
        theme_obj = theme_collection.get(theme_key)
        if not isinstance(theme_obj, dict):
            continue
        theme_name = theme_obj.get("name")
        theme_type = theme_obj.get("type")
        if (
            report_root is not None
            and theme_type == "RegisteredResources"
            and isinstance(theme_name, str)
        ):
            expected_path = report_root / "StaticResources" / "RegisteredResources" / theme_name
            if not expected_path.exists():
                issues.append(
                    ValidationIssue(
                        severity="ERROR",
                        file_path=file_path,
                        rule_id="PBIR003",
                        message=(f"Missing registered theme '{theme_name}' at '{expected_path}'."),
                    )
                )

    return issues


def audit_pbip_directory(repo_root: Path) -> list[ValidationIssue]:
    """Scan SemanticModel and Report directories under repo_root and return all issues."""
    issues: list[ValidationIssue] = []

    for model_file in sorted(repo_root.rglob("model.tmdl")):
        issues.extend(
            validate_model_tmdl_text(
                model_file.read_text(encoding="utf-8"),
                file_path=str(model_file.relative_to(repo_root)),
            )
        )

    for table_file in sorted(repo_root.rglob("tables/*.tmdl")):
        issues.extend(
            validate_measure_tmdl_text(
                table_file.read_text(encoding="utf-8"),
                file_path=str(table_file.relative_to(repo_root)),
            )
        )

    for report_file in sorted(repo_root.rglob("report.json")):
        report_data = json.loads(report_file.read_text(encoding="utf-8"))
        issues.extend(
            validate_report_json(
                report_data,
                report_root=report_file.parent,
                file_path=str(report_file.relative_to(repo_root)),
            )
        )

    for visual_file in sorted(repo_root.rglob("visual.json")):
        visual_data = json.loads(visual_file.read_text(encoding="utf-8"))
        issues.extend(
            validate_visual_json(
                visual_data,
                file_path=str(visual_file.relative_to(repo_root)),
            )
        )

    return issues
