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
FACT_TABLE_FILES = {
    "gold_machine_features_daily.tmdl",
    "gold_maintenance_risk_current.tmdl",
    "gold_failure_predictions_history.tmdl",
}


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
                "ERROR",
                file_path,
                "TMDL001",
                "Auto Date/Time must be disabled (__PBI_TimeIntelligenceEnabled = 0).",
            )
        )
    elif "__PBI_TimeIntelligenceEnabled = 0" not in content:
        issues.append(
            ValidationIssue(
                "WARNING",
                file_path,
                "TMDL001",
                "Explicit __PBI_TimeIntelligenceEnabled = 0 annotation is missing.",
            )
        )
    if DEPRECATED_TABLE_PATTERN.search(content):
        issues.append(
            ValidationIssue(
                "ERROR",
                file_path,
                "TMDL002",
                "Deprecated table reference 'gold_failure_predictions' found.",
            )
        )
    return issues


def validate_measure_tmdl_text(content: str, file_path: str) -> list[ValidationIssue]:
    """Validate DAX measure and column contracts inside a table TMDL file."""
    issues: list[ValidationIssue] = []
    if DEPRECATED_TABLE_PATTERN.search(content):
        issues.append(
            ValidationIssue(
                "ERROR",
                file_path,
                "TMDL002",
                "Deprecated table 'gold_failure_predictions' referenced in table TMDL.",
            )
        )
    if Path(file_path).name == "gold_dim_date.tmdl" and "dataCategory: Time" not in content:
        issues.append(
            ValidationIssue(
                "ERROR", file_path, "TMDL005", "gold_dim_date must set dataCategory: Time."
            )
        )
    if Path(file_path).name in FACT_TABLE_FILES and "summarizeBy: sum" in content:
        issues.append(
            ValidationIssue(
                "ERROR", file_path, "TMDL006", "Fact table columns must use summarizeBy: none."
            )
        )
    for block in re.split(r"(?m)^\s*measure\s+", content)[1:]:
        measure_name = block.splitlines()[0].strip().split("=")[0].strip().strip("'")
        if RANKX_PATTERN.search(block) and not SCOPE_GUARD_PATTERN.search(block):
            issues.append(
                ValidationIssue(
                    "ERROR",
                    file_path,
                    "TMDL003",
                    (
                        f"Measure '{measure_name}' uses RANKX without ISINSCOPE/HASONEVALUE "
                        "guard, causing Rank=1 in Total rows."
                    ),
                )
            )
        if measure_name == "Model Alert Rate" and "formatString:" not in block:
            issues.append(
                ValidationIssue(
                    "ERROR",
                    file_path,
                    "TMDL004",
                    "Measure 'Model Alert Rate' is missing an explicit formatString.",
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
    if DEPRECATED_TABLE_PATTERN.search(json.dumps(visual_data)):
        issues.append(
            ValidationIssue(
                "ERROR",
                file_path,
                "PBIR001",
                "Visual references deprecated table 'gold_failure_predictions'.",
            )
        )
    for projection in _collect_query_projections(visual_data):
        field = projection.get("field", {})
        if isinstance(field, dict) and "Aggregation" in field:
            query_ref = projection.get("queryRef", "<unknown>")
            issues.append(
                ValidationIssue(
                    "ERROR",
                    file_path,
                    "PBIR002",
                    (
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
            literal_value = (
                entries.get("properties", {})
                .get("type", {})
                .get("expr", {})
                .get("Literal", {})
                .get("Value", "")
            )
            if "PageNavigation" in str(literal_value):
                return True
    return False


def validate_report_json(
    report_data: dict[str, Any], report_root: Path | None = None, file_path: str = "report.json"
) -> list[ValidationIssue]:
    """Validate PBIR report.json theme references against static resources."""
    issues: list[ValidationIssue] = []
    theme_collection = report_data.get("themeCollection", {})
    if not isinstance(theme_collection, dict) or report_root is None:
        return issues
    for theme_key in ("customTheme", "baseTheme"):
        theme_obj = theme_collection.get(theme_key)
        if not isinstance(theme_obj, dict):
            continue
        name, ttype = theme_obj.get("name"), theme_obj.get("type")
        if not isinstance(name, str):
            continue
        if ttype == "RegisteredResources":
            expected = report_root / "StaticResources" / "RegisteredResources" / name
        elif ttype == "SharedResources":
            fname = name if name.endswith(".json") else f"{name}.json"
            expected = report_root / "StaticResources" / "SharedResources" / "BaseThemes" / fname
        else:
            continue
        if not expected.exists():
            issues.append(
                ValidationIssue(
                    "ERROR", file_path, "PBIR003", f"Missing theme '{name}' at '{expected}'."
                )
            )
    return issues


def _is_ignored_path(path: Path) -> bool:
    return any(part.startswith(".") or part == "tmp" for part in path.parts)


def audit_pbip_directory(repo_root: Path) -> list[ValidationIssue]:
    """Scan SemanticModel and Report directories under repo_root and return all issues."""
    issues: list[ValidationIssue] = []

    def clean(g: str) -> list[Path]:
        return sorted(
            p for p in repo_root.rglob(g) if not _is_ignored_path(p.relative_to(repo_root))
        )

    for model_file in clean("model.tmdl"):
        issues.extend(
            validate_model_tmdl_text(
                model_file.read_text(encoding="utf-8"), str(model_file.relative_to(repo_root))
            )
        )
    for table_file in clean("tables/*.tmdl"):
        issues.extend(
            validate_measure_tmdl_text(
                table_file.read_text(encoding="utf-8"), str(table_file.relative_to(repo_root))
            )
        )
    for report_file in clean("report.json"):
        root_dir = (
            report_file.parent.parent
            if report_file.parent.name == "definition"
            else report_file.parent
        )
        issues.extend(
            validate_report_json(
                json.loads(report_file.read_text(encoding="utf-8")),
                root_dir,
                str(report_file.relative_to(repo_root)),
            )
        )
    for page_file in clean("page.json"):
        visuals = [
            json.loads(v.read_text(encoding="utf-8"))
            for v in sorted(page_file.parent.glob("visuals/*/visual.json"))
        ]
        if visuals and not has_page_navigation(visuals):
            issues.append(
                ValidationIssue(
                    "ERROR",
                    str(page_file.relative_to(repo_root)),
                    "PBIR004",
                    "Page is missing a PageNavigation button.",
                )
            )
    for vf in clean("visual.json"):
        issues.extend(
            validate_visual_json(
                json.loads(vf.read_text(encoding="utf-8")), str(vf.relative_to(repo_root))
            )
        )
        if not (vf.parent / "mobile.json").exists():
            issues.append(
                ValidationIssue(
                    "ERROR",
                    str(vf.relative_to(repo_root)),
                    "PBIR005",
                    "Visual is missing mobile.json layout.",
                )
            )
    return issues
