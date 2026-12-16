#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

MODEL_DIR_CANDIDATE = Path("Predictive Maintenance Analytics.SemanticModel")
DIRECTLAKE_EXPRESSION_NAME = "DirectLake - lh_predictive_maintenance"

REQUIRED_TABLES = {
    "gold_failure_predictions",
    "gold_machine_features_daily",
    "gold_maintenance_risk_current",
    "gold_dim_machine",
    "gold_dim_date",
    "gold_failure_predictions_history",
}

REQUIRED_RELATIONSHIPS = {
    ("gold_maintenance_risk_current.machine_id", "gold_dim_machine.machine_id"),
    ("gold_failure_predictions_history.machine_id", "gold_dim_machine.machine_id"),
    ("gold_machine_features_daily.machine_id", "gold_dim_machine.machine_id"),
    ("gold_failure_predictions.machine_id", "gold_dim_machine.machine_id"),
    ("gold_maintenance_risk_current.feature_date", "gold_dim_date.date_key"),
    ("gold_failure_predictions_history.feature_date", "gold_dim_date.date_key"),
    ("gold_machine_features_daily.feature_date", "gold_dim_date.date_key"),
    ("gold_failure_predictions.feature_date", "gold_dim_date.date_key"),
}


@dataclass
class Finding:
    level: str
    code: str
    message: str
    file: str = ""
    line: int | None = None

    def format(self) -> str:
        loc = self.file or ""
        if self.line is not None:
            loc += f":{self.line}"
        prefix = f"[{loc}] " if loc else ""
        return f"{self.level:7s} {self.code:24s} {prefix}{self.message}"


@dataclass
class ModelSummary:
    tables: dict[str, dict[str, Any]] = field(default_factory=dict)
    relationships: list[tuple[str, str]] = field(default_factory=list)
    has_directlake: bool = False


def _depth(line: str) -> int:
    tabs = 0
    spaces = 0
    for ch in line:
        if ch == "\t":
            tabs += 1
        elif ch == " ":
            spaces += 1
        else:
            break
    return tabs + (spaces // 4)


def parse_tmdl_dir(model_dir: Path, findings: list[Finding]) -> ModelSummary:
    summary = ModelSummary()
    tmdl_files = sorted(model_dir.rglob("*.tmdl"))
    if not tmdl_files:
        findings.append(
            Finding("ERROR", "NO_TMDL", "Brak plików .tmdl w katalogu modelu", str(model_dir))
        )
        return summary

    for f in tmdl_files:
        raw = f.read_text(encoding="utf-8-sig", errors="replace").replace("\r\n", "\n")
        if "```" in raw:
            findings.append(
                Finding("ERROR", "TMDL_MARKDOWN_FENCE", "Znaleziono znaczniki ``` w TMDL", str(f))
            )

        lines = [
            (i, ln.strip(), _depth(ln))
            for i, ln in enumerate(raw.split("\n"), start=1)
            if ln.strip()
        ]
        i = 0
        n = len(lines)
        while i < n:
            lno, st, dp = lines[i]
            m_tbl = re.match(r"^table\s+(.+)$", st)
            if m_tbl:
                tname = m_tbl.group(1).strip().strip("'\"")
                tdepth = dp
                info = summary.tables.setdefault(
                    tname, {"columns": set(), "measures": set(), "partitions": []}
                )
                i += 1
                while i < n and lines[i][2] > tdepth:
                    clno, cst, cdp = lines[i]
                    m_col = re.match(r"^column\s+(.+)$", cst)
                    if m_col and cdp == tdepth + 1:
                        info["columns"].add(m_col.group(1).strip().strip("'\""))
                    m_meas = re.match(r"^measure\s+(?:'([^']+)'|\"([^\"]+)\"|([^=]+?))\s*=", cst)
                    if m_meas and cdp == tdepth + 1:
                        mname = (m_meas.group(1) or m_meas.group(2) or m_meas.group(3)).strip()
                        info["measures"].add(mname)
                    m_part = re.match(r"^partition\s+(.+?)(?:\s*=\s*(.*))?$", cst)
                    if m_part and cdp == tdepth + 1:
                        info["partitions"].append(m_part.group(1).strip())
                    i += 1
                continue

            m_rel = re.match(r"^relationship\s+(\S+)", st)
            if m_rel:
                rdepth = dp
                frm = to = None
                i += 1
                while i < n and lines[i][2] > rdepth:
                    rst = lines[i][1]
                    if rst.startswith("fromColumn:"):
                        frm = rst.partition(":")[2].strip().strip("'\"")
                    elif rst.startswith("toColumn:"):
                        to = rst.partition(":")[2].strip().strip("'\"")
                    i += 1
                if frm and to:
                    summary.relationships.append((frm, to))
                continue

            if st.startswith(f"expression '{DIRECTLAKE_EXPRESSION_NAME}'") or st.startswith(
                f"expression {DIRECTLAKE_EXPRESSION_NAME}"
            ):
                summary.has_directlake = True

            i += 1

    for tbl in REQUIRED_TABLES:
        if tbl not in summary.tables:
            findings.append(
                Finding("ERROR", "MISSING_TABLE", f"Brak wymaganej tabeli {tbl}", str(model_dir))
            )
        elif not summary.tables[tbl]["partitions"]:
            findings.append(
                Finding(
                    "ERROR",
                    "MISSING_PARTITION",
                    f"Tabela {tbl} nie ma partycji DirectLake",
                    str(model_dir),
                )
            )

    for pair in REQUIRED_RELATIONSHIPS:
        if pair not in set(summary.relationships):
            findings.append(
                Finding(
                    "ERROR",
                    "MISSING_RELATIONSHIP",
                    f"Brak relacji {pair[0]} -> {pair[1]}",
                    str(model_dir),
                )
            )

    if not summary.has_directlake:
        findings.append(
            Finding("ERROR", "MISSING_DIRECTLAKE_EXPR", "Brak wyrażenia DirectLake", str(model_dir))
        )

    pbism = model_dir / "definition.pbism"
    if pbism.exists():
        try:
            data = json.loads(pbism.read_text(encoding="utf-8-sig"))
            ver = float(str(data.get("version", "0")))
            if ver < 4.0:
                findings.append(
                    Finding(
                        "ERROR",
                        "PBISM_VERSION",
                        f"definition.pbism ma wersję {ver}, wymagane >= 4.0",
                        str(pbism),
                    )
                )
        except Exception as exc:
            findings.append(
                Finding(
                    "ERROR", "BAD_PBISM", f"Błąd parsowania definition.pbism: {exc}", str(pbism)
                )
            )
    else:
        findings.append(Finding("ERROR", "MISSING_PBISM", "Brak definition.pbism", str(model_dir)))

    return summary


def export_model_schema(summary: ModelSummary, out_path: Path) -> None:
    payload = {
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "tables": {
            tname: {
                "columns": {c: {"dataType": None} for c in sorted(info["columns"])},
                "measures": {m: {"formatString": None} for m in sorted(info["measures"])},
            }
            for tname, info in summary.tables.items()
        },
        "relationships": [{"from": a, "to": b} for a, b in summary.relationships],
        "has_directlake_expression": summary.has_directlake,
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def validate(model_dir: Path | None = None) -> tuple[list[Finding], ModelSummary]:
    mdir = model_dir or MODEL_DIR_CANDIDATE
    findings: list[Finding] = []
    summary = parse_tmdl_dir(mdir, findings)
    return findings, summary


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", type=Path, default=MODEL_DIR_CANDIDATE)
    ap.add_argument("--export-schema", type=Path, default=None)
    ap.add_argument("--strict", action="store_true")
    args = ap.parse_args(argv)

    findings, summary = validate(args.model_dir)
    errors = [f for f in findings if f.level == "ERROR"]
    warnings = [f for f in findings if f.level == "WARNING"]
    for f in findings:
        print(f.format())
    if args.export_schema:
        export_model_schema(summary, args.export_schema)
        print(f"Exported TMDL schema: {args.export_schema}")
    print(
        f"TMDL_VALIDATOR: tables={len(summary.tables)} relationships={len(summary.relationships)} errors={len(errors)} warnings={len(warnings)}"  # noqa: E501
    )
    return 1 if (errors or (args.strict and warnings)) else 0


if __name__ == "__main__":
    sys.exit(main())
