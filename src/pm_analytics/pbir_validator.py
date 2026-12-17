#!/usr/bin/env python3
from __future__ import annotations

import argparse
import ast
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

REPORT_DIR_DEFAULT = Path("Predictive Maintenance Dashboard.Report")
NOTEBOOK_DIR_DEFAULT = Path("PredictiveMaintenanceReport_Designer.Notebook")
MODEL_SCHEMA_DEFAULT = Path("tmp/model_schema.json")
PAGE_WIDTH_DEFAULT = 1280

ALLOWED_PROJECT_GUIDS = {
    "62823219-97ec-413a-b9df-33901ded29df",
    "c56764af-f044-43e4-87cd-b1f2db6b7fa7",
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


def read_json(path: Path, findings: list[Finding]) -> Any | None:
    try:
        raw = path.read_text(encoding="utf-8-sig")
    except Exception as exc:
        findings.append(Finding("ERROR", "READ_ERROR", str(exc), str(path)))
        return None
    if "```" in raw:
        findings.append(
            Finding("ERROR", "JSON_MARKDOWN_FENCE", "Znaleziono ``` w pliku JSON", str(path))
        )
    try:
        return json.loads(raw)
    except Exception as exc:
        findings.append(Finding("ERROR", "BAD_JSON", f"Niepoprawny JSON: {exc}", str(path)))
        return None


def _extract_entity(expr: Any) -> str | None:
    if not isinstance(expr, dict):
        return None
    sr = expr.get("SourceRef")
    if isinstance(sr, dict) and isinstance(sr.get("Entity"), str):
        return sr["Entity"]
    for v in expr.values():
        if isinstance(v, (dict, list)):
            found = _extract_entity(v)
            if found:
                return found
    return None


def _collect_refs(node: Any, out: list[tuple[str, str]]) -> None:
    if isinstance(node, dict):
        for kind in ("Column", "Measure", "HierarchyLevel", "Detail"):
            val = node.get(kind)
            if isinstance(val, dict) and isinstance(val.get("Property"), str):
                ent = _extract_entity(val.get("Expression"))
                if ent:
                    out.append((ent, val["Property"]))
        agg = node.get("Aggregation")
        if isinstance(agg, dict) and isinstance(agg.get("Property"), str):
            ent = _extract_entity(agg.get("Expression"))
            if ent:
                out.append((ent, agg["Property"]))
        for v in node.values():
            if isinstance(v, (dict, list)):
                _collect_refs(v, out)
    elif isinstance(node, list):
        for item in node:
            _collect_refs(item, out)


def load_model_tables(schema_path: Path, findings: list[Finding]) -> dict[str, dict[str, set[str]]]:
    tables: dict[str, dict[str, set[str]]] = {}
    if schema_path.exists():
        doc = read_json(schema_path, findings)
        if isinstance(doc, dict) and isinstance(doc.get("tables"), dict):
            for tname, tinfo in doc["tables"].items():
                cols = set((tinfo.get("columns") or {}).keys())
                meas = set((tinfo.get("measures") or {}).keys())
                tables[tname] = {"columns": cols, "measures": meas}
            return tables

    # fallback: parsuj TMDL bezpośrednio
    mdir = Path("Predictive Maintenance Analytics.SemanticModel")
    if not mdir.exists():
        findings.append(
            Finding(
                "ERROR",
                "NO_MODEL_SCHEMA",
                f"Brak {schema_path} oraz katalogu modelu",
                str(schema_path),
            )
        )
        return tables

    for f in mdir.rglob("*.tmdl"):
        text = f.read_text(encoding="utf-8-sig", errors="replace")
        cur_table = None
        for line in text.splitlines():
            stripped = line.strip()
            m_tbl = re.match(r"^table\s+(.+)$", stripped)
            if m_tbl:
                cur_table = m_tbl.group(1).strip().strip("'\"")
                tables.setdefault(cur_table, {"columns": set(), "measures": set()})
                continue
            if cur_table:
                m_col = re.match(r"^column\s+(.+)$", stripped)
                if m_col:
                    tables[cur_table]["columns"].add(m_col.group(1).strip().strip("'\""))
                m_meas = re.match(r"^measure\s+(?:'([^']+)'|\"([^\"]+)\"|([^=]+?))\s*=", stripped)
                if m_meas:
                    mname = (m_meas.group(1) or m_meas.group(2) or m_meas.group(3)).strip()
                    tables[cur_table]["measures"].add(mname)
    return tables


def audit_report(
    report_dir: Path, model_tables: dict[str, dict[str, set[str]]], findings: list[Finding]
) -> dict[str, int]:
    stats = {"pages": 0, "visuals": 0, "refs": 0}
    if not report_dir.exists():
        findings.append(
            Finding("ERROR", "MISSING_REPORT_DIR", "Brak katalogu raportu", str(report_dir))
        )
        return stats

    if not list(report_dir.rglob("definition.pbir")):
        findings.append(
            Finding("ERROR", "MISSING_DEFINITION_PBIR", "Brak definition.pbir", str(report_dir))
        )

    page_files = sorted(
        p for p in report_dir.rglob("page.json") if p.parent.name not in ("pages", "definition")
    )
    visual_files = sorted(report_dir.rglob("visual.json"))
    stats["pages"] = len(page_files)
    stats["visuals"] = len(visual_files)

    if not page_files:
        findings.append(Finding("ERROR", "NO_PAGES", "Brak page.json", str(report_dir)))

    visual_names: dict[str, str] = {}
    for vf in visual_files:
        doc = read_json(vf, findings)
        if not isinstance(doc, dict):
            continue
        name = doc.get("name")
        if isinstance(name, str):
            if name in visual_names:
                findings.append(
                    Finding(
                        "ERROR",
                        "DUPLICATE_VISUAL_NAME",
                        f"Duplikat nazwy '{name}': {visual_names[name]} vs {vf}",
                        str(vf),
                    )
                )
            else:
                visual_names[name] = str(vf)

        refs: list[tuple[str, str]] = []
        _collect_refs(doc, refs)
        stats["refs"] += len(refs)
        for ent, prop in refs:
            if ent not in model_tables:
                findings.append(
                    Finding(
                        "ERROR",
                        "VISUAL_UNKNOWN_TABLE",
                        f"Nieznana tabela '{ent}' w wizualizacji {vf.name}",
                        str(vf),
                    )
                )
            elif (
                prop not in model_tables[ent]["columns"]
                and prop not in model_tables[ent]["measures"]
            ):
                findings.append(
                    Finding(
                        "ERROR",
                        "VISUAL_UNKNOWN_FIELD",
                        f"Brak pola '{ent}[{prop}]' w modelu",
                        str(vf),
                    )
                )

        pos = doc.get("position")
        if isinstance(pos, dict):
            x, w = pos.get("x"), pos.get("width")
            if isinstance(x, (int, float)) and isinstance(w, (int, float)):
                if x < 0 or w <= 0:
                    findings.append(
                        Finding(
                            "WARNING",
                            "VISUAL_BAD_POSITION",
                            f"Niepoprawna pozycja wizualizacji {vf.name}",
                            str(vf),
                        )
                    )
                elif x + w > PAGE_WIDTH_DEFAULT * 2:
                    findings.append(
                        Finding(
                            "WARNING",
                            "VISUAL_OUT_OF_BOUNDS",
                            f"x+w={x + w} przekracza granice",
                            str(vf),
                        )
                    )

    return stats


def audit_notebook(nb_dir: Path, findings: list[Finding]) -> int:
    if not nb_dir.exists():
        findings.append(
            Finding("WARNING", "MISSING_NOTEBOOK", "Brak katalogu notebooka Designer", str(nb_dir))
        )
        return 0
    py_files = sorted(nb_dir.rglob("*.py"))
    if not py_files:
        findings.append(
            Finding(
                "WARNING", "NOTEBOOK_NO_PY", "Brak plików .py w notebooku Designer", str(nb_dir)
            )
        )
        return 0

    guid_re = re.compile(
        r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
    )
    for f in py_files:
        text = f.read_text(encoding="utf-8-sig", errors="replace")
        if "```" in text:
            findings.append(
                Finding(
                    "ERROR", "NOTEBOOK_MARKDOWN_FENCE", "Znaleziono ``` w kodzie notebooka", str(f)
                )
            )
        try:
            tree = ast.parse(text)
        except SyntaxError as exc:
            findings.append(
                Finding(
                    "ERROR", "NOTEBOOK_SYNTAX_ERROR", f"Błąd składni: {exc.msg}", str(f), exc.lineno
                )
            )
            continue

        calls: list[tuple[str, int]] = []
        has_logging = False
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                fname = ""
                if isinstance(node.func, ast.Attribute):
                    fname = node.func.attr
                elif isinstance(node.func, ast.Name):
                    fname = node.func.id
                if fname:
                    calls.append((fname.lower(), getattr(node, "lineno", 0)))
                    if fname in ("info", "warning", "error", "debug", "exception"):
                        has_logging = True

        updates = [
            ln for name, ln in calls if "updatedefinition" in name or "update_definition" in name
        ]
        validates = [ln for name, ln in calls if "validat" in name]
        if updates and not validates:
            findings.append(
                Finding("ERROR", "NOTEBOOK_NO_VALIDATION", "updateDefinition bez walidacji", str(f))
            )
        elif updates and validates and min(validates) > min(updates):
            findings.append(
                Finding(
                    "WARNING",
                    "NOTEBOOK_VALIDATION_ORDER",
                    "Walidacja wywoływana po updateDefinition",
                    str(f),
                )
            )

        if not has_logging:
            findings.append(
                Finding("WARNING", "NOTEBOOK_NO_LOGGING", "Brak wywołań logging", str(f))
            )

        for lineno, line in enumerate(text.splitlines(), start=1):
            if line.strip().startswith("#"):
                continue
            for m in guid_re.finditer(line):
                g = m.group(0).lower()
                if g not in ALLOWED_PROJECT_GUIDS:
                    findings.append(
                        Finding(
                            "WARNING",
                            "UNEXPECTED_HARDCODED_GUID",
                            f"Nieznany GUID {m.group(0)}",
                            str(f),
                            lineno,
                        )
                    )
                break

    return len(py_files)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--report-dir", type=Path, default=REPORT_DIR_DEFAULT)
    ap.add_argument("--notebook-dir", type=Path, default=NOTEBOOK_DIR_DEFAULT)
    ap.add_argument("--model-schema", type=Path, default=MODEL_SCHEMA_DEFAULT)
    ap.add_argument("--strict", action="store_true")
    args = ap.parse_args(argv)

    findings: list[Finding] = []
    model_tables = load_model_tables(args.model_schema, findings)
    stats = audit_report(args.report_dir, model_tables, findings)
    if args.notebook_dir.exists():
        audit_notebook(args.notebook_dir, findings)

    errors = [f for f in findings if f.level == "ERROR"]
    warnings = [f for f in findings if f.level == "WARNING"]
    for f in findings:
        print(f.format())
    print(
        f"PBIR_VALIDATOR: pages={stats['pages']} visuals={stats['visuals']} refs={stats['refs']} errors={len(errors)} warnings={len(warnings)}"  # noqa: E501
    )
    return 1 if (errors or (args.strict and warnings)) else 0


if __name__ == "__main__":
    sys.exit(main())
