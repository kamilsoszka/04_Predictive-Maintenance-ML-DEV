from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _load_module(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader, f"Nie można utworzyć spec dla {path}"
    mod = importlib.util.module_from_spec(spec)
    # Kluczowe dla @dataclass + from __future__ import annotations (Python 3.12+)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_no_forbidden_local_artifacts():
    forbidden = []
    for pat in ("*.pbix", "cache.abf", "localSettings.json"):
        forbidden.extend(ROOT.rglob(pat))
    assert not forbidden, f"Pliki zakazane w repo: {forbidden}"


def test_definition_pbism_version_ge_4():
    pbism = ROOT / "Predictive Maintenance Analytics.SemanticModel" / "definition.pbism"
    assert pbism.exists(), "Brak definition.pbism"
    data = json.loads(pbism.read_text(encoding="utf-8-sig"))
    assert float(str(data.get("version", "0"))) >= 4.0


def test_tmdl_validator_clean():
    mod_path = ROOT / "src" / "pm_analytics" / "tmdl_validator.py"
    assert mod_path.exists(), "Brak src/pm_analytics/tmdl_validator.py"
    mod = _load_module(mod_path, "pm_analytics_tmdl_validator")
    findings, summary = mod.validate(ROOT / "Predictive Maintenance Analytics.SemanticModel")
    errors = [f.format() for f in findings if f.level == "ERROR"]
    assert not errors, "Błędy TMDL:\n" + "\n".join(errors)
    assert len(summary.tables) == 5
    assert len(summary.relationships) == 6


def test_pbir_and_designer_validator_clean():
    mod_path = ROOT / "src" / "pm_analytics" / "pbir_validator.py"
    assert mod_path.exists(), "Brak src/pm_analytics/pbir_validator.py"
    mod = _load_module(mod_path, "pm_analytics_pbir_validator")
    findings = []
    model_tables = mod.load_model_tables(ROOT / "tmp" / "model_schema.json", findings)
    stats = mod.audit_report(
        ROOT / "Predictive Maintenance Dashboard.Report",
        model_tables,
        findings,
    )
    errors = [f.format() for f in findings if f.level == "ERROR"]
    assert not errors, "Błędy PBIR/Designer:\n" + "\n".join(errors)
    assert stats["pages"] >= 1
    assert stats["visuals"] >= 1


def test_pbip_validator_zero_issues():
    mod = _load_module(
        ROOT / "src" / "pm_analytics" / "pbip_validator.py", "pm_analytics_pbip_validator"
    )
    audit_pbip_directory = mod.audit_pbip_directory

    assert not (ROOT / "PredictiveMaintenanceReport_Designer.Notebook").exists()
    issues = audit_pbip_directory(ROOT)
    assert issues == [], f"PBIP/TMDL contract errors: {issues}"
