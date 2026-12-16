"""Repository hygiene, notebook contract, banned artifact, and secret-pattern tests."""

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

IGNORED_DIRS = {".git", ".venv", "__pycache__", ".pytest_cache", ".ruff_cache", "tmp"}

TEXT_EXTENSIONS = {
    ".py",
    ".yml",
    ".yaml",
    ".toml",
    ".md",
    ".tmdl",
    ".json",
    ".pbir",
    ".pbip",
}

SECRET_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("GitHub Classic PAT", re.compile("ghp" + "_" + r"[A-Za-z0-9]{20,}")),
    ("GitHub Fine-grained PAT", re.compile("github" + "_pat_" + r"[A-Za-z0-9_]{20,}")),
    ("GitLab PAT", re.compile("glpat" + "-" + r"[A-Za-z0-9\-_]{20,}")),
    ("AWS Access Key", re.compile("AKIA" + r"[0-9A-Z]{16}")),
    ("Private Key Header", re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----")),
    ("Bearer Token", re.compile(r"Bearer\s+[A-Za-z0-9\-_.]{25,}")),
)

BANNED_NOTEBOOK_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("Interactive getpass", re.compile(r"\bgetpass\s*\(")),
    ("Interactive input", re.compile(r"(?<![.\w])input\s*\(")),
)


def _iter_repo_text_files() -> list[Path]:
    files: list[Path] = []
    for path in REPO_ROOT.rglob("*"):
        if not path.is_file():
            continue
        if any(part in IGNORED_DIRS for part in path.parts):
            continue
        if path.suffix.lower() in TEXT_EXTENSIONS:
            files.append(path)
    return files


def test_banned_legacy_artifacts_removed() -> None:
    assert not (REPO_ROOT / "Notebook_1.Notebook").exists()
    assert not (REPO_ROOT / "tests" / ".github").exists()
    assert not (REPO_ROOT / "tests" / "test_feature_logic.py").exists()
    assert (REPO_ROOT / ".github" / "workflows" / "ci.yml").is_file()
    assert (REPO_ROOT / ".gitignore").is_file()
    assert (REPO_ROOT / "SECURITY.md").is_file()
    assert (REPO_ROOT / "pyproject.toml").is_file()


def test_no_secret_patterns_or_interactive_prompts() -> None:
    findings: list[str] = []
    for path in _iter_repo_text_files():
        rel_path = path.relative_to(REPO_ROOT)
        content = path.read_text(encoding="utf-8", errors="ignore")

        for label, pattern in SECRET_PATTERNS:
            if pattern.search(content):
                findings.append(f"{rel_path}: potential secret ({label})")

        if any(part.endswith(".Notebook") for part in path.parts) and path.suffix == ".py":
            for label, pattern in BANNED_NOTEBOOK_PATTERNS:
                if pattern.search(content):
                    findings.append(f"{rel_path}: forbidden interactive call ({label})")

    assert findings == []


def test_fabric_notebooks_honor_domain_contracts() -> None:
    nb02 = (REPO_ROOT / "02_feature_engineering_fabric.Notebook" / "notebook-content.py").read_text(
        encoding="utf-8"
    )
    assert 'F.lit(None).cast("int")' in nb02
    assert ".fillna(0)" not in nb02

    nb03 = (REPO_ROOT / "03_model_training_fabric.Notebook" / "notebook-content.py").read_text(
        encoding="utf-8"
    )
    assert "import numpy" not in nb03
    assert "ARCHIVED_STATUS" in nb03
    assert "labeled_cutoff_date" in nb03

    nb04 = (REPO_ROOT / "04_batch_scoring_fabric.Notebook" / "notebook-content.py").read_text(
        encoding="utf-8"
    )
    assert "bins=[-np.inf, 0.25, 0.50, 0.75, np.inf]" in nb04
    assert "target.delete(" in nb04
    assert nb04.count("REFERENCE_DATE =") == 1

    nb05 = (REPO_ROOT / "05_reporting_layer_fabric.Notebook" / "notebook-content.py").read_text(
        encoding="utf-8"
    )
    assert nb05.count("from pyspark.sql import functions as F") == 1
