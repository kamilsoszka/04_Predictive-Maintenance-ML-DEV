# Security Policy

## Supported Scope

This repository (`04_Predictive-Maintenance-ML-DEV`) contains synthetic industrial telemetry data,
Microsoft Fabric PySpark notebooks, a Semantic Model (TMDL), a Power BI Report (PBIR), and
supporting Python validation modules (`src/pm_analytics`).

No production credentials, customer PII, or live industrial telemetry are stored in this repository.

## Secret Management & Hardening Rules

- All workspace secrets, API tokens, and personal access tokens are strictly excluded from code,
  notebooks, commit history, and CI logs.
- Interactive credential prompts (`getpass`, `input`) are prohibited inside Fabric notebooks.
- Automated repository hygiene and secret-pattern checks run on every push and pull request
  via GitHub Actions (`.github/workflows/ci.yml`).

## Reporting a Vulnerability

If you discover a potential security issue, exposed secret, or unsafe configuration:

1. Do **not** open a public issue with sensitive details.
2. Contact the repository maintainer privately via GitHub Security Advisories
   (`Security` -> `Advisories` -> `Report a vulnerability`).
3. Include a clear description, affected file path, and steps to reproduce.

Reports are reviewed promptly, and verified issues are remediated before releasing the next tag.
