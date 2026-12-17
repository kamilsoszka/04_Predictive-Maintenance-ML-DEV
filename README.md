# Predictive Maintenance ML & BI — Microsoft Fabric Lakehouse, LightGBM & Power BI

[![CI - Quality, Tests & Security](https://github.com/kamilsoszka/04_Predictive-Maintenance-ML-DEV/actions/workflows/ci.yml/badge.svg)](https://github.com/kamilsoszka/04_Predictive-Maintenance-ML-DEV/actions/workflows/ci.yml)
[![Governance - TMDL, PBIR & Hygiene](https://github.com/kamilsoszka/04_Predictive-Maintenance-ML-DEV/actions/workflows/governance-validation.yml/badge.svg)](https://github.com/kamilsoszka/04_Predictive-Maintenance-ML-DEV/actions/workflows/governance-validation.yml)
![Python 3.11](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-Delta%20Lake-E25A1C?logo=apachespark&logoColor=white)
![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-Direct%20Lake%20%7C%20PBIR-118DFF)

An end-to-end **Predictive Maintenance** platform built on **Microsoft Fabric** using **PySpark Medallion Delta tables**, **LightGBM + MLflow champion lifecycle governance**, a **Direct Lake Star Schema Semantic Model (TMDL)**, and a **100% code-defined Power BI Report (PBIR)** — backed by **Ruff**, **Pytest + Chispa**, and strict **TMDL/PBIR contract validators** in GitHub Actions.

![Social Preview](docs/images/social_preview.png)

## Architecture

```mermaid
flowchart LR
    B["Bronze Delta<br/>1.73M telemetry • 100 machines"] --> S["Silver Delta + DQ Gate<br/>Quarantine & silver_dq_metrics"]
    S --> G1["Gold Daily Features<br/>17,900 rows • 7d horizon"]
    G1 --> ML["LightGBM + MLflow<br/>Chronological split • v8 Champion"]
    ML --> G2["Gold 28d Scoring History<br/>2,800 rows • 100 assets x 28d"]
    G2 --> G3["Gold Current Snapshot & Dims<br/>gold_dim_machine • gold_dim_date"]
    G3 --> SM["Direct Lake Semantic Model<br/>TMDL Star Schema"]
    SM --> BI["Power BI Report (PBIR)<br/>Desktop + Mobile • Fluent2"]
```

## Verified Pipeline & Model Results (`2026-11-05` Snapshot)

| Layer / Artifact | Verified Metric | Value |
| :--- | :--- | :--- |
| **Silver DQ Gate (`01`)** | `silver_machine_telemetry` / `silver_quarantine_telemetry` | `1,728,000` valid / `0` quarantined (`4/4 dq_passed`) |
| **Gold Features (`02`)** | `gold_machine_features_daily` | `17,900` rows (`2026-05-11` .. `2026-11-05`, `100` machines) |
| **Training (`03`, MLflow `v8`)** | Train / Validation / Test ROC-AUC | `0.9416` / `0.8498` / `0.7832` (`train - val gap = 0.0918`) |
| **Validation (`03`, 2,500 rows)** | PR-AUC / F1 / Precision / Recall | `0.6996` (`~11.4x` vs `6.12%` pos. rate) / `0.7619` / `0.8667` / `0.6797` |
| **Test Set (`03`, 2,700 rows)** | PR-AUC / F1 / Precision / Recall | `0.6358` (`~10.2x` vs `6.22%` pos. rate) / `0.6899` / `0.8319` / `0.5893` |
| **Test Confusion Matrix** | `TP` / `FP` / `FN` / `TN` (`threshold = 0.6374`) | `99` / `20` / `69` / `2,512` (`119` alerts across `27` test days) |
| **Batch Scoring (`04`)** | `gold_failure_predictions_history` (28d) | `2,800` rows (`121` alerts, `4.32%` alert rate) |
| **Current Snapshot (`05`)** | `gold_maintenance_risk_current` (`2026-11-05`) | `100` machines • `6` active alerts (`6.00%`) • `9` High+Critical |
| **Risk Distribution (`05`)** | Critical / High / Medium / Low | `6` / `3` / `47` / `44` |

## Modeling Methodology, Evaluation Caveats & Next Improvements

- **PR-AUC Baseline Context:** On the untouched chronological test split (`168` failures out of `2,700` machine-days, `6.22%` base rate), a random classifier scores **`0.0622` PR-AUC** — the regularized LightGBM champion reaches **`0.6358` (~10.2× lift)**.
- **Generalization & Temporal Drift (`0.9416` -> `0.8498` -> `0.7832`):** Stronger L1/L2 regularization (`reg_alpha=1.0`, `reg_lambda=5.0`, `num_leaves=8`, `min_child_samples=150`) keeps the train–validation gap controlled (`0.0918`), while the remaining validation-to-test drop reflects finite 100-asset sample variance and temporal drift in the final 27-day labeled window. Planned next steps: expanding walk-forward cross-validation and isotonic/Platt probability calibration.
- **Threshold Policy & Cost Trade-off:** `03` optimizes validation `F1` subject to a floor guardrail (`precision >= 0.25`), selecting `threshold = 0.6374` (`83.19%` test precision, `58.93%` recall; `20 FP` vs `69 FN`). Because `max F1` dominates far above the `0.25` floor, production deployment should replace `max F1` with an explicit cost-weighted objective (`C_FN * FN + C_FP * FP` or `F2`) calibrated to unplanned downtime vs. inspection cost and maintenance crew capacity.
- **28-Day Backtest Scope (Not an Independent Holdout):** `gold_failure_predictions_history` (`2026-10-09` .. `2026-11-05`, `2,800` rows, `121` alerts) overlaps the chronological test window (`119` alerts up to `labeled_cutoff_date`) plus the final 7 unlabeled inference days (including `6` active alerts on `2026-11-05`). It verifies production batch-scoring grain and idempotency rather than acting as a separate out-of-sample evaluation.

## Engineering Hardening & Data Integrity

- **Zero Future / Label Leakage:** `00_generate_demo_data_fabric` caps failure events at `REFERENCE_DATE`; `03_model_training_fabric` trims the final 7-day right-censored window (`labeled_cutoff_date`) before chronological splits.
- **Explicit Missing Maintenance Semantics:** `02_feature_engineering_fabric` preserves `NULL` in `days_since_last_maintenance` when `has_maintenance_history == 0` instead of masking unserviced assets as `0`.
- **Silver DQ & Quarantine:** `01_silver_transformation_fabric` routes invalid records to `silver_quarantine_telemetry` and logs pass/fail ratios to `silver_dq_metrics`.
- **Single-Champion MLflow Governance:** `03` atomically demotes all prior versions to `archived` and asserts `champions == [new_version]`; `04` refuses to score if more or fewer than one `champion` exists.

## Semantic Model (TMDL) & Power BI Report (PBIR)

- **Direct Lake Star Schema:** 5 tables (`gold_dim_machine`, `gold_dim_date` with `dataCategory: Time`, `gold_machine_features_daily`, `gold_failure_predictions_history`, `gold_maintenance_risk_current`), `__PBI_TimeIntelligenceEnabled = 0`, and `summarizeBy: none` on fact columns.
- **Explicit DAX Contracts:** All KPIs use formatted explicit measures; `Machine Risk Rank` uses `ISINSCOPE` + `HASONEVALUE` guards and `REMOVEFILTERS` for a fleet-wide `1..100` rank with blank Total rows.
- **100% Code-Defined PBIR:** `Fluent2-CY26SU11` light executive theme, dynamic `Snapshot Context Banner`, `PageNavigation` action buttons, semantic risk bar colors (`CRITICAL` `#C62828`, `HIGH` `#EF6C00`, `MEDIUM` `#F9A825`, `LOW` `#2E7D32`), zero implicit aggregations, zero orphaned filters, and dedicated `mobile.json` layouts on all visuals.

| Fleet Risk Overview | 28-Day Backtest & Alerts |
| :---: | :---: |
| ![Fleet Risk](docs/images/Predictive%20Maintenance%20Dashboard.png) | ![Backtest](docs/images/28-Day%20Backtest%20%26%20Alerts.png) |

## Repository Structure

```text
├── .github/workflows/
│   ├── ci.yml                               # Ruff, Pytest (unit + Chispa + PBIP/TMDL)
│   └── governance-validation.yml            # Strict TMDL/PBIR schema & hygiene gates
├── 00_generate_demo_data_fabric.Notebook/   # Synthetic telemetry & failure generation
├── 01_silver_transformation_fabric.Notebook/# DQ gates, quarantine & silver_dq_metrics
├── 02_feature_engineering_fabric.Notebook/  # Rolling 7d/1d features & NULL-safe recency
├── 03_model_training_fabric.Notebook/       # Chronological LightGBM & MLflow lifecycle
├── 04_batch_scoring_fabric.Notebook/        # Champion scoring & 2,800-row 28d backtest
├── 05_reporting_layer_fabric.Notebook/      # Current risk snapshot & Gold dimensions
├── pl_predictive_maintenance_e2e.DataPipeline/
├── Predictive Maintenance Analytics.SemanticModel/
├── Predictive Maintenance Dashboard.Report/
├── src/pm_analytics/                        # domain.py, spark_transforms.py, pbip/tmdl/pbir validators
└── tests/                                   # 34 unit, Chispa Spark, and repo hygiene tests
```

## Quickstart (Local CI & Verification)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev,spark]"
ruff check src tests && ruff format --check src tests
python src/pm_analytics/tmdl_validator.py --strict
python src/pm_analytics/pbir_validator.py --strict
pytest -v
```
