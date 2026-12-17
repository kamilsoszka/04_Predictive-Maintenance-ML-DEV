# Predictive Maintenance ML & BI — Microsoft Fabric, LightGBM & Power BI

[![CI - Quality, Tests & Security](https://github.com/kamilsoszka/04_Predictive-Maintenance-ML-DEV/actions/workflows/ci.yml/badge.svg)](https://github.com/kamilsoszka/04_Predictive-Maintenance-ML-DEV/actions/workflows/ci.yml)
[![Governance - TMDL, PBIR & Hygiene](https://github.com/kamilsoszka/04_Predictive-Maintenance-ML-DEV/actions/workflows/governance-validation.yml/badge.svg)](https://github.com/kamilsoszka/04_Predictive-Maintenance-ML-DEV/actions/workflows/governance-validation.yml)
![Python 3.11](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-Direct%20Lake%20%7C%20PBIR-118DFF)

Portfolio project on deterministic synthetic data, designed to show how reliability engineers and maintenance planners can prioritize daily inspections across a 100-machine fleet over a 7-day failure horizon. The Power BI dashboard separates urgent operational dispatch alerts from multi-tier risk segmentation and 30-day maintenance cost, backed by a Microsoft Fabric Lakehouse, MLflow champion governance, and automated TMDL/PBIR contract checks.

![Social Preview](docs/images/social_preview.png)

## Architecture

```mermaid
flowchart LR
    B["Bronze Delta<br/>1.73M telemetry • 100 machines"] --> S["Silver Delta + DQ Gate<br/>Quarantine & silver_dq_metrics"]
    S --> G1["Gold Daily Features<br/>17,900 rows • 7d horizon"]
    G1 --> ML["LightGBM + MLflow<br/>Chronological split • v8 Champion"]
    ML --> G2["Gold 28d Scoring History<br/>2,800 rows • 100 assets x 28d"]
    G2 --> G3["Gold Snapshot & Dims<br/>gold_dim_machine • gold_dim_date"]
    G3 --> SM["Direct Lake Semantic Model<br/>TMDL Star Schema"]
    SM --> BI["Power BI Report (PBIR)<br/>Desktop + Mobile • Fluent2"]
```

## Verified Results (`2026-11-05` Snapshot)

| Layer / Artifact | Metric | Verified Value |
| :--- | :--- | :--- |
| **Silver DQ (`01`)** | Telemetry / Quarantine | `1,728,000` valid / `0` quarantined (`4/4 dq_passed`) |
| **Gold Features (`02`)** | `gold_machine_features_daily` | `17,900` rows (`2026-05-11` .. `2026-11-05`, `100` assets) |
| **Training (`03`, `v8`)** | Train / Val / Test ROC-AUC | `0.9416` / `0.8498` / `0.7832` (`train - val gap = 0.0918`) |
| **Validation (`03`)** | PR-AUC / F1 / Prec / Recall | `0.6996` (`~11.4x` vs `6.12%` base) / `0.7619` / `0.8667` / `0.6797` |
| **Test Set (`03`, 2,700 rows)** | PR-AUC / F1 / Prec / Recall | `0.6358` (`~10.2x` vs `6.22%` base) / `0.6899` / `0.8319` / `0.5893` |
| **Test Confusion Matrix** | `TP / FP / FN / TN` (`thr = 0.6374`) | `99 / 20 / 69 / 2,512` (`119` alerts over `27` test days) |
| **Batch Scoring (`04`)** | `gold_failure_predictions_history` | `2,800` rows (`121` alerts, `4.32%` alert rate over 28d) |
| **Current Snapshot (`05`)** | `gold_maintenance_risk_current` | `100` assets • `6` alerts (`6.00%`) • `6 Crit / 3 High / 47 Med / 44 Low` |

## Modeling & Engineering Highlights

- **PR-AUC Context:** At a `6.22%` test failure rate (`168 / 2,700`), a random baseline scores `0.0622` PR-AUC; the LightGBM champion achieves `0.6358` (`~10.2x` lift).
- **Generalization & Next Steps:** Regularization keeps the train–validation gap at `0.0918` (`0.9416 -> 0.8498`), while the further drop to `0.7832` on test likely reflects finite 100-asset sample variance and temporal drift in the final labeled window. Planned improvements: walk-forward cross-validation and probability calibration.
- **Threshold & Cost Trade-off:** `03` maximizes validation `F1` above a `precision >= 0.25` floor, selecting `0.6374` (`83.19%` precision, `58.93%` recall; `20 FP` vs `69 FN`). Production tuning should replace `max F1` with an expected-cost objective (`C_FN * FN + C_FP * FP` or `F2`) aligned with downtime vs. inspection cost.
- **Backtest Scope:** The 28-day history (`2026-10-09` .. `2026-11-05`, `2,800` rows) overlaps the last 21 of the 27 test days (`2026-10-09` .. `2026-10-29`), plus 7 unlabeled inference days (`2026-10-30` .. `2026-11-05`); it validates production scoring grain rather than serving as an independent holdout.
- **Leakage & DQ Guards:** Failure generation is capped at `REFERENCE_DATE`, training excludes the right-censored 7-day label horizon, unserviced machines preserve `NULL` recency, and MLflow enforces a single active `champion`.

## Semantic Model (TMDL) & Power BI Report (PBIR)

- **Direct Lake Star Schema:** 5 tables (`gold_dim_machine`, `gold_dim_date` with `dataCategory: Time`, `gold_machine_features_daily`, `gold_failure_predictions_history`, `gold_maintenance_risk_current`), Auto Date/Time disabled, and `summarizeBy: none` on fact columns.
- **Code-Defined PBIR:** Fluent2 light theme, dynamic model context banner, `PageNavigation` buttons, semantic risk bar ordering/colors, explicit DAX measures (`ISINSCOPE`/`HASONEVALUE` global fleet rank), zero implicit aggregations, and `mobile.json` layouts.

| Fleet Risk Overview | 28-Day Backtest & Alerts |
| :---: | :---: |
| ![Fleet Risk](docs/images/Predictive%20Maintenance%20Dashboard.png) | ![Backtest](docs/images/28-Day%20Backtest%20%26%20Alerts.png) |

## Repository Structure

```text
├── .github/workflows/                       # CI (ci.yml) & strict PBIP/TMDL gates (governance-validation.yml)
├── 00_generate_demo_data_fabric.Notebook/   # Synthetic telemetry & failure generation
├── 01_silver_transformation_fabric.Notebook/# Silver DQ gates, quarantine & silver_dq_metrics
├── 02_feature_engineering_fabric.Notebook/  # Rolling features & NULL-safe maintenance recency
├── 03_model_training_fabric.MLExperiment/   # Tracked Fabric MLflow experiment
├── 03_model_training_fabric.Notebook/       # Chronological LightGBM & MLflow champion lifecycle
├── 04_batch_scoring_fabric.Notebook/        # Champion scoring & 2,800-row 28d backtest
├── 05_reporting_layer_fabric.Notebook/      # Current snapshot & Gold dimension tables
├── docs/images/                             # Dashboard screenshots & 1280x640 social preview
├── lh_predictive_maintenance.Lakehouse/     # Fabric Lakehouse item definition
├── pl_predictive_maintenance_e2e.DataPipeline/
├── predictive_maintenance_lightgbm.MLModel/ # Registered Fabric MLflow model item
├── Predictive Maintenance Analytics.SemanticModel/
├── Predictive Maintenance Dashboard.Report/
├── src/pm_analytics/                        # Domain rules, Spark transforms & TMDL/PBIR validators
├── tests/                                   # 34 unit, Chispa PySpark & repo hygiene tests
├── LICENSE
├── pyproject.toml
└── SECURITY.md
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

## License

See [LICENSE](LICENSE) for details.
