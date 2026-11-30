# Microsoft Fabric Predictive Maintenance Platform

An end-to-end predictive maintenance platform built with **Microsoft Fabric Lakehouse**, **PySpark**, **Delta Lake**, **LightGBM**, **MLflow**, **Direct Lake Star Schema Semantic Model**, **Power BI**, **Programmatic PBIR (`PredictiveMaintenanceReport_Designer`)**, **DAX**, **Fabric Data Pipelines**, **GitHub Actions CI**, and **native GitHub integration**.

The platform forecasts 7-day machine failure risk from 15-minute industrial telemetry using deterministic Medallion processing, leakage-aware daily feature engineering, chronological model evaluation, version-bound decision thresholds, 28-day idempotent batch backtesting, star-schema Direct Lake modeling, and automated 2-page PBIR deployment via the Microsoft Fabric REST API.

![Predictive Maintenance Dashboard](docs/images/Predictive%20Maintenance%20Dashboard.png)

![28-Day Backtest & Alerts](docs/images/28-Day%20Backtest%20&%20Alerts.png)

> [!NOTE]
> This project uses deterministic synthetic telemetry with controlled failure-degradation profiles to demonstrate end-to-end ML and BI engineering in Microsoft Fabric. Model metrics reflect controlled benchmark behavior rather than production industrial equipment.

---

## Business objective

Estimate 7-day machine failure probability and support maintenance teams with:

- fleet-wide health monitoring (`100` machines, 180 days of 15-minute telemetry)
- probability-based risk ranking and inspection prioritization (`Machine Risk Rank`)
- clear separation between continuous probability, operational risk bands, and strict binary model alerts
- historical 28-day alert backtesting (`gold_failure_predictions_history`) alongside 30-day maintenance cost visibility

---

## Architecture overview

```mermaid
flowchart LR
    A[Deterministic Telemetry<br/>1.728M Bronze Rows] --> B[Silver Validation<br/>Range, Uniqueness & Orphan Checks]
    B --> C[Gold Daily Features<br/>17,900 Machine-Days]
    C --> D[Chronological Split<br/>70% Train / 15% Val / 15% Test]
    D --> E[LightGBM + scikit-learn<br/>MLflow Tracking & Registry]
    E --> F[Champion Version<br/>deployment_status = champion<br/>threshold = 0.7203]
    F --> G[Idempotent Batch Backtest<br/>gold_failure_predictions_history]
    G --> H[Reporting Star Schema<br/>gold_maintenance_risk_current<br/>gold_dim_machine & gold_dim_date]
    H --> I[Direct Lake Semantic Model<br/>1:* Single Relationships & DAX]
    I --> J[2-Page Power BI Dashboard<br/>PBIR + REST API Automation]
```

End-to-end execution is orchestrated by `pl_predictive_maintenance_e2e` (`00` → `05` notebooks + Semantic Model refresh), while `.github/workflows/ci.yml` runs automated unit tests (`tests/test_feature_logic.py`) on push and pull requests.

---

## Fabric workspace items

| Fabric item | Type | Purpose |
|---|---|---|
| `pl_predictive_maintenance_e2e` | Data Pipeline | Orchestrates notebooks `00`–`05` and refreshes the Direct Lake semantic model |
| `00_generate_demo_data_fabric` | Notebook | Generates deterministic synthetic Bronze data (fixed reference `2026-11-06 14:00:00 UTC`) |
| `01_silver_transformation_fabric` | Notebook | Standardizes types, validates sensor ranges, and enforces uniqueness/orphan rules |
| `02_feature_engineering_fabric` | Notebook | Builds leakage-aware daily Gold features (`gold_machine_features_daily`) |
| `03_model_training_fabric` | Notebook | Runs chronological split, trains LightGBM, tunes threshold, and tags `champion` |
| `03_model_training_fabric` | ML Experiment | Tracks training, validation, and test metrics in MLflow |
| `04_batch_scoring_fabric` | Notebook | Loads `champion` model + threshold (`0.7203`) and writes 28-day idempotent backtest (`gold_failure_predictions_history`) |
| `05_reporting_layer_fabric` | Notebook | Builds `gold_maintenance_risk_current` snapshot and star-schema dimensions (`gold_dim_machine`, `gold_dim_date`) |
| `PredictiveMaintenanceReport_Designer` | Notebook | Inspects, validates, modifies, and deploys PBIR definitions via Fabric REST API |
| `lh_predictive_maintenance` | Lakehouse | Stores Bronze, Silver, Gold, prediction history, dimensions, and current snapshot tables |
| `predictive_maintenance_lightgbm` | ML Model | Stores versioned LightGBM pipelines and deployment tags |
| `Predictive Maintenance Analytics` | Semantic Model | Direct Lake Star Schema (`1:*`, `Single`) with current, backtest 28d, cost 30d, and ranking DAX measures |
| `Predictive Maintenance Dashboard` | Report (PBIR) | 2-page Power BI report: operational risk snapshot & 28-day backtest alert monitoring |

---

## Data pipeline & Medallion layers

### 1. Bronze & Silver (`1,728,000` telemetry rows)

- **Deterministic generation:** Fixed reference timestamp (`2026-11-06 14:00:00 UTC`) guarantees reproducible identifiers and date windows.
- **Silver quality gates:** Enforces schema casting, future-date checks, duplicate rejection on `telemetry_id` and `(machine_id, telemetry_timestamp)`, orphan checks, and physical sensor bounds.

| Layer tables | Rows |
|---|---:|
| `bronze_machine_master` / `silver_machine_master` | 100 |
| `bronze_failure_events` / `silver_failure_events` | 150 |
| `bronze_maintenance_events` / `silver_maintenance_events` | 300 |
| `bronze_machine_telemetry` / `silver_machine_telemetry` | 1,728,000 |

### 2. Gold feature engineering (`gold_machine_features_daily`)

Produces one record per machine and complete day (incomplete days are explicitly excluded). Features include daily sensor aggregations, 1-day deltas, 7-day rolling averages, 30-day maintenance count/duration/cost, `days_since_last_maintenance`, machine metadata, and the 7-day forward failure target.

| Metric | Value |
|---|---:|
| Machine-day rows | 17,900 |
| Machines | 100 |
| Positive target rows | 1,044 (`5.83%`) |

Leakage verification confirms that failure IDs, failure dates, helper degradation signals, and future-event columns are excluded from model inputs.

---

## Model training, threshold policy & evaluation

`03_model_training_fabric` applies a **chronological 70% / 15% / 15% split** across feature dates to prevent temporal leakage across neighboring machine-days.

- **Pipeline:** `ColumnTransformer` (median numeric imputation + `OneHotEncoder(handle_unknown="ignore")`) + `LGBMClassifier(class_weight="balanced")`
- **Threshold policy:** Maximize validation F1 subject to `precision >= 0.25`
- **Model governance:** Promotion uses MLflow model-version tags (`deployment_status = champion` and `decision_threshold = 0.7203`)

### Chronological evaluation results (`lightgbm_champion`)

| Metric | Validation set | Test set |
|---|---:|---:|
| PR AUC | 0.5842 | 0.6075 |
| ROC AUC | 0.7626 | 0.7633 |
| Precision | 83.51% | 86.90% |
| Recall | 52.60% | 54.89% |
| F1 score | 0.6454 | 0.6728 |
| Confusion matrix (`TP / FP / TN / FN`) | `81 / 16 / 2,430 / 73` | `73 / 11 / 2,656 / 60` |

- **Train ROC AUC:** `0.9774` (**Train–Validation gap:** `0.2148`)
- **Selected decision threshold:** `0.7203`

---

## Batch scoring, 28-day backtest & reporting contract

`04_batch_scoring_fabric` (`REFERENCE_DATE = "2026-11-06"`, `BACKTEST_DAYS = 28`) loads the `champion` model version, verifies feature schema and freshness, scores the 28-day backtest window across all `100` machines, and merges outputs idempotently into `gold_failure_predictions_history` (keyed by `machine_id`, `feature_date`, `model_version`, `decision_threshold`).

`05_reporting_layer_fabric` selects the deterministic latest snapshot per machine (`feature_date DESC, prediction_timestamp_utc DESC`) into `gold_maintenance_risk_current` and builds star-schema dimensions `gold_dim_machine` (`100` rows) and `gold_dim_date` (`179` rows), strictly separating:

- **`failure_probability`** — continuous 7-day failure probability
- **`risk_level`** — operational inspection band (`LOW < 20%`, `MEDIUM 20–40%`, `HIGH 40–70%`, `CRITICAL >= 70%`)
- **`model_alert`** — binary flag governed by the version-bound `decision_threshold` (`0.7203`)

### Current validated snapshot (`gold_maintenance_risk_current`)

| Metric | Result |
|---|---:|
| Machines monitored | 100 |
| Active model alerts (`probability >= 0.7203`) | 0 (`0.00%`) |
| Average failure probability | 26.05% |
| `LOW` / `MEDIUM` / `HIGH` / `CRITICAL` | `33 / 57 / 10 / 0` |
| Total 30-day fleet maintenance cost | `115,012.00` |

> Zero active alerts on the single latest day is an expected outcome under the strict `0.7203` precision-calibrated threshold when the highest current machine probabilities fall within the `HIGH` band (`40%–70%`) rather than `CRITICAL` (`>= 70%`).

### 28-Day Backtest results (`gold_failure_predictions_history`)

| Metric | Result |
|---|---:|
| Scored machine-day records | 3,100 |
| Alerts triggered (`probability >= 0.7203`) | 84 (`2.71%`) |
| Distinct machines flagged | 16 |
| Average failure probability (28d) | 28.41% |

---

## Semantic model (Star Schema) & DAX measures

`Predictive Maintenance Analytics.SemanticModel` uses Direct Lake with a governed **Star Schema** (`1:*`, `Single` cross-filtering):

- **Dimensions:** `gold_dim_machine` (`100` machines), `gold_dim_date` (`179` dates)
- **Facts:** `gold_maintenance_risk_current`, `gold_failure_predictions_history`, `gold_machine_features_daily`, `gold_failure_predictions`

Core governed DAX measures:

```DAX
-- Current snapshot & ranking
Total Machines Current =
DISTINCTCOUNT(gold_maintenance_risk_current[machine_id])

Model Alert Rate =
DIVIDE(SUM(gold_maintenance_risk_current[model_alert]), [Total Machines Current], 0)

Avg Failure Probability Current =
AVERAGE(gold_maintenance_risk_current[failure_probability])

Total Maintenance Cost 30d =
SUM(gold_maintenance_risk_current[maintenance_cost_30d])

Machine Risk Rank =
IF(
    NOT ISBLANK(MAX(gold_maintenance_risk_current[failure_probability])),
    RANKX(
        ALLSELECTED(gold_dim_machine[machine_id]),
        CALCULATE(MAX(gold_maintenance_risk_current[failure_probability])),
        ,
        DESC,
        DENSE
    )
)

-- 28-day backtest
History Scored Records 28d =
COUNTROWS(gold_failure_predictions_history)

History Alerts 28d =
SUM(gold_failure_predictions_history[model_alert])

History Alert Rate 28d =
DIVIDE([History Alerts 28d], [History Scored Records 28d], 0)

History Machines With Alerts 28d =
CALCULATE(
    DISTINCTCOUNT(gold_failure_predictions_history[machine_id]),
    gold_failure_predictions_history[model_alert] = 1
)
```

---

## Power BI dashboard & PBIR automation

`Predictive Maintenance Dashboard.Report` is managed programmatically via the Microsoft Fabric REST API (`getDefinition` → decode InlineBase64 PBIR JSON → validate visual IDs, fields, filters, and coordinates → `updateDefinition`):

- **Page 1 — `Predictive Maintenance Dashboard`:**
  - **KPIs:** `Machines Monitored`, `Active Alerts`, `High-Risk Machines`, `Alert Rate`, `Average Failure Risk`
  - **Star-schema slicers:** `Location`, `Machine Type` (`gold_dim_machine`)
  - **Visuals:** `Machine Risk Details` table and `Machines by Risk Level` horizontal bar chart
- **Page 2 — `28-Day Backtest & Alerts`:**
  - **KPIs:** `Scored Records (28d)`, `Alerts Triggered (28d)`, `Machines Flagged (28d)`, `Backtest Alert Rate (28d)`, `Avg Failure Risk (28d)`
  - **Visuals:** `Daily Model Alerts (28-Day Backtest)` column chart (`gold_dim_date`) and `28-Day Alerts, 30d Maint Cost & Risk Rank` table

---

## Repository structure

```text
04_Predictive-Maintenance-ML-DEV/
├── .github/workflows/ci.yml
├── tests/test_feature_logic.py
├── 00_generate_demo_data_fabric.Notebook/
├── 01_silver_transformation_fabric.Notebook/
├── 02_feature_engineering_fabric.Notebook/
├── 03_model_training_fabric.Notebook/
├── 03_model_training_fabric.MLExperiment/
├── 04_batch_scoring_fabric.Notebook/
├── 05_reporting_layer_fabric.Notebook/
├── PredictiveMaintenanceReport_Designer.Notebook/
├── lh_predictive_maintenance.Lakehouse/
├── predictive_maintenance_lightgbm.MLModel/
├── Predictive Maintenance Analytics.SemanticModel/
├── Predictive Maintenance Dashboard.Report/
├── pl_predictive_maintenance_e2e.DataPipeline/
├── docs/
│   └── images/
│       ├── Predictive Maintenance Dashboard.png
│       └── 28-Day Backtest & Alerts.png
├── LICENSE
└── README.md
```

---

## Limitations

- Synthetic telemetry with injected degradation signals is used for demonstration and reproducibility; performance does not represent real industrial machinery.
- The current scoring snapshot represents a single latest complete feature date (`100` machines); under the strict `0.7203` threshold, high-risk machines (`10`) fall below the binary alert cutoff on the latest day while `84` alerts appear across the 28-day backtest window.

## License

This project is licensed under the [MIT License](LICENSE).
