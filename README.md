# Microsoft Fabric Predictive Maintenance Platform

An end-to-end predictive maintenance platform built with **Microsoft Fabric Lakehouse**, **PySpark**, **Delta Lake**, **LightGBM**, **MLflow**, **Direct Lake Semantic Model**, **Power BI**, **Programmatic PBIR (`PredictiveMaintenanceReport_Designer`)**, **DAX**, and **native GitHub integration**.

The platform forecasts 7-day machine failure risk from 15-minute industrial telemetry using deterministic Medallion processing, leakage-aware daily feature engineering, chronological model evaluation, version-bound decision thresholds, idempotent batch scoring, and automated PBIR deployment via the Microsoft Fabric REST API.

![Predictive Maintenance Analytics Dashboard](docs/images/predictive-maintenance-dashboard.png)

> [!NOTE]
> This project uses deterministic synthetic telemetry with controlled failure-degradation profiles to demonstrate end-to-end ML and BI engineering in Microsoft Fabric. Model metrics reflect controlled benchmark behavior rather than production industrial equipment.

---

## Business objective

Estimate 7-day machine failure probability and support maintenance teams with:

- fleet-wide health monitoring (`100` machines, 180 days of 15-minute telemetry)
- probability-based risk ranking and inspection prioritization
- clear separation between continuous probability, operational risk bands, and strict binary model alerts
- location and machine-type comparisons with maintenance history context

---

## Architecture overview

```mermaid
flowchart LR
    A[Deterministic Telemetry<br/>1.728M Bronze Rows] --> B[Silver Validation<br/>Range, Uniqueness & Orphan Checks]
    B --> C[Gold Daily Features<br/>17,900 Machine-Days]
    C --> D[Chronological Split<br/>70% Train / 15% Val / 15% Test]
    D --> E[LightGBM + scikit-learn<br/>MLflow Tracking & Registry]
    E --> F[Champion Version<br/>deployment_status = champion<br/>threshold = 0.7203]
    F --> G[Idempotent Batch Scoring<br/>Delta MERGE History]
    G --> H[Current Risk Snapshot<br/>gold_maintenance_risk_current]
    H --> I[Direct Lake Semantic Model<br/>DAX Measures]
    I --> J[Power BI Dashboard<br/>PBIR + REST API Automation]
```

---

## Fabric workspace items

| Fabric item | Type | Purpose |
|---|---|---|
| `00_generate_demo_data_fabric` | Notebook | Generates deterministic synthetic Bronze data (fixed reference `2026-11-06 14:00:00 UTC`) |
| `01_silver_transformation_fabric` | Notebook | Standardizes types, validates sensor ranges, and enforces uniqueness/orphan rules |
| `02_feature_engineering_fabric` | Notebook | Builds leakage-aware daily Gold features (`gold_machine_features_daily`) |
| `03_model_training_fabric` | Notebook | Runs chronological split, trains LightGBM, tunes threshold, and tags `champion` |
| `03_model_training_fabric` | ML Experiment | Tracks training, validation, and test metrics in MLflow |
| `04_batch_scoring_fabric` | Notebook | Loads `champion` model + version-bound threshold and writes idempotent predictions |
| `05_reporting_layer_fabric` | Notebook | Builds the current reporting snapshot (`gold_maintenance_risk_current`) |
| `PredictiveMaintenanceReport_Designer` | Notebook | Inspects, validates, modifies, and deploys PBIR definitions via Fabric REST API |
| `lh_predictive_maintenance` | Lakehouse | Stores Bronze, Silver, Gold, prediction history, and current snapshot tables |
| `predictive_maintenance_lightgbm` | ML Model | Stores versioned LightGBM pipelines and deployment tags |
| `Predictive Maintenance Analytics` | Semantic Model | Direct Lake model over Gold tables with governed DAX measures |
| `Predictive Maintenance Dashboard` | Report (PBIR) | Operational risk KPIs, slicers, risk distribution, and machine risk table |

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
- **Model governance:** Because MLflow model aliases returned HTTP `404` in the Fabric environment, promotion uses model-version tags (`deployment_status = champion` and `decision_threshold = 0.7203`)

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

## Batch scoring & reporting contract

`04_batch_scoring_fabric` loads the `champion` model version, verifies feature schema and freshness, scores the latest complete feature date for all 100 machines, and merges outputs idempotently into `gold_failure_predictions_history` (keyed by `machine_id`, `feature_date`, `model_version`, `decision_threshold`).

`05_reporting_layer_fabric` joins predictions, machine attributes, telemetry, maintenance context, and recommended actions into `gold_maintenance_risk_current`, strictly separating:

- **`failure_probability`** — continuous 7-day failure probability
- **`risk_level`** — operational inspection band (`LOW < 20%`, `MEDIUM 20–40%`, `HIGH 40–70%`, `CRITICAL >= 70%`)
- **`model_alert`** — binary flag governed by the version-bound `decision_threshold` (`0.7203`)

### Current validated snapshot (`gold_maintenance_risk_current`)

| Metric | Result |
|---|---:|
| Machines monitored | 100 |
| Active model alerts (`probability >= 0.7203`) | 0 (`0.00%`) |
| Average failure probability | 12.50% |
| `LOW` / `MEDIUM` / `HIGH` / `CRITICAL` | `33 / 57 / 10 / 0` |

> Zero active alerts is an expected outcome under the strict `0.7203` precision-calibrated threshold when the highest current machine probabilities fall within the `HIGH` band (`40%–70%`) rather than `CRITICAL` (`>= 70%`).

---

## Semantic model & DAX measures

`Predictive Maintenance Analytics.SemanticModel` uses Direct Lake over `gold_maintenance_risk_current`, `gold_failure_predictions`, and `gold_machine_features_daily`.

Core DAX measures:

```DAX
Total Machines Current =
DISTINCTCOUNT(gold_maintenance_risk_current[machine_id])

Model Alerts =
SUM(gold_maintenance_risk_current[model_alert])

Model Alert Rate =
DIVIDE([Model Alerts], [Total Machines Current], 0)

Average Failure Probability =
AVERAGE(gold_maintenance_risk_current[failure_probability])

High Risk Machines Current =
CALCULATE(
    DISTINCTCOUNT(gold_maintenance_risk_current[machine_id]),
    gold_maintenance_risk_current[risk_level] IN {"HIGH", "CRITICAL"}
)
```

---

## Power BI dashboard & PBIR automation

`PredictiveMaintenanceReport_Designer` manages `Predictive Maintenance Dashboard.Report` programmatically through the Microsoft Fabric REST API (`getDefinition` → decode InlineBase64 PBIR JSON → validate visual IDs, fields, filters, and coordinates → `updateDefinition` → poll long-running operation with in-memory rollback support).

Implemented dashboard components:
- **KPIs:** `Machines Monitored`, `Active Alerts`, `High-Risk Machines`, `Alert Rate`, `Average Failure Risk`
- **Dropdown slicers:** `Location`, `Machine Type`
- **Visuals:** `Machine Risk Details` table and `Machines by Risk Level` horizontal bar chart

---

## Repository structure

```text
04_Predictive-Maintenance-ML-DEV/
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
├── docs/
│   └── images/
│       └── predictive-maintenance-dashboard.png
├── LICENSE
└── README.md
```

---

## Limitations

- Synthetic telemetry with injected degradation signals is used for demonstration and reproducibility; performance does not represent real industrial machinery.
- The current scoring snapshot represents a single latest complete feature date (`100` machines); under the strict `0.7203` threshold, high-risk machines (`10`) fall below the binary alert cutoff.

## License

This project is licensed under the [MIT License](LICENSE).
