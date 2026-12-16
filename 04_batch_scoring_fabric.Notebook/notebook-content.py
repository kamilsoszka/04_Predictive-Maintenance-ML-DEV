# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "6a34805e-db4c-43fa-853e-c8cf68b8b23a",
# META       "default_lakehouse_name": "lh_predictive_maintenance",
# META       "default_lakehouse_workspace_id": "62823219-97ec-413a-b9df-33901ded29df",
# META       "known_lakehouses": [
# META         {
# META           "id": "6a34805e-db4c-43fa-853e-c8cf68b8b23a"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # 04_batch_scoring
# # Loads the approved Champion model and its version-bound threshold, validates feature freshness,
# scores the exact 28-day backtest window, and maintains a strict idempotent 2,800-row history table.  # noqa: E501

# CELL ********************

from datetime import UTC, datetime

import mlflow.sklearn
import numpy as np
import pandas as pd
from delta.tables import DeltaTable
from mlflow.tracking import MlflowClient
from pyspark.sql import functions as F
from pyspark.sql import types as T

REGISTERED_MODEL_NAME = "predictive_maintenance_lightgbm"
DEPLOYMENT_STATUS = "champion"
FEATURE_TABLE = "gold_machine_features_daily"
PREDICTION_HISTORY_TABLE = "gold_failure_predictions_history"
MAX_FEATURE_AGE_DAYS = 7
BACKTEST_DAYS = 28
REFERENCE_DATE = "2026-11-06"  # Set to None in live production to use current_date()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

client = MlflowClient()
model_versions = list(client.search_model_versions(f"name = '{REGISTERED_MODEL_NAME}'"))
approved_versions = [
    version
    for version in model_versions
    if (version.tags or {}).get("deployment_status") == DEPLOYMENT_STATUS
]
assert len(approved_versions) == 1, (
    f"Expected exactly 1 champion version, found {len(approved_versions)}"
)
champion_version = approved_versions[0]
MODEL_VERSION = str(champion_version.version)
model_tags = champion_version.tags or {}
assert "decision_threshold" in model_tags, "Champion model version has no decision_threshold tag"
DECISION_THRESHOLD = float(model_tags["decision_threshold"])
MODEL_URI = f"models:/{REGISTERED_MODEL_NAME}/{MODEL_VERSION}"
model_pipeline = mlflow.sklearn.load_model(MODEL_URI)
assert hasattr(model_pipeline, "predict_proba")
assert hasattr(model_pipeline, "feature_names_in_")
print(f"Loaded approved {REGISTERED_MODEL_NAME} version {MODEL_VERSION}")
print(f"Deployment status: {DEPLOYMENT_STATUS}")
print(f"Version-bound threshold: {DECISION_THRESHOLD:.6f}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

feature_df = spark.table(FEATURE_TABLE)  # noqa: F821
latest_date = feature_df.agg(F.max("feature_date").alias("latest_date")).first()["latest_date"]
assert latest_date is not None
ref_expr = F.to_date(F.lit(REFERENCE_DATE)) if REFERENCE_DATE else F.current_date()
age_days = (
    spark.range(1)  # noqa: F821
    .select(F.datediff(ref_expr, F.lit(latest_date)).alias("age_days"))
    .first()["age_days"]
)
assert 0 <= age_days <= MAX_FEATURE_AGE_DAYS, f"Stale feature data: {age_days} days old"

window_start_date = (
    spark.range(1)  # noqa: F821
    .select(F.date_sub(F.lit(latest_date), BACKTEST_DAYS - 1).alias("start_date"))
    .first()["start_date"]
)
scored_window_df = feature_df.filter(
    (F.col("feature_date") >= F.lit(window_start_date))
    & (F.col("feature_date") <= F.lit(latest_date))
)
assert (
    scored_window_df.count()
    == scored_window_df.select("machine_id", "feature_date").distinct().count()
), "Duplicate machine-day rows"
machine_count = scored_window_df.select("machine_id").distinct().count()
feature_columns = list(model_pipeline.feature_names_in_)
missing = [c for c in feature_columns if c not in scored_window_df.columns]
assert not missing, f"Missing features: {missing}"

source_pdf = (
    scored_window_df.select("machine_id", "feature_date", *feature_columns)
    .orderBy("feature_date", "machine_id")
    .toPandas()
)
probabilities = model_pipeline.predict_proba(source_pdf[feature_columns])[:, 1]
alerts = (probabilities >= DECISION_THRESHOLD).astype(int)
scored_at = datetime.now(UTC).replace(tzinfo=None)

pdf = pd.DataFrame(
    {
        "machine_id": source_pdf["machine_id"],
        "feature_date": source_pdf["feature_date"],
        "failure_probability": probabilities,
        "model_alert": alerts,
    }
)
# Risk thresholds aligned 1:1 with pm_analytics.domain.classify_risk_level
pdf["risk_level"] = pd.cut(
    pdf["failure_probability"],
    bins=[-np.inf, 0.25, 0.50, 0.75, np.inf],
    labels=["LOW", "MEDIUM", "HIGH", "CRITICAL"],
    right=False,
).astype(str)
pdf["model_name"] = REGISTERED_MODEL_NAME
pdf["model_version"] = MODEL_VERSION
pdf["deployment_status"] = DEPLOYMENT_STATUS
pdf["decision_threshold"] = DECISION_THRESHOLD
pdf["prediction_timestamp_utc"] = scored_at

schema = T.StructType(
    [
        T.StructField("machine_id", T.StringType(), False),
        T.StructField("feature_date", T.DateType(), False),
        T.StructField("failure_probability", T.DoubleType(), False),
        T.StructField("model_alert", T.IntegerType(), False),
        T.StructField("risk_level", T.StringType(), False),
        T.StructField("model_name", T.StringType(), False),
        T.StructField("model_version", T.StringType(), False),
        T.StructField("deployment_status", T.StringType(), False),
        T.StructField("decision_threshold", T.DoubleType(), False),
        T.StructField("prediction_timestamp_utc", T.TimestampType(), False),
    ]
)
predictions_df = spark.createDataFrame(pdf, schema=schema)  # noqa: F821
assert predictions_df.filter(F.col("failure_probability").isNull()).count() == 0
display(predictions_df.orderBy(F.desc("failure_probability")).limit(10))  # noqa: F821

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if not spark.catalog.tableExists(PREDICTION_HISTORY_TABLE):  # noqa: F821
    predictions_df.write.format("delta").mode("overwrite").saveAsTable(PREDICTION_HISTORY_TABLE)
else:
    target = DeltaTable.forName(spark, PREDICTION_HISTORY_TABLE)  # noqa: F821
    condition = """
        target.machine_id = source.machine_id AND
        target.feature_date = source.feature_date AND
        target.model_name = source.model_name AND
        target.model_version = source.model_version AND
        target.decision_threshold = source.decision_threshold
    """
    (
        target.alias("target")
        .merge(predictions_df.alias("source"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    # Prune rows outside the active 28-day window or from superseded model versions.
    target.delete(
        (F.col("feature_date") < F.lit(window_start_date))
        | (F.col("feature_date") > F.lit(latest_date))
        | (F.col("model_name") != F.lit(REGISTERED_MODEL_NAME))
        | (F.col("model_version") != F.lit(MODEL_VERSION))
        | (F.col("decision_threshold") != F.lit(DECISION_THRESHOLD))
    )

saved = spark.table(PREDICTION_HISTORY_TABLE)  # noqa: F821
expected_rows = BACKTEST_DAYS * machine_count
assert saved.count() == expected_rows, (
    f"Expected {expected_rows} backtest rows, found {saved.count()}"
)
latest_saved = saved.filter(F.col("feature_date") == F.lit(latest_date))
print(f"History table: {PREDICTION_HISTORY_TABLE}")
print(
    f"Backtest ({window_start_date}..{latest_date}) rows: {saved.count()}, alerts: {saved.agg(F.sum('model_alert')).first()[0]}"  # noqa: E501
)
print(
    f"Latest day ({latest_date}) machines: {latest_saved.count()}, alerts: {latest_saved.agg(F.sum('model_alert')).first()[0]}"  # noqa: E501
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
