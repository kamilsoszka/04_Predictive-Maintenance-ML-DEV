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

# # 05_reporting_layer
# # Builds the current champion reporting snapshot and Gold dimension tables while keeping risk tiers separate from binary alerts.  # noqa: E501

# CELL ********************

from pyspark.sql import Window
from pyspark.sql import functions as F

PREDICTION_HISTORY_TABLE = "gold_failure_predictions_history"
FEATURE_TABLE = "gold_machine_features_daily"
MACHINE_TABLE = "silver_machine_master"
CURRENT_TABLE = "gold_maintenance_risk_current"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

history_df = spark.table(PREDICTION_HISTORY_TABLE).filter(F.col("deployment_status") == "champion")  # noqa: F821
features_df = spark.table(FEATURE_TABLE)  # noqa: F821
machines_df = spark.table(MACHINE_TABLE)  # noqa: F821

latest_prediction_window = Window.partitionBy("machine_id").orderBy(
    F.col("feature_date").desc(),
    F.col("prediction_timestamp_utc").desc(),
)
current_predictions_df = (
    history_df.withColumn("prediction_rank", F.row_number().over(latest_prediction_window))
    .filter(F.col("prediction_rank") == 1)
    .drop("prediction_rank")
)

current_features_df = features_df.join(
    current_predictions_df.select("machine_id", "feature_date"),
    on=["machine_id", "feature_date"],
    how="inner",
)

report_df = (
    current_predictions_df.alias("p")
    .join(machines_df.alias("m"), "machine_id", "inner")
    .join(current_features_df.alias("f"), ["machine_id", "feature_date"], "inner")
    .withColumn(
        "inspection_priority",
        F.when(F.col("model_alert") == 1, 1)
        .when(F.col("risk_level") == "CRITICAL", 1)
        .when(F.col("risk_level") == "HIGH", 2)
        .when(F.col("risk_level") == "MEDIUM", 3)
        .otherwise(4),
    )
    .withColumn(
        "recommended_action",
        F.when(F.col("model_alert") == 1, "MODEL_ALERT_INSPECT_WITHIN_24_HOURS")
        .when(F.col("risk_level") == "CRITICAL", "CRITICAL_RISK_INSPECT_WITHIN_24_HOURS")
        .when(F.col("risk_level") == "HIGH", "HIGH_RISK_INSPECT_WITHIN_72_HOURS")
        .when(F.col("risk_level") == "MEDIUM", "MEDIUM_RISK_REVIEW_WITHIN_7_DAYS")
        .otherwise("CONTINUE_STANDARD_MONITORING"),
    )
    .withColumn(
        "risk_level_order",
        F.when(F.col("risk_level") == "CRITICAL", 1)
        .when(F.col("risk_level") == "HIGH", 2)
        .when(F.col("risk_level") == "MEDIUM", 3)
        .otherwise(4),
    )
    .select(
        "machine_id",
        "feature_date",
        F.col("m.machine_type").alias("machine_type"),
        F.col("m.manufacturer").alias("manufacturer"),
        F.col("m.location").alias("location"),
        "failure_probability",
        "model_alert",
        "risk_level",
        "risk_level_order",
        "inspection_priority",
        "recommended_action",
        "temperature_avg",
        "temperature_max",
        "vibration_avg",
        "vibration_max",
        "pressure_avg",
        "pressure_min",
        "power_consumption_avg",
        "power_consumption_max",
        "load_avg",
        "load_max",
        "has_maintenance_history",
        "days_since_last_maintenance",
        "maintenance_count_30d",
        "maintenance_duration_hours_30d",
        "maintenance_cost_30d",
        "model_name",
        "model_version",
        "deployment_status",
        "decision_threshold",
        "prediction_timestamp_utc",
    )
)

summary = report_df.agg(
    F.count("*").alias("row_count"),
    F.countDistinct("machine_id").alias("machine_count"),
    F.sum("model_alert").alias("model_alert_count"),
    *[
        F.sum(F.when(F.col("risk_level") == level, 1).otherwise(0)).alias(
            f"{level.lower()}_risk_count"
        )
        for level in ["LOW", "MEDIUM", "HIGH", "CRITICAL"]
    ],
)
row = summary.first()
assert row["row_count"] == machines_df.select("machine_id").distinct().count()
assert row["row_count"] == row["machine_count"]
assert row["model_alert_count"] <= row["machine_count"]
assert (
    sum(row[f"{level}_risk_count"] for level in ["low", "medium", "high", "critical"])
    == row["row_count"]
)
display(summary)  # noqa: F821
display(report_df.orderBy("inspection_priority", F.desc("failure_probability")).limit(20))  # noqa: F821

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    report_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(CURRENT_TABLE)
)

saved = spark.table(CURRENT_TABLE)  # noqa: F821
assert saved.count() == report_df.count()
print(f"Saved current snapshot: {CURRENT_TABLE}")
print("Prediction history remains available in gold_failure_predictions_history")
print("Risk level and binary model alert are intentionally separate fields")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dim_machine_df = machines_df.select(
    "machine_id",
    "machine_type",
    "manufacturer",
    "location",
    "installation_date",
).dropDuplicates(["machine_id"])
assert dim_machine_df.count() == dim_machine_df.select("machine_id").distinct().count()
(
    dim_machine_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_dim_machine")
)

date_bounds = features_df.agg(
    F.min("feature_date").alias("min_date"),
    F.max("feature_date").alias("max_date"),
).first()

dim_date_df = (
    spark.range(1)  # noqa: F821
    .select(
        F.explode(
            F.sequence(
                F.lit(date_bounds["min_date"]),
                F.lit(date_bounds["max_date"]),
                F.expr("INTERVAL 1 DAY"),
            )
        ).alias("date_key")
    )
    .withColumn("year", F.year("date_key"))
    .withColumn("month_number", F.month("date_key"))
    .withColumn("month_name", F.date_format("date_key", "MMM"))
    .withColumn("year_month", F.date_format("date_key", "yyyy-MM"))
    .withColumn("day_of_week_num", F.dayofweek("date_key"))
    .withColumn("day_of_week_name", F.date_format("date_key", "EEE"))
    .withColumn("is_weekend", F.when(F.dayofweek("date_key").isin(1, 7), 1).otherwise(0))
)
assert dim_date_df.count() == dim_date_df.select("date_key").distinct().count()
(
    dim_date_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_dim_date")
)

print(f"Saved gold_dim_machine={dim_machine_df.count()}, gold_dim_date={dim_date_df.count()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
