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

# CELL ********************

import mlflow
from mlflow.tracking import MlflowClient
from pyspark.sql import functions as F

tables = [
    "bronze_machine_master",
    "bronze_maintenance_events",
    "bronze_failure_events",
    "bronze_machine_telemetry",
    "silver_machine_master",
    "silver_maintenance_events",
    "silver_failure_events",
    "silver_machine_telemetry",
    "silver_quarantine_telemetry",
    "silver_dq_metrics",
    "gold_machine_features_daily",
    "gold_failure_predictions_history",
    "gold_maintenance_risk_current",
    "gold_dim_machine",
    "gold_dim_date",
]

print("=== 1. LAKEHOUSE TABLE COUNTS ===")
for t in tables:
    exists = spark.catalog.tableExists(t)
    cnt = spark.table(t).count() if exists else "MISSING"
    print(f"{t}: {cnt}")

print("\n=== 2. SILVER DQ METRICS ===")
for row in spark.table("silver_dq_metrics").collect():
    print(dict(row.asDict()))

print("\n=== 3. GOLD FEATURES & PREDICTIONS CHECK ===")
feat = spark.table("gold_machine_features_daily")
f_agg = feat.agg(
    F.count("*").alias("rows"),
    F.countDistinct("machine_id").alias("machines"),
    F.min("feature_date").alias("min_date"),
    F.max("feature_date").alias("max_date"),
).first().asDict()
print("gold_machine_features_daily:", f_agg)

hist = spark.table("gold_failure_predictions_history")
h_agg = hist.agg(
    F.count("*").alias("rows"),
    F.countDistinct("machine_id").alias("machines"),
    F.min("feature_date").alias("min_date"),
    F.max("feature_date").alias("max_date"),
    F.sum("model_alert").alias("alerts_28d"),
    F.collect_set("model_version").alias("versions"),
    F.collect_set("deployment_status").alias("statuses"),
).first().asDict()
print("gold_failure_predictions_history:", h_agg)

curr = spark.table("gold_maintenance_risk_current")
c_agg = curr.agg(
    F.count("*").alias("rows"),
    F.sum("model_alert").alias("alerts"),
    F.sum(F.when(F.col("risk_level") == "LOW", 1).otherwise(0)).alias("low"),
    F.sum(F.when(F.col("risk_level") == "MEDIUM", 1).otherwise(0)).alias("medium"),
    F.sum(F.when(F.col("risk_level") == "HIGH", 1).otherwise(0)).alias("high"),
    F.sum(F.when(F.col("risk_level") == "CRITICAL", 1).otherwise(0)).alias("critical"),
    F.first("feature_date").alias("snapshot_date"),
    F.first("model_version").alias("model_version"),
    F.first("decision_threshold").alias("threshold"),
).first().asDict()
print("gold_maintenance_risk_current:", c_agg)

print("\n=== 4. MLFLOW REGISTRY & CHAMPION METRICS ===")
client = MlflowClient()
versions = list(client.search_model_versions("name = 'predictive_maintenance_lightgbm'"))
champions = []
for v in sorted(versions, key=lambda x: int(x.version)):
    tags = v.tags or {}
    status = tags.get("deployment_status")
    print(f"v{v.version}: status={status}, threshold={tags.get('decision_threshold')}, run_id={tags.get('run_id')}")
    if status == "champion":
        champions.append(v)

assert len(champions) == 1, f"Expected 1 champion, found {len(champions)}"
champ_run_id = (champions[0].tags or {}).get("run_id") or champions[0].run_id
run = mlflow.get_run(champ_run_id)
for k in sorted(run.data.metrics):
    print(f"metric {k}: {run.data.metrics[k]:.4f}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
