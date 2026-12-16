"""Reusable PySpark transformations for Silver DQ, Gold features, and reporting."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

ALLOWED_MACHINE_TYPES: tuple[str, ...] = ("CNC", "PRESS", "PUMP", "COMPRESSOR")
ALLOWED_MANUFACTURERS: tuple[str, ...] = ("NordTech", "MechaWorks", "InduMotion")
ALLOWED_LOCATIONS: tuple[str, ...] = ("Warsaw", "Gdansk", "Wroclaw", "Poznan")
ALLOWED_FAILURE_TYPES: tuple[str, ...] = (
    "OVERHEATING",
    "BEARING_FAILURE",
    "PRESSURE_LOSS",
    "ELECTRICAL_FAILURE",
)
ALLOWED_SEVERITIES: tuple[str, ...] = ("LOW", "MEDIUM", "HIGH", "CRITICAL")
ALLOWED_MAINTENANCE_TYPES: tuple[str, ...] = (
    "INSPECTION",
    "PREVENTIVE",
    "CORRECTIVE",
    "COMPONENT_REPLACEMENT",
)
ALLOWED_COMPONENTS: tuple[str, ...] = (
    "BEARING",
    "MOTOR",
    "PUMP",
    "ELECTRICAL_SYSTEM",
    "COOLING_SYSTEM",
)

ROLLING_METRIC_COLUMNS: tuple[str, ...] = (
    "temperature_avg",
    "vibration_avg",
    "pressure_avg",
    "power_consumption_avg",
    "load_avg",
)


def split_telemetry_dq(
    telemetry_df: DataFrame,
    valid_machine_ids_df: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Split Silver telemetry into valid rows and quarantined rows with explicit reasons."""
    standardized = telemetry_df.select(
        F.upper(F.trim("telemetry_id")).alias("telemetry_id"),
        F.upper(F.trim("machine_id")).alias("machine_id"),
        F.col("telemetry_timestamp").cast("timestamp").alias("telemetry_timestamp"),
        *[
            F.col(col_name).cast("double").alias(col_name)
            for col_name in (
                "temperature_c",
                "vibration_mm_s",
                "pressure_bar",
                "rotation_speed_rpm",
                "power_consumption_kw",
                "load_percent",
            )
        ],
    )

    known_machines = valid_machine_ids_df.select(
        F.upper(F.trim("machine_id")).alias("machine_id")
    ).dropDuplicates(["machine_id"])

    dedup_window = Window.partitionBy("machine_id", "telemetry_timestamp").orderBy("telemetry_id")
    annotated = (
        standardized.alias("t")
        .join(
            known_machines.withColumn("_known_machine", F.lit(True)).alias("m"),
            on="machine_id",
            how="left",
        )
        .withColumn("_dup_rank", F.row_number().over(dedup_window))
        .withColumn(
            "quarantine_reason",
            F.when(
                F.col("telemetry_id").isNull()
                | F.col("machine_id").isNull()
                | F.col("telemetry_timestamp").isNull(),
                F.lit("MISSING_PRIMARY_KEY"),
            )
            .when(F.col("_known_machine").isNull(), F.lit("ORPHAN_MACHINE_ID"))
            .when(F.col("_dup_rank") > 1, F.lit("DUPLICATE_MACHINE_TIMESTAMP"))
            .when(
                F.col("temperature_c").isNull()
                | (F.col("temperature_c") < -20.0)
                | (F.col("temperature_c") > 150.0)
                | F.col("vibration_mm_s").isNull()
                | (F.col("vibration_mm_s") < 0.0)
                | (F.col("vibration_mm_s") > 20.0)
                | F.col("pressure_bar").isNull()
                | (F.col("pressure_bar") <= 0.0)
                | (F.col("pressure_bar") > 20.0)
                | F.col("rotation_speed_rpm").isNull()
                | (F.col("rotation_speed_rpm") <= 0.0)
                | (F.col("rotation_speed_rpm") > 5000.0)
                | F.col("power_consumption_kw").isNull()
                | (F.col("power_consumption_kw") < 0.0)
                | (F.col("power_consumption_kw") > 200.0)
                | F.col("load_percent").isNull()
                | (F.col("load_percent") < 0.0)
                | (F.col("load_percent") > 100.0),
                F.lit("OUT_OF_RANGE_OR_NULL_SENSOR"),
            ),
        )
        .drop("_known_machine", "_dup_rank")
    )

    valid_cols = standardized.columns
    valid_df = annotated.filter(F.col("quarantine_reason").isNull()).select(*valid_cols)
    quarantine_df = annotated.filter(F.col("quarantine_reason").isNotNull()).select(
        *valid_cols, "quarantine_reason"
    )
    return valid_df, quarantine_df


def aggregate_daily_telemetry(
    telemetry_df: DataFrame,
    expected_samples_per_day: int = 96,
) -> tuple[DataFrame, DataFrame]:
    """Aggregate telemetry to complete daily grains and return excluded incomplete days."""
    daily_all = (
        telemetry_df.withColumn("feature_date", F.to_date("telemetry_timestamp"))
        .groupBy("machine_id", "feature_date")
        .agg(
            F.count("*").alias("telemetry_sample_count"),
            F.avg("temperature_c").alias("temperature_avg"),
            F.min("temperature_c").alias("temperature_min"),
            F.max("temperature_c").alias("temperature_max"),
            F.stddev("temperature_c").alias("temperature_std"),
            F.avg("vibration_mm_s").alias("vibration_avg"),
            F.max("vibration_mm_s").alias("vibration_max"),
            F.stddev("vibration_mm_s").alias("vibration_std"),
            F.avg("pressure_bar").alias("pressure_avg"),
            F.min("pressure_bar").alias("pressure_min"),
            F.stddev("pressure_bar").alias("pressure_std"),
            F.avg("rotation_speed_rpm").alias("rotation_speed_avg"),
            F.stddev("rotation_speed_rpm").alias("rotation_speed_std"),
            F.avg("power_consumption_kw").alias("power_consumption_avg"),
            F.max("power_consumption_kw").alias("power_consumption_max"),
            F.avg("load_percent").alias("load_avg"),
            F.max("load_percent").alias("load_max"),
        )
    )
    complete_df = daily_all.filter(F.col("telemetry_sample_count") == expected_samples_per_day)
    incomplete_df = daily_all.filter(F.col("telemetry_sample_count") != expected_samples_per_day)
    return complete_df, incomplete_df


def enrich_with_maintenance_history(
    daily_df: DataFrame,
    maintenance_df: DataFrame,
) -> DataFrame:
    """Attach leakage-free maintenance recency while keeping missing history as NULL."""
    history = (
        daily_df.alias("d")
        .join(
            maintenance_df.alias("m"),
            (F.col("d.machine_id") == F.col("m.machine_id"))
            & (F.col("m.maintenance_date") <= F.col("d.feature_date")),
            "left",
        )
        .groupBy(
            F.col("d.machine_id").alias("machine_id"),
            F.col("d.feature_date").alias("feature_date"),
        )
        .agg(
            F.max("m.maintenance_date").alias("last_maintenance_date"),
            F.countDistinct(
                F.when(
                    F.col("m.maintenance_date") >= F.date_sub(F.col("d.feature_date"), 29),
                    F.col("m.maintenance_id"),
                )
            ).alias("maintenance_count_30d"),
            F.sum(
                F.when(
                    F.col("m.maintenance_date") >= F.date_sub(F.col("d.feature_date"), 29),
                    F.col("m.duration_hours"),
                ).otherwise(0.0)
            ).alias("maintenance_duration_hours_30d"),
            F.sum(
                F.when(
                    F.col("m.maintenance_date") >= F.date_sub(F.col("d.feature_date"), 29),
                    F.col("m.maintenance_cost"),
                ).otherwise(0.0)
            ).alias("maintenance_cost_30d"),
        )
        .withColumn(
            "has_maintenance_history",
            F.when(F.col("last_maintenance_date").isNotNull(), F.lit(1)).otherwise(F.lit(0)),
        )
        .withColumn(
            "days_since_last_maintenance",
            F.when(
                F.col("last_maintenance_date").isNotNull(),
                F.datediff("feature_date", "last_maintenance_date"),
            ).otherwise(F.lit(None).cast("int")),
        )
        .drop("last_maintenance_date")
    )

    return daily_df.join(history, ["machine_id", "feature_date"], "left").fillna(
        {
            "has_maintenance_history": 0,
            "maintenance_count_30d": 0,
            "maintenance_duration_hours_30d": 0.0,
            "maintenance_cost_30d": 0.0,
        }
    )


def add_trend_features(features_df: DataFrame) -> DataFrame:
    """Compute 1-day delta, 7-day rolling mean, and deviation from 7-day baseline."""
    window_spec = Window.partitionBy("machine_id").orderBy("feature_date")
    result = features_df
    for column in ROLLING_METRIC_COLUMNS:
        rolling_col = f"{column}_rolling_7d"
        result = (
            result.withColumn(
                f"{column}_change_1d",
                F.coalesce(F.col(column) - F.lag(column, 1).over(window_spec), F.lit(0.0)),
            )
            .withColumn(rolling_col, F.avg(column).over(window_spec.rowsBetween(-6, 0)))
            .withColumn(f"{column}_dev_from_7d", F.col(column) - F.col(rolling_col))
        )
    return result


def classify_risk_spark(prob_col_name: str = "failure_probability") -> F.Column:
    """Spark SQL expression matching pm_analytics.domain.classify_risk_level."""
    prob = F.col(prob_col_name)
    return (
        F.when(prob >= F.lit(0.75), F.lit("CRITICAL"))
        .when(prob >= F.lit(0.50), F.lit("HIGH"))
        .when(prob >= F.lit(0.25), F.lit("MEDIUM"))
        .otherwise(F.lit("LOW"))
    )


def build_current_risk_snapshot(
    history_df: DataFrame,
    features_df: DataFrame,
    machines_df: DataFrame,
) -> DataFrame:
    """Build single-row-per-machine current risk snapshot for active champion predictions."""
    champion_history = history_df.filter(F.col("deployment_status") == "champion")
    latest_window = Window.partitionBy("machine_id").orderBy(
        F.col("feature_date").desc(),
        F.col("prediction_timestamp_utc").desc(),
    )
    current_preds = (
        champion_history.withColumn("_pred_rank", F.row_number().over(latest_window))
        .filter(F.col("_pred_rank") == 1)
        .drop("_pred_rank")
    )

    current_features = features_df.join(
        current_preds.select("machine_id", "feature_date"),
        on=["machine_id", "feature_date"],
        how="inner",
    )

    return (
        current_preds.alias("p")
        .join(machines_df.alias("m"), "machine_id", "inner")
        .join(current_features.alias("f"), ["machine_id", "feature_date"], "inner")
        .withColumn(
            "inspection_priority",
            F.when(F.col("model_alert") == 1, F.lit(1))
            .when(F.col("risk_level") == "CRITICAL", F.lit(1))
            .when(F.col("risk_level") == "HIGH", F.lit(2))
            .when(F.col("risk_level") == "MEDIUM", F.lit(3))
            .otherwise(F.lit(4)),
        )
        .withColumn(
            "recommended_action",
            F.when(F.col("model_alert") == 1, F.lit("MODEL_ALERT_INSPECT_WITHIN_24_HOURS"))
            .when(F.col("risk_level") == "CRITICAL", F.lit("CRITICAL_RISK_INSPECT_WITHIN_24_HOURS"))
            .when(F.col("risk_level") == "HIGH", F.lit("HIGH_RISK_INSPECT_WITHIN_72_HOURS"))
            .when(F.col("risk_level") == "MEDIUM", F.lit("MEDIUM_RISK_REVIEW_WITHIN_7_DAYS"))
            .otherwise(F.lit("CONTINUE_STANDARD_MONITORING")),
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
