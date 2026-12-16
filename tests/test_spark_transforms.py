"""PySpark and chispa contract tests for Silver DQ, Gold features, and reporting snapshot."""

from datetime import date, datetime

from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession
from pyspark.sql import types as T

from pm_analytics.spark_transforms import (
    add_trend_features,
    aggregate_daily_telemetry,
    build_current_risk_snapshot,
    classify_risk_spark,
    enrich_with_maintenance_history,
    split_telemetry_dq,
)


def test_split_telemetry_dq_separates_valid_and_quarantine(spark: SparkSession) -> None:
    machines = spark.createDataFrame([("M0001",)], ["machine_id"])
    schema = T.StructType(
        [
            T.StructField("telemetry_id", T.StringType(), True),
            T.StructField("machine_id", T.StringType(), True),
            T.StructField("telemetry_timestamp", T.TimestampType(), True),
            T.StructField("temperature_c", T.DoubleType(), True),
            T.StructField("vibration_mm_s", T.DoubleType(), True),
            T.StructField("pressure_bar", T.DoubleType(), True),
            T.StructField("rotation_speed_rpm", T.DoubleType(), True),
            T.StructField("power_consumption_kw", T.DoubleType(), True),
            T.StructField("load_percent", T.DoubleType(), True),
        ]
    )
    ts = datetime(2026, 11, 5, 12, 0, 0)
    raw = spark.createDataFrame(
        [
            ("t1", " m0001 ", ts, 65.0, 2.5, 6.0, 1500.0, 22.0, 70.0),
            ("t2", "m0001", ts, 66.0, 2.6, 6.1, 1510.0, 23.0, 71.0),
            ("t3", "M9999", datetime(2026, 11, 5, 12, 15, 0), 65.0, 2.5, 6.0, 1500.0, 22.0, 70.0),
            ("t4", "M0001", datetime(2026, 11, 5, 12, 30, 0), 250.0, 2.5, 6.0, 1500.0, 22.0, 70.0),
        ],
        schema=schema,
    )

    valid_df, quarantine_df = split_telemetry_dq(raw, machines)

    expected_valid = spark.createDataFrame(
        [("T1", "M0001", ts, 65.0, 2.5, 6.0, 1500.0, 22.0, 70.0)],
        schema=schema,
    )
    assert_df_equality(valid_df, expected_valid, ignore_nullable=True)

    quarantine_reasons = {
        row["telemetry_id"]: row["quarantine_reason"] for row in quarantine_df.collect()
    }
    assert quarantine_reasons == {
        "T2": "DUPLICATE_MACHINE_TIMESTAMP",
        "T3": "ORPHAN_MACHINE_ID",
        "T4": "OUT_OF_RANGE_OR_NULL_SENSOR",
    }


def test_aggregate_daily_telemetry_excludes_incomplete_days(spark: SparkSession) -> None:
    rows = [
        (f"T{i}", "M0001", datetime(2026, 11, 5, 0, i), 60.0, 2.0, 6.0, 1500.0, 20.0, 70.0)
        for i in range(4)
    ] + [("T_PARTIAL", "M0001", datetime(2026, 11, 6, 0, 0), 60.0, 2.0, 6.0, 1500.0, 20.0, 70.0)]
    df = spark.createDataFrame(
        rows,
        [
            "telemetry_id",
            "machine_id",
            "telemetry_timestamp",
            "temperature_c",
            "vibration_mm_s",
            "pressure_bar",
            "rotation_speed_rpm",
            "power_consumption_kw",
            "load_percent",
        ],
    )

    complete_df, incomplete_df = aggregate_daily_telemetry(df, expected_samples_per_day=4)
    assert [row["feature_date"] for row in complete_df.collect()] == [date(2026, 11, 5)]
    assert [row["feature_date"] for row in incomplete_df.collect()] == [date(2026, 11, 6)]


def test_enrich_with_maintenance_history_preserves_null_when_unserviced(
    spark: SparkSession,
) -> None:
    daily_df = spark.createDataFrame(
        [
            ("M0001", date(2026, 11, 5)),
            ("M0002", date(2026, 11, 5)),
        ],
        ["machine_id", "feature_date"],
    )
    maint_schema = T.StructType(
        [
            T.StructField("maintenance_id", T.StringType(), False),
            T.StructField("machine_id", T.StringType(), False),
            T.StructField("maintenance_date", T.DateType(), False),
            T.StructField("duration_hours", T.DoubleType(), False),
            T.StructField("maintenance_cost", T.DoubleType(), False),
        ]
    )
    maintenance_df = spark.createDataFrame(
        [
            ("MN001", "M0001", date(2026, 11, 1), 2.5, 500.0),
            ("MN002", "M0002", date(2026, 11, 6), 3.0, 700.0),
        ],
        schema=maint_schema,
    )

    actual_df = enrich_with_maintenance_history(daily_df, maintenance_df)

    expected_schema = T.StructType(
        [
            T.StructField("machine_id", T.StringType(), True),
            T.StructField("feature_date", T.DateType(), True),
            T.StructField("maintenance_count_30d", T.LongType(), False),
            T.StructField("maintenance_duration_hours_30d", T.DoubleType(), False),
            T.StructField("maintenance_cost_30d", T.DoubleType(), False),
            T.StructField("has_maintenance_history", T.IntegerType(), False),
            T.StructField("days_since_last_maintenance", T.IntegerType(), True),
        ]
    )
    expected_df = spark.createDataFrame(
        [
            ("M0001", date(2026, 11, 5), 1, 2.5, 500.0, 1, 4),
            ("M0002", date(2026, 11, 5), 0, 0.0, 0.0, 0, None),
        ],
        schema=expected_schema,
    )
    assert_df_equality(actual_df, expected_df, ignore_row_order=True, ignore_nullable=True)


def test_add_trend_features_and_risk_classification(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [
            ("M0001", date(2026, 11, 4), 60.0, 2.0, 6.0, 20.0, 65.0, 0.75),
            ("M0001", date(2026, 11, 5), 64.0, 2.4, 5.8, 22.0, 70.0, 0.49),
        ],
        [
            "machine_id",
            "feature_date",
            "temperature_avg",
            "vibration_avg",
            "pressure_avg",
            "power_consumption_avg",
            "load_avg",
            "failure_probability",
        ],
    )
    trend_df = add_trend_features(df).withColumn("risk_level", classify_risk_spark())
    rows = {row["feature_date"]: row for row in trend_df.collect()}

    assert rows[date(2026, 11, 4)]["temperature_avg_change_1d"] == 0.0
    assert rows[date(2026, 11, 4)]["risk_level"] == "CRITICAL"
    assert rows[date(2026, 11, 5)]["temperature_avg_change_1d"] == 4.0
    assert rows[date(2026, 11, 5)]["temperature_avg_rolling_7d"] == 62.0
    assert rows[date(2026, 11, 5)]["temperature_avg_dev_from_7d"] == 2.0
    assert rows[date(2026, 11, 5)]["risk_level"] == "MEDIUM"


def test_build_current_risk_snapshot_selects_latest_champion_only(spark: SparkSession) -> None:
    history_df = spark.createDataFrame(
        [
            (
                "M0001",
                date(2026, 11, 4),
                0.15,
                0,
                "LOW",
                "m",
                "1",
                "archived",
                0.5,
                datetime(2026, 11, 4, 10, 0),
            ),
            (
                "M0001",
                date(2026, 11, 5),
                0.82,
                1,
                "CRITICAL",
                "m",
                "2",
                "champion",
                0.5,
                datetime(2026, 11, 5, 10, 0),
            ),
            (
                "M0001",
                date(2026, 11, 5),
                0.99,
                1,
                "CRITICAL",
                "m",
                "1",
                "archived",
                0.5,
                datetime(2026, 11, 6, 10, 0),
            ),
        ],
        [
            "machine_id",
            "feature_date",
            "failure_probability",
            "model_alert",
            "risk_level",
            "model_name",
            "model_version",
            "deployment_status",
            "decision_threshold",
            "prediction_timestamp_utc",
        ],
    )
    features_df = spark.createDataFrame(
        [
            (
                "M0001",
                date(2026, 11, 5),
                70.0,
                74.0,
                3.0,
                3.5,
                5.5,
                5.2,
                25.0,
                27.0,
                75.0,
                80.0,
                0,
                None,
                0,
                0.0,
                0.0,
            )
        ],
        schema=(
            "machine_id STRING, feature_date DATE, "
            "temperature_avg DOUBLE, temperature_max DOUBLE, "
            "vibration_avg DOUBLE, vibration_max DOUBLE, "
            "pressure_avg DOUBLE, pressure_min DOUBLE, "
            "power_consumption_avg DOUBLE, power_consumption_max DOUBLE, "
            "load_avg DOUBLE, load_max DOUBLE, "
            "has_maintenance_history INT, days_since_last_maintenance INT, "
            "maintenance_count_30d INT, "
            "maintenance_duration_hours_30d DOUBLE, "
            "maintenance_cost_30d DOUBLE"
        ),
    )
    machines_df = spark.createDataFrame(
        [("M0001", "CNC", "NordTech", "Warsaw")],
        ["machine_id", "machine_type", "manufacturer", "location"],
    )

    snapshot_df = build_current_risk_snapshot(history_df, features_df, machines_df)
    rows = snapshot_df.collect()
    assert len(rows) == 1
    assert rows[0]["model_version"] == "2"
    assert rows[0]["inspection_priority"] == 1
    assert rows[0]["days_since_last_maintenance"] is None
