"""Parsing, validation and KPI computation of the sensor measurements.

Pure DataFrame functions: they work the same on a stream and on a static
DataFrame, which is how the tests exercise them.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from src.processing.schemas import (
    MEASUREMENT_FIELDS,
    MEASUREMENT_SCHEMA,
    RAW_MEASUREMENT_SCHEMA,
    REQUIRED_FIELDS,
    SEVERITY_LEVELS,
)

NUMERIC_FIELDS = ("temperature_c", "pressure_bar", "vibration_mm_s")


def parse_kafka_messages(kafka_df: DataFrame) -> DataFrame:
    """Kafka rows -> Kafka position, raw JSON text and its fields as strings."""
    return kafka_df.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("value").cast("string").alias("raw_value"),
    ).withColumn("raw", F.from_json("raw_value", RAW_MEASUREMENT_SCHEMA))


def _raw(name: str) -> Column:
    return F.col("raw").getField(name)


def _is_blank(name: str) -> Column:
    return _raw(name).isNull() | (F.trim(_raw(name)) == "")


def validate_measurements(parsed: DataFrame) -> DataFrame:
    """Convert each field to its type and list what is wrong in `errors`.

    A conversion that fails gives null instead of an error (try_cast); it is
    told apart from a missing value by looking at the raw text.
    Error codes: missing:<field>, invalid_type:<field>, invalid_value:<field>.
    """
    typed = parsed.select(
        "*",
        *[
            F.expr(f"try_cast(raw.`{f.name}` AS {f.dataType.simpleString()})").alias(f.name)
            for f in MEASUREMENT_SCHEMA
        ],
    )

    checks: list[Column] = []
    for field in MEASUREMENT_SCHEMA:
        name = field.name
        if name in REQUIRED_FIELDS or name in MEASUREMENT_FIELDS:
            checks.append(F.when(_is_blank(name), F.lit(f"missing:{name}")))
        checks.append(
            F.when(~_is_blank(name) & F.col(name).isNull(), F.lit(f"invalid_type:{name}"))
        )
    for name in NUMERIC_FIELDS:
        checks.append(F.when(F.isnan(name), F.lit(f"invalid_value:{name}")))
    checks.append(
        F.when(
            F.col("severity").isNotNull() & ~F.col("severity").isin(*SEVERITY_LEVELS),
            F.lit("invalid_value:severity"),
        )
    )
    checks.append(F.when(F.col("severity").isNull(), F.lit("missing:severity")))

    return typed.withColumn(
        "errors", F.filter(F.array(*checks), lambda error: error.isNotNull())
    )


def split_valid_invalid(validated: DataFrame) -> tuple[DataFrame, DataFrame]:
    valid = validated.filter(F.size("errors") == 0)
    invalid = validated.filter(F.size("errors") > 0)
    return valid, invalid


def compute_kpis(valid: DataFrame, window_duration: str, watermark_delay: str) -> DataFrame:
    """KPIs per machine and tumbling window, on the measurement time."""
    return (
        valid.withWatermark("timestamp", watermark_delay)
        .groupBy(F.window("timestamp", window_duration), "machine_id")
        .agg(
            F.avg("temperature_c").alias("avg_temperature_c"),
            F.avg("pressure_bar").alias("avg_pressure_bar"),
            F.max("vibration_mm_s").alias("max_vibration_mm_s"),
            F.sum(F.col("is_anomaly").cast("int")).cast("int").alias("anomaly_count"),
            F.count(F.lit(1)).cast("int").alias("measurement_count"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "machine_id",
            "avg_temperature_c",
            "avg_pressure_bar",
            "max_vibration_mm_s",
            "anomaly_count",
            "measurement_count",
        )
    )


# ---- Output format for storage (columns of the SQL tables) ----

def to_measurement_records(valid: DataFrame) -> DataFrame:
    """Rows of the sensor_measurements table."""
    return valid.select(
        F.col("timestamp").alias("time"),
        "machine_id",
        "temperature_c",
        "pressure_bar",
        "vibration_mm_s",
        "operating_state",
        "scenario",
        "severity",
        "is_anomaly",
        "elapsed_seconds",
        "maintenance_count",
        "kafka_partition",
        "kafka_offset",
    )


def to_invalid_records(invalid: DataFrame) -> DataFrame:
    """Rows of the invalid_measurements table."""
    return invalid.select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        F.col("kafka_timestamp").alias("received_at"),
        _raw("machine_id").alias("machine_id"),
        "raw_value",
        "errors",
    )
