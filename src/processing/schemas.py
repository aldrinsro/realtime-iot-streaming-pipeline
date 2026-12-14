"""Spark schemas of the sensor measurements published by the simulator.

Two views of the same message:

- MEASUREMENT_SCHEMA: the expected, typed message. This is the contract.
- RAW_MEASUREMENT_SCHEMA: the same fields, all read as strings. Parsing with
  it keeps the original text of each value, so a value that fails its type
  conversion can be detected (and isolated) instead of silently becoming null.
"""
from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

MEASUREMENT_SCHEMA = StructType(
    [
        StructField("machine_id", StringType(), nullable=False),
        StructField("timestamp", TimestampType(), nullable=False),
        StructField("temperature_c", DoubleType(), nullable=True),
        StructField("pressure_bar", DoubleType(), nullable=True),
        StructField("vibration_mm_s", DoubleType(), nullable=True),
        StructField("operating_state", StringType(), nullable=True),
        StructField("scenario", StringType(), nullable=True),
        StructField("severity", StringType(), nullable=True),
        StructField("is_anomaly", BooleanType(), nullable=True),
        StructField("elapsed_seconds", IntegerType(), nullable=True),
        StructField("maintenance_count", IntegerType(), nullable=True),
    ]
)

RAW_MEASUREMENT_SCHEMA = StructType(
    [StructField(field.name, StringType(), nullable=True) for field in MEASUREMENT_SCHEMA]
)

# A message without these fields cannot be placed in a window or attributed
# to a machine: it is invalid.
REQUIRED_FIELDS = ("machine_id", "timestamp")

# Fields used by the KPI: a message where one of them is missing or fails its
# conversion is invalid too.
MEASUREMENT_FIELDS = ("temperature_c", "pressure_bar", "vibration_mm_s", "is_anomaly")

SEVERITY_LEVELS = ("normal", "low", "moderate", "severe", "critical")
