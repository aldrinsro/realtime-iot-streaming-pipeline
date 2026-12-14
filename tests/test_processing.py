"""Tests of the Spark processing and of the TimescaleDB writes.

Run in Docker (Spark image):
    docker compose run --rm --no-deps spark_processing pytest -q tests/test_processing.py
The database test runs only when RUN_DB_TESTS=1 and TimescaleDB is up.
"""
from __future__ import annotations

import json
import os
import uuid
from datetime import datetime, timezone

import pytest

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from src.processing.transformations import (  # noqa: E402
    compute_kpis,
    parse_kafka_messages,
    split_valid_invalid,
    to_invalid_records,
    to_measurement_records,
    validate_measurements,
)
from src.storage import timescaledb as db  # noqa: E402

KAFKA_SCHEMA = T.StructType(
    [
        T.StructField("topic", T.StringType()),
        T.StructField("partition", T.IntegerType()),
        T.StructField("offset", T.LongType()),
        T.StructField("timestamp", T.TimestampType()),
        T.StructField("value", T.BinaryType()),
    ]
)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("test-processing")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def measurement(machine_id="PUMP_001", ts="2026-12-08T10:00:10+00:00", **overrides):
    msg = {
        "machine_id": machine_id,
        "timestamp": ts,
        "temperature_c": 65.0,
        "pressure_bar": 8.0,
        "vibration_mm_s": 2.5,
        "operating_state": "running",
        "scenario": "random",
        "severity": "normal",
        "is_anomaly": False,
        "elapsed_seconds": 10,
        "maintenance_count": 0,
    }
    msg.update(overrides)
    return msg


def kafka_df(spark, payloads):
    """Build a DataFrame shaped like the Kafka source."""
    now = datetime(2026, 12, 8, 10, 0, tzinfo=timezone.utc)
    rows = []
    for offset, payload in enumerate(payloads):
        text = payload if isinstance(payload, str) else json.dumps(payload)
        rows.append(("sensor-measurements", 0, offset, now, bytearray(text.encode())))
    return spark.createDataFrame(rows, KAFKA_SCHEMA)


def validate(spark, payloads):
    validated = validate_measurements(parse_kafka_messages(kafka_df(spark, payloads)))
    return split_valid_invalid(validated)


# ---- Type validation ----

def test_valid_message_is_converted_to_expected_types(spark):
    valid, invalid = validate(spark, [measurement()])
    assert invalid.count() == 0
    row = valid.collect()[0]
    assert row["machine_id"] == "PUMP_001"
    assert row["timestamp"] == datetime(2026, 12, 8, 10, 0, 10)
    assert isinstance(row["temperature_c"], float) and row["temperature_c"] == 65.0
    assert row["is_anomaly"] is False
    assert row["elapsed_seconds"] == 10
    assert row["errors"] == []


def test_numeric_strings_are_accepted(spark):
    valid, _ = validate(spark, [measurement(temperature_c="70.5")])
    assert valid.collect()[0]["temperature_c"] == 70.5


@pytest.mark.parametrize(
    "overrides, expected_error",
    [
        ({"temperature_c": "hot"}, "invalid_type:temperature_c"),
        ({"timestamp": "not a date"}, "invalid_type:timestamp"),
        ({"is_anomaly": "maybe"}, "invalid_type:is_anomaly"),
        ({"machine_id": ""}, "missing:machine_id"),
        ({"pressure_bar": None}, "missing:pressure_bar"),
        ({"severity": "unknown"}, "invalid_value:severity"),
    ],
)
def test_invalid_field_is_reported(spark, overrides, expected_error):
    valid, invalid = validate(spark, [measurement(**overrides)])
    assert valid.count() == 0
    assert expected_error in invalid.collect()[0]["errors"]


def test_missing_required_field_is_reported(spark):
    payload = measurement()
    del payload["timestamp"]
    _, invalid = validate(spark, [payload])
    assert "missing:timestamp" in invalid.collect()[0]["errors"]


# ---- Valid and invalid messages together ----

def test_invalid_messages_are_isolated_not_dropped(spark):
    payloads = [measurement(), "{not json", measurement(temperature_c="hot"), measurement("PUMP_002")]
    valid, invalid = validate(spark, payloads)
    assert valid.count() == 2

    records = {r["kafka_offset"]: r for r in to_invalid_records(invalid).collect()}
    assert set(records) == {1, 2}
    assert records[1]["raw_value"] == "{not json"
    assert "missing:machine_id" in records[1]["errors"]
    assert records[2]["machine_id"] == "PUMP_001"
    assert set(to_invalid_records(invalid).columns) == set(db.INVALID_COLUMNS)


def test_measurement_records_match_table_columns(spark):
    valid, _ = validate(spark, [measurement()])
    records = to_measurement_records(valid)
    assert tuple(records.columns) == db.MEASUREMENT_COLUMNS
    assert records.collect()[0]["time"] == datetime(2026, 12, 8, 10, 0, 10)


# ---- KPI ----

def test_kpis_on_known_dataset(spark):
    payloads = [
        measurement("PUMP_001", "2026-12-08T10:00:05+00:00", temperature_c=60.0, pressure_bar=7.0, vibration_mm_s=2.0),
        measurement("PUMP_001", "2026-12-08T10:00:35+00:00", temperature_c=70.0, pressure_bar=9.0,
                    vibration_mm_s=6.0, severity="low", is_anomaly=True),
        measurement("PUMP_001", "2026-12-08T10:01:05+00:00", temperature_c=80.0, vibration_mm_s=1.0),
        measurement("PUMP_002", "2026-12-08T10:00:20+00:00", temperature_c=50.0, vibration_mm_s=3.0,
                    severity="severe", is_anomaly=True),
    ]
    valid, _ = validate(spark, payloads)
    kpis = compute_kpis(valid, "1 minute", "2 minutes")
    assert tuple(kpis.columns) == db.KPI_COLUMNS

    rows = {(r["machine_id"], r["window_start"]): r for r in kpis.collect()}
    assert len(rows) == 3

    first = rows[("PUMP_001", datetime(2026, 12, 8, 10, 0))]
    assert first["window_end"] == datetime(2026, 12, 8, 10, 1)
    assert first["avg_temperature_c"] == 65.0
    assert first["avg_pressure_bar"] == 8.0
    assert first["max_vibration_mm_s"] == 6.0
    assert first["anomaly_count"] == 1
    assert first["measurement_count"] == 2

    second = rows[("PUMP_001", datetime(2026, 12, 8, 10, 1))]
    assert second["measurement_count"] == 1 and second["anomaly_count"] == 0

    other = rows[("PUMP_002", datetime(2026, 12, 8, 10, 0))]
    assert other["anomaly_count"] == 1 and other["max_vibration_mm_s"] == 3.0


# ---- TimescaleDB (integration) ----

@pytest.mark.skipif(os.getenv("RUN_DB_TESTS") != "1", reason="needs TimescaleDB (RUN_DB_TESTS=1)")
def test_writes_are_idempotent(spark):
    machine = f"TEST_{uuid.uuid4().hex[:8]}"
    valid, invalid = validate(spark, [measurement(machine), measurement(machine, temperature_c="hot")])
    records = to_measurement_records(valid).collect()
    kpis = compute_kpis(valid, "1 minute", "2 minutes").collect()

    try:
        # Written twice, as when Spark replays a batch after a restart.
        for _ in range(2):
            assert db.write_measurements(records) == 1
            assert db.write_kpis(kpis) == 1

        with db.connect() as conn:
            count = conn.execute(
                "SELECT count(*) FROM sensor_measurements WHERE machine_id = %s", (machine,)
            ).fetchone()[0]
            kpi = conn.execute(
                "SELECT measurement_count, avg_temperature_c FROM machine_kpis WHERE machine_id = %s",
                (machine,),
            ).fetchall()
        assert count == 1
        assert kpi == [(1, 65.0)]
    finally:
        with db.connect() as conn:
            conn.execute("DELETE FROM sensor_measurements WHERE machine_id = %s", (machine,))
            conn.execute("DELETE FROM machine_kpis WHERE machine_id = %s", (machine,))
