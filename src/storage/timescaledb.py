"""Writes of the Spark output to TimescaleDB.

Every write is idempotent (ON CONFLICT on the primary key). Spark replays the
last unfinished micro-batch after a restart (checkpoints): rewriting it
creates no duplicate, so nothing is lost and nothing is counted twice.
"""
from __future__ import annotations

import logging
import os
import time
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Sequence

import psycopg

logger = logging.getLogger(__name__)

BATCH_SIZE = 500

MEASUREMENT_COLUMNS = (
    "time",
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

KPI_COLUMNS = (
    "window_start",
    "window_end",
    "machine_id",
    "avg_temperature_c",
    "avg_pressure_bar",
    "max_vibration_mm_s",
    "anomaly_count",
    "measurement_count",
)

INVALID_COLUMNS = (
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "received_at",
    "machine_id",
    "raw_value",
    "errors",
)


def _insert_sql(table: str, columns: Sequence[str], conflict: str) -> str:
    placeholders = ", ".join(["%s"] * len(columns))
    return f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders}) {conflict}"


INSERT_MEASUREMENTS_SQL = _insert_sql(
    "sensor_measurements",
    MEASUREMENT_COLUMNS,
    "ON CONFLICT (machine_id, time) DO NOTHING",
)

# A window still open is sent again at each trigger with updated values.
_KPI_UPDATES = ", ".join(
    f"{c} = EXCLUDED.{c}" for c in KPI_COLUMNS if c not in ("machine_id", "window_start")
)
UPSERT_KPIS_SQL = _insert_sql(
    "machine_kpis",
    KPI_COLUMNS,
    f"ON CONFLICT (machine_id, window_start) DO UPDATE SET {_KPI_UPDATES}, updated_at = now()",
)

INSERT_INVALID_SQL = _insert_sql(
    "invalid_measurements",
    INVALID_COLUMNS,
    "ON CONFLICT (kafka_topic, kafka_partition, kafka_offset) DO NOTHING",
)


def connection_params() -> dict[str, Any]:
    return {
        "host": os.getenv("POSTGRES_HOST", "timescaledb"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.getenv("POSTGRES_DB", "iot_pipeline"),
        "user": os.getenv("POSTGRES_USER", "iot_user"),
        "password": os.getenv("POSTGRES_PASSWORD", ""),
        "connect_timeout": 5,
        "options": "-c timezone=UTC",
    }


def connect(retries: int = 5, delay_seconds: float = 3.0) -> psycopg.Connection:
    """Open a connection, retrying while the database is unreachable."""
    params = connection_params()
    for attempt in range(1, retries + 1):
        try:
            return psycopg.connect(**params)
        except psycopg.OperationalError as exc:
            logger.warning(
                "TimescaleDB unreachable at %s:%s (attempt %s/%s): %s",
                params["host"], params["port"], attempt, retries, exc,
            )
            if attempt == retries:
                raise
            time.sleep(delay_seconds)
    raise RuntimeError("unreachable")


def _to_db_value(value: Any) -> Any:
    # Spark returns timestamps as naive datetimes in the process time zone,
    # which the Spark container sets to UTC.
    if isinstance(value, datetime) and value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def _write(sql: str, columns: Sequence[str], rows: Iterable[Any]) -> int:
    """Insert rows (Spark Rows or dicts) in one transaction. Returns the count."""
    values = [tuple(_to_db_value(row[c]) for c in columns) for row in rows]
    if not values:
        return 0
    with connect() as conn, conn.cursor() as cur:
        for start in range(0, len(values), BATCH_SIZE):
            cur.executemany(sql, values[start : start + BATCH_SIZE])
    # Leaving the "with" block commits; an exception rolls everything back.
    return len(values)


def write_measurements(rows: Iterable[Any]) -> int:
    return _write(INSERT_MEASUREMENTS_SQL, MEASUREMENT_COLUMNS, rows)


def write_kpis(rows: Iterable[Any]) -> int:
    return _write(UPSERT_KPIS_SQL, KPI_COLUMNS, rows)


def write_invalid_measurements(rows: Iterable[Any]) -> int:
    return _write(INSERT_INVALID_SQL, INVALID_COLUMNS, rows)


def batch_writer(write_fn: Callable[[Iterable[Any]], int], name: str):
    """Adapt a write function to Spark's foreachBatch(batch_df, batch_id).

    Each partition is written by the executor that holds it. If a write
    fails, the exception stops the query: the batch is not committed in the
    checkpoint and is replayed at the next start.
    """

    def _write_batch(batch_df, batch_id: int) -> None:
        batch_df.foreachPartition(write_fn)
        logger.info("Batch %s written to TimescaleDB (%s)", batch_id, name)

    return _write_batch
