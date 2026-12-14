"""Spark Structured Streaming settings.

Every value can be overridden with an environment variable so the same code
runs in Docker (defaults) and on a developer machine.
"""
from __future__ import annotations

import os

# Must match the Spark distribution of the Docker image (apache/spark:4.0.1).
SPARK_VERSION = "4.0.1"
SCALA_BINARY_VERSION = "2.13"
KAFKA_CONNECTOR_PACKAGE = (
    f"org.apache.spark:spark-sql-kafka-0-10_{SCALA_BINARY_VERSION}:{SPARK_VERSION}"
)

APP_NAME = os.getenv("SPARK_APP_NAME", "iot-kpi-processing")
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
# Few partitions: the volume is small, the default (200) only adds overhead.
SHUFFLE_PARTITIONS = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
# Where Ivy caches the Kafka connector jars (pre-filled in the Docker image).
IVY_DIR = os.getenv("SPARK_IVY_DIR", "")

# Kafka source
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "sensor-measurements")
KAFKA_STARTING_OFFSETS = os.getenv("KAFKA_STARTING_OFFSETS", "earliest")

# How often each streaming query processes a micro-batch.
TRIGGER_INTERVAL = os.getenv("SPARK_TRIGGER_INTERVAL", "10 seconds")

# Streaming state, needed to resume after a restart.
CHECKPOINT_DIR = os.getenv("SPARK_CHECKPOINT_DIR", "spark/checkpoints")

# KPI windows
WINDOW_DURATION = os.getenv("KPI_WINDOW_DURATION", "1 minute")
# How late a measurement may arrive and still be counted in its window.
WATERMARK_DELAY = os.getenv("KPI_WATERMARK_DELAY", "2 minutes")


def spark_conf() -> dict[str, str]:
    """Spark settings to apply on the SparkSession builder."""
    conf = {
        "spark.jars.packages": KAFKA_CONNECTOR_PACKAGE,
        "spark.sql.shuffle.partitions": str(SHUFFLE_PARTITIONS),
        "spark.sql.session.timeZone": "UTC",
    }
    if IVY_DIR:
        conf["spark.jars.ivy"] = IVY_DIR
    return conf
