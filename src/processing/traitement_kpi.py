"""Spark Structured Streaming job: Kafka -> validation -> KPI -> TimescaleDB.

Three streaming queries share the same Kafka source:
  - measurements: valid measurements  -> sensor_measurements
  - invalid:      rejected messages   -> invalid_measurements
  - kpis:         KPIs per window     -> machine_kpis (upsert)

Each query has its own checkpoint, so a restart resumes where it stopped.

Run: python3 -m src.processing.traitement_kpi
"""
from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from config.spark import spark_config as cfg
from src.processing.transformations import (
    compute_kpis,
    parse_kafka_messages,
    split_valid_invalid,
    to_invalid_records,
    to_measurement_records,
    validate_measurements,
)
from src.storage.timescaledb import (
    batch_writer,
    write_invalid_measurements,
    write_kpis,
    write_measurements,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("traitement_kpi")
# py4j logs every Python <-> JVM call at INFO.
logging.getLogger("py4j").setLevel(logging.WARNING)


def create_spark_session() -> SparkSession:
    builder = SparkSession.builder.appName(cfg.APP_NAME).master(cfg.SPARK_MASTER)
    for key, value in cfg.spark_conf().items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_kafka_stream(spark: SparkSession) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", cfg.KAFKA_TOPIC)
        .option("startingOffsets", cfg.KAFKA_STARTING_OFFSETS)
        # Do not stop if the topic was purged or recreated.
        .option("failOnDataLoss", "false")
        .load()
    )


def start_queries(spark: SparkSession) -> list[StreamingQuery]:
    validated = validate_measurements(parse_kafka_messages(read_kafka_stream(spark)))
    valid, invalid = split_valid_invalid(validated)

    def start(df: DataFrame, name: str, writer, output_mode: str = "append") -> StreamingQuery:
        return (
            df.writeStream.queryName(name)
            .outputMode(output_mode)
            .foreachBatch(writer)
            .option("checkpointLocation", f"{cfg.CHECKPOINT_DIR}/{name}")
            .trigger(processingTime=cfg.TRIGGER_INTERVAL)
            .start()
        )

    return [
        start(
            to_measurement_records(valid),
            "measurements",
            batch_writer(write_measurements, "sensor_measurements"),
        ),
        start(
            to_invalid_records(invalid),
            "invalid",
            batch_writer(write_invalid_measurements, "invalid_measurements"),
        ),
        start(
            compute_kpis(valid, cfg.WINDOW_DURATION, cfg.WATERMARK_DELAY),
            "kpis",
            batch_writer(write_kpis, "machine_kpis"),
            output_mode="update",
        ),
    ]


def main() -> None:
    spark = create_spark_session()
    logger.info(
        "Reading %s from %s, checkpoints in %s",
        cfg.KAFKA_TOPIC, cfg.KAFKA_BOOTSTRAP_SERVERS, cfg.CHECKPOINT_DIR,
    )
    queries = start_queries(spark)
    logger.info("Streaming queries started: %s", ", ".join(q.name for q in queries))
    try:
        # Returns or raises as soon as one query stops; the container restart
        # policy then starts the job again from the checkpoints.
        spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
