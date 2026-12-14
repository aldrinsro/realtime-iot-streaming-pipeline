-- Tables of the IoT pipeline.
-- Run once by the TimescaleDB container on its first start (empty volume).

-- Validated measurements, one row per message received from Kafka.
-- The primary key makes writes idempotent: a batch replayed by Spark after a
-- restart inserts nothing new (ON CONFLICT DO NOTHING).
CREATE TABLE IF NOT EXISTS sensor_measurements (
    time              TIMESTAMPTZ      NOT NULL,
    machine_id        TEXT             NOT NULL,
    temperature_c     DOUBLE PRECISION NOT NULL,
    pressure_bar      DOUBLE PRECISION NOT NULL,
    vibration_mm_s    DOUBLE PRECISION NOT NULL,
    operating_state   TEXT,
    scenario          TEXT,
    severity          TEXT             NOT NULL
        CHECK (severity IN ('normal', 'low', 'moderate', 'severe', 'critical')),
    is_anomaly        BOOLEAN          NOT NULL,
    elapsed_seconds   INTEGER,
    maintenance_count INTEGER,
    -- Kafka position of the source message, to trace a row back to it.
    kafka_partition   INTEGER          NOT NULL,
    kafka_offset      BIGINT           NOT NULL,
    ingested_at       TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (machine_id, time)
);

-- Queries on anomalies only (dashboards, alerts).
CREATE INDEX IF NOT EXISTS idx_measurements_anomalies
    ON sensor_measurements (time DESC, machine_id)
    WHERE is_anomaly;

-- KPIs per machine and time window, computed by Spark.
-- A window still open is rewritten at each Spark trigger (upsert on the key).
CREATE TABLE IF NOT EXISTS machine_kpis (
    window_start       TIMESTAMPTZ      NOT NULL,
    window_end         TIMESTAMPTZ      NOT NULL,
    machine_id         TEXT             NOT NULL,
    avg_temperature_c  DOUBLE PRECISION NOT NULL,
    avg_pressure_bar   DOUBLE PRECISION NOT NULL,
    max_vibration_mm_s DOUBLE PRECISION NOT NULL,
    anomaly_count      INTEGER          NOT NULL CHECK (anomaly_count >= 0),
    measurement_count  INTEGER          NOT NULL CHECK (measurement_count > 0),
    updated_at         TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (machine_id, window_start),
    CHECK (window_end > window_start)
);

-- Messages rejected by validation: kept with their raw content and the
-- reasons, so nothing is lost silently.
CREATE TABLE IF NOT EXISTS invalid_measurements (
    kafka_topic     TEXT        NOT NULL,
    kafka_partition INTEGER     NOT NULL,
    kafka_offset    BIGINT      NOT NULL,
    received_at     TIMESTAMPTZ NOT NULL,
    machine_id      TEXT,
    raw_value       TEXT,
    errors          TEXT[]      NOT NULL,
    stored_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (kafka_topic, kafka_partition, kafka_offset)
);

CREATE INDEX IF NOT EXISTS idx_invalid_received_at
    ON invalid_measurements (received_at DESC);
