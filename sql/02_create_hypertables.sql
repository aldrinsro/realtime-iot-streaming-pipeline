-- TimescaleDB: time-partitioned storage for the time-series tables.

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- One chunk per day of measurements. TimescaleDB adds an index on time DESC.
SELECT create_hypertable(
    'sensor_measurements',
    by_range('time', INTERVAL '1 day'),
    if_not_exists => TRUE
);

-- KPIs are ~60x fewer rows than measurements: one chunk per week.
SELECT create_hypertable(
    'machine_kpis',
    by_range('window_start', INTERVAL '7 days'),
    if_not_exists => TRUE
);

-- invalid_measurements stays a regular table: low volume, read by offset.
