-- Read-only views for the interfaces (Grafana, dashboard app).
-- They hide the storage details: an interface reads a view, not the tables.

-- Last measurement of each machine: current state of the fleet.
CREATE OR REPLACE VIEW v_latest_measurements AS
SELECT DISTINCT ON (machine_id)
    machine_id,
    time,
    temperature_c,
    pressure_bar,
    vibration_mm_s,
    operating_state,
    scenario,
    severity,
    is_anomaly,
    maintenance_count
FROM sensor_measurements
ORDER BY machine_id, time DESC;

-- KPIs of the windows closed or in progress, with the anomaly rate.
CREATE OR REPLACE VIEW v_machine_kpis AS
SELECT
    window_start,
    window_end,
    machine_id,
    avg_temperature_c,
    avg_pressure_bar,
    max_vibration_mm_s,
    anomaly_count,
    measurement_count,
    round((anomaly_count::numeric / measurement_count) * 100, 1) AS anomaly_rate_pct,
    updated_at
FROM machine_kpis;

-- Count of rejected messages per hour and per error.
CREATE OR REPLACE VIEW v_invalid_summary AS
SELECT
    time_bucket(INTERVAL '1 hour', received_at) AS hour,
    e.error,
    count(*) AS message_count
FROM invalid_measurements
CROSS JOIN LATERAL unnest(errors) AS e(error)
GROUP BY 1, 2;
