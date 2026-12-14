# Real-time IoT Streaming Pipeline

A real-time data pipeline that monitors industrial pumps. Simulated sensors
publish measurements (temperature, pressure, vibration). The measurements go
through MQTT and Kafka. Spark validates them and computes per-machine KPIs
over 1-minute windows. TimescaleDB stores everything, and Grafana displays it.

Everything runs in Docker: Docker is the only thing to install.

## Architecture

```
 Simulator ──MQTT──> Mosquitto ──> mqtt_to_kafka ──> Kafka ──> Spark Structured Streaming ──> TimescaleDB ──> Grafana
 (3 pumps)          iot/machines/      (bridge)     sensor-     validation + 1-min KPIs      measurements,    dashboard
                    <id>/measurements               measurements                             KPIs, rejected
                                                                                             messages
```

| Service (`docker-compose.yml`) | Role | Host port |
|---|---|---|
| `sensor_simulator` | Generates one measurement per pump every 5 s and publishes it to MQTT | – |
| `mosquitto` | MQTT broker | 1883 |
| `mqtt_to_kafka` | Reads the MQTT messages, checks the JSON and sends them to Kafka | – |
| `kafka` | Holds the stream in the `sensor-measurements` topic (KRaft mode, no ZooKeeper) | 9092 |
| `spark_processing` | Validates the measurements, computes the KPIs and writes to TimescaleDB | – |
| `timescaledb` | PostgreSQL 17 with the TimescaleDB extension | 5432 |
| `grafana` | Dashboard, already connected to TimescaleDB | 3000 |

## Getting started

Requirements: Docker Desktop (or Docker Engine with Compose v2).

```bash
# 1. Create the configuration file, then set real passwords in it
cp .env.example .env

# 2. Build the images and start the whole stack
docker compose up -d --build

# 3. Check that the 7 containers are running
docker compose ps
```

The first start takes a few minutes while the images download (the Spark
image is about 1 GB). Data shows up in Grafana about 30 s after startup.

### Access

| Interface | Address | Credentials |
|---|---|---|
| Grafana | http://localhost:3000, dashboard **Pipeline IoT industrielle** (folder *IoT Pipeline*) | `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` in `.env` |
| TimescaleDB | `localhost:5432`, database `iot_pipeline` | `POSTGRES_USER` / `POSTGRES_PASSWORD` in `.env` |
| MQTT | `localhost:1883`, no authentication | – |
| Kafka | `localhost:9092` | – |

### Stopping

```bash
docker compose down       # stop the stack, keep the data
docker compose down -v    # stop the stack and delete all data (volumes)
```

## Data

### Measurement message

The simulator publishes this JSON to `iot/machines/<machine_id>/measurements`:

```json
{
  "machine_id": "PUMP_001",
  "timestamp": "2026-12-08T19:08:51.334242+00:00",
  "temperature_c": 64.81,
  "pressure_bar": 8.07,
  "vibration_mm_s": 2.38,
  "operating_state": "running",
  "scenario": "random",
  "severity": "normal",
  "is_anomaly": false,
  "elapsed_seconds": 180,
  "maintenance_count": 0
}
```

`severity` follows the pump's degradation: `normal` → `low` → `moderate` →
`severe` → `critical`. `is_anomaly` is `true` as soon as the severity is no
longer `normal`. In the `random` scenario, a healthy pump starts degrading at
a random moment, then a maintenance resets it.

### TimescaleDB tables

| Table | Content | Key |
|---|---|---|
| `sensor_measurements` (hypertable) | Validated measurements, with their source Kafka position | `(machine_id, time)` |
| `machine_kpis` (hypertable) | Per machine and 1-minute window: average temperature and pressure, max vibration, anomaly count, measurement count | `(machine_id, window_start)` |
| `invalid_measurements` | Rejected messages: raw content and list of errors | `(kafka_topic, kafka_partition, kafka_offset)` |

Applications and dashboards should read the views rather than the tables:

| View | Content |
|---|---|
| `v_latest_measurements` | Latest measurement of each machine (current state of the fleet) |
| `v_machine_kpis` | KPIs with the anomaly rate in % |
| `v_invalid_summary` | Number of rejected messages per hour and per error type |

The scripts in [sql/](sql/) create the schema, and they run **on the first
start only** (empty volume). To apply a schema change, run
`docker compose down -v` (deletes the data), or run the SQL by hand.

Example query, from the host machine:

```bash
docker exec -it timescaledb sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

```sql
-- Anomalies per machine over the last hour
SELECT machine_id, sum(anomaly_count) AS anomalies, sum(measurement_count) AS measurements
FROM machine_kpis
WHERE window_start > now() - interval '1 hour'
GROUP BY machine_id;
```

## Spark processing

The job [src/processing/traitement_kpi.py](src/processing/traitement_kpi.py)
runs three streaming queries on the Kafka topic:

1. **measurements**: writes the valid measurements to `sensor_measurements`;
2. **invalid**: writes the rejected messages to `invalid_measurements`;
3. **kpis**: aggregates per machine over 1-minute windows and writes to `machine_kpis`.
   A window that is still open is rewritten at each batch. Measurements that
   arrive less than 2 minutes late are still counted.

**Validation** ([transformations.py](src/processing/transformations.py)):
each field is first read as text, then converted to its type. A failed
conversion is therefore detected instead of silently becoming `null`. The
error codes are `missing:<field>`, `invalid_type:<field>` and
`invalid_value:<field>`. `machine_id`, `timestamp`, the three measurements,
`severity` and `is_anomaly` are required.

**Recovery after a failure**: each query saves its progress in a checkpoint
(volume `spark_checkpoints`). After a restart or a database outage, Spark
resumes from the last unfinished batch. The writes skip rows that already
exist (`ON CONFLICT`), so a replayed batch creates no duplicates. If the
database is unreachable, the job stops and Docker restarts it automatically
(`restart: unless-stopped`).

The settings are in
[config/spark/spark_config.py](config/spark/spark_config.py), and each one
can be overridden with an environment variable:

| Variable | Default | Role |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka address |
| `KAFKA_TOPIC` | `sensor-measurements` | Topic to read |
| `KPI_WINDOW_DURATION` | `1 minute` | Size of the KPI windows |
| `KPI_WATERMARK_DELAY` | `2 minutes` | Maximum accepted lateness of a measurement |
| `SPARK_TRIGGER_INTERVAL` | `10 seconds` | Micro-batch frequency |
| `SPARK_CHECKPOINT_DIR` | `spark/checkpoints` | Checkpoint folder |

## Simulator settings

The simulator ([src/main.py](src/main.py)) accepts these options. To change
them, add a `command:` line to the `sensor_simulator` service:

| Option | Default | Role |
|---|---|---|
| `--count` | `3` | Number of pumps (`PUMP_001`, `PUMP_002`…) |
| `--machines` | – | Explicit list of machine IDs |
| `--scenario` | `random` | `normal`, `degradation` or `random` |
| `--interval` | `5` | Seconds between two measurements |
| `--seed` | – | Random seed, to replay the same simulation |
| `--duration` | unlimited | Simulation length in seconds |
| `--fast` | off | Do not wait between measurements |

Example: `command: python -m src.main --count 5 --scenario degradation`

## Tests

```bash
# Spark processing and storage (the database must be running for the write test)
docker compose run --rm --no-deps -e RUN_DB_TESTS=1 spark_processing \
  pytest -q tests/test_processing.py

# Simulator and MQTT publishing
docker compose run --rm --no-deps -v ./tests:/app/tests sensor_simulator \
  sh -c "pip install -q pytest && python -m pytest -q tests/test_simulator.py tests/test_ingestion.py"
```

In Git Bash (Windows), prefix these commands with `MSYS_NO_PATHCONV=1`,
otherwise the paths are converted incorrectly.

## Project structure

```
├── docker-compose.yml          # The whole stack
├── dockerfile                  # Image of the simulator and the MQTT → Kafka bridge
├── Dockerfile.spark            # Spark 4.0.1 image (Java 17, Python 3.10, Kafka connector)
├── requirements.txt            # Dependencies of the simulator and the bridge
├── requirements-spark.txt      # Dependencies of the Spark image
├── .env.example                # Template for .env (passwords, ports)
├── config/
│   ├── mqtt/mosquitto.conf
│   ├── spark/spark_config.py
│   └── grafana/                # Data source and dashboard provisioning
├── dashboard/grafana/          # Grafana dashboard (JSON)
├── sql/                        # Tables, hypertables and views
├── src/
│   ├── main.py                 # Simulator entry point
│   ├── simulator/              # Sensor and degradation model
│   ├── ingestion/              # MQTT publishing and MQTT → Kafka bridge
│   ├── processing/             # Schema, validation, KPIs, Spark job
│   └── storage/                # Writes to TimescaleDB
└── tests/
```

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `Name or service not known` in a service's logs | The service is not on the `iot_network` network | Add `networks: [iot_network]` to the service |
| The bridge runs but Kafka stays empty | The MQTT topic it listens to does not match the simulator's | Check `MQTT_SUBSCRIBE_TOPIC` (`iot/machines/+/measurements`) |
| Grafana shows "No data" | Spark has not written yet, or the time range is too old | `docker logs spark-processing`, and pick "Last 30 minutes" |
| A change to the Spark code has no effect | The code is copied into the image, not mounted as a volume | `docker compose up -d --build spark_processing` |
| A SQL change is not applied | The scripts only run on an empty volume | `docker compose down -v`, or run the SQL by hand |
| Changes made in the Grafana UI are missing from the project | They are saved in Grafana, not in the JSON file | Export the dashboard and replace `dashboard/grafana/iot_pipeline.json` |

Logs of a service: `docker logs -f <container>`. For example:
`docker logs -f spark-processing`.
