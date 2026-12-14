raffinerie-iot/
│
├── docker-compose.yml
├── .env
├── .gitignore
├── README.md
├── requirements.txt
│
├── config/
│   ├── mqtt/
│   │   └── mosquitto.conf
│   │
│   ├── kafka/
│   │   └── kafka_config.py
│   │
│   └── spark/
│       └── spark_config.py
│
├── src/
│   │
│   ├── simulator/
│   │   ├── __init__.py
│   │   └── simulateur_capteurs.py
│   │
│   ├── ingestion/
│   │   ├── __init__.py
│   │   └── mqtt_to_kafka.py
│   │
│   ├── processing/
│   │   ├── __init__.py
│   │   ├── traitement_kpi.py
│   │   ├── schemas.py
│   │   └── transformations.py
│   │
│   └── storage/
│       ├── __init__.py
│       ├── timescaledb.py
│       └── minio.py
│
├── sql/
│   ├── 01_create_tables.sql
│   └── 02_create_hypertables.sql
│
├── dashboards/
│   └── grafana/
│       └── dashboard.json
│
├── volumes/
│   ├── mqtt/
│   ├── minio/
│   └── timescaledb/
│
├── tests/
│   ├── test_simulator.py
│   ├── test_ingestion.py
│   └── test_processing.py
│
├── docs/
│   ├── architecture.md
│   └── rapport_projet.md
│
└── spark/
    └── logs/
