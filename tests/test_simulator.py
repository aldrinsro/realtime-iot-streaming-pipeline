import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.simulator.simulator_capteurs import SensorSimulator


def test_measurement_contains_expected_fields():
    simulator = SensorSimulator(seed=42)

    measurement = simulator.generate_measurement()

    expected_fields = {
        "machine_id",
        "timestamp",
        "temperature_c",
        "pressure_bar",
        "vibration_mm_s",
        "operating_state",
        "scenario",
        "severity",
        "is_anomaly",
        "elapsed_seconds",
    }

    assert expected_fields.issubset(measurement.keys())


def test_degradation_progresses_through_severity_levels():
    simulator = SensorSimulator(
        scenario="degradation",
        interval_seconds=300,
        seed=42,
    )

    severity_levels = [
        simulator.generate_measurement()["severity"]
        for _ in range(5)
    ]

    assert severity_levels == [
        "normal",
        "low",
        "moderate",
        "severe",
        "critical",
    ]


def test_normal_scenario_remains_normal():
    simulator = SensorSimulator(
        scenario="normal",
        interval_seconds=300,
        seed=42,
    )

    for _ in range(5):
        measurement = simulator.generate_measurement()

        assert measurement["severity"] == "normal"
        assert measurement["is_anomaly"] is False


def test_elapsed_time_increases_by_interval():
    simulator = SensorSimulator(
        interval_seconds=10,
        seed=42,
    )

    first_measurement = simulator.generate_measurement()
    second_measurement = simulator.generate_measurement()

    assert first_measurement["elapsed_seconds"] == 0
    assert second_measurement["elapsed_seconds"] == 10


def test_degradation_affects_sensor_measurements():
    simulator = SensorSimulator(
        scenario="degradation",
        interval_seconds=300,
        seed=42,
    )

    measurements = [
        simulator.generate_measurement()
        for _ in range(5)
    ]

    first_measurement = measurements[0]
    critical_measurement = measurements[4]

    assert (
        critical_measurement["temperature_c"]
        > first_measurement["temperature_c"]
    )

    assert (
        critical_measurement["vibration_mm_s"]
        > first_measurement["vibration_mm_s"]
    )

    assert (
        critical_measurement["pressure_bar"]
        < first_measurement["pressure_bar"]
    )