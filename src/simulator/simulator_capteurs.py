from __future__ import annotations

import random
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterator


@dataclass
class MachineState:
    machine_id: str
    scenario: str = "degradation"
    elapsed_seconds: int = 0

    # Temporally correlated noise: each measurement partly depends on the previous one.
    temperature_noise: float = 0.0
    pressure_noise: float = 0.0
    vibration_noise: float = 0.0

    # "random" scenario only: seconds since the current degradation began,
    # or None while the machine is healthy.
    degradation_elapsed: int | None = None
    maintenance_count: int = 0


class SensorSimulator:
    """
    Industrial sensor simulator.

    Supported scenarios:
      - normal
      - degradation
      - random

    Degradation progresses over simulated time:
      normal -> low -> moderate -> severe -> critical

    In the "random" scenario the machine runs healthy, a degradation starts
    at a random moment, and after some time in "critical" a maintenance
    resets the machine. The cycle repeats indefinitely.
    """

    SCENARIOS = {"normal", "degradation", "random"}

    SEVERITY_LEVELS = [
        (0, "normal"),
        (300, "low"),
        (600, "moderate"),
        (900, "severe"),
        (1200, "critical"),
    ]

    # "random" scenario settings.
    MEAN_HEALTHY_SECONDS = 900  # average healthy time before a degradation starts
    MAINTENANCE_AFTER_SECONDS = 1500  # degradation duration before maintenance

    def __init__(
        self,
        machine_id: str = "PUMP_001",
        scenario: str = "degradation",
        interval_seconds: int = 5,
        seed: int | None = None,
    ):
        if scenario not in self.SCENARIOS:
            raise ValueError(
                "scenario must be one of 'normal', 'degradation' or 'random'"
            )

        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be greater than 0")

        self.interval_seconds = interval_seconds
        self.random = random.Random(seed)

        self.state = MachineState(
            machine_id=machine_id,
            scenario=scenario,
        )

    def _get_severity(self) -> str:
        """Return the current degradation severity."""
        if self.state.scenario == "normal":
            return "normal"

        if self.state.scenario == "random":
            if self.state.degradation_elapsed is None:
                return "normal"
            elapsed = self.state.degradation_elapsed
        else:
            elapsed = self.state.elapsed_seconds

        current_severity = "normal"

        for threshold, severity in self.SEVERITY_LEVELS:
            if elapsed >= threshold:
                current_severity = severity

        return current_severity

    def _get_degradation_factor(self) -> float:
        """Return a value between 0 and 1 representing degradation intensity."""
        severity = self._get_severity()

        degradation_factors = {
            "normal": 0.0,
            "low": 0.2,
            "moderate": 0.4,
            "severe": 0.7,
            "critical": 1.0,
        }

        return degradation_factors[severity]

    def _generate_correlated_noise(
        self,
        previous_value: float,
        scale: float,
    ) -> float:
        """
        Generate smooth noise by retaining part of the previous value
        and adding a small random variation.
        """
        return 0.75 * previous_value + self.random.gauss(0, scale)

    def generate_measurement(self) -> dict:
        """Generate one sensor measurement for the current machine state."""
        severity = self._get_severity()
        degradation_factor = self._get_degradation_factor()

        # Generate temporally correlated sensor noise.
        self.state.temperature_noise = self._generate_correlated_noise(
            self.state.temperature_noise,
            scale=0.25,
        )

        self.state.pressure_noise = self._generate_correlated_noise(
            self.state.pressure_noise,
            scale=0.04,
        )

        self.state.vibration_noise = self._generate_correlated_noise(
            self.state.vibration_noise,
            scale=0.08,
        )

        # Simplified reference values for a running industrial pump.
        temperature = (
            65.0
            + 18.0 * degradation_factor
            + self.state.temperature_noise
        )

        pressure = (
            8.0
            - 1.2 * degradation_factor
            + self.state.pressure_noise
        )

        vibration = (
            2.5
            + 5.0 * degradation_factor
            + self.state.vibration_noise
        )

        # Apply basic physical limits to avoid negative measurements.
        temperature = max(0.0, temperature)
        pressure = max(0.0, pressure)
        vibration = max(0.0, vibration)

        measurement = {
            "machine_id": self.state.machine_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "temperature_c": round(temperature, 2),
            "pressure_bar": round(pressure, 2),
            "vibration_mm_s": round(vibration, 2),
            "operating_state": "running",
            "scenario": self.state.scenario,
            "severity": severity,
            "is_anomaly": severity != "normal",
            "elapsed_seconds": self.state.elapsed_seconds,
            "maintenance_count": self.state.maintenance_count,
        }

        self._advance_time()

        return measurement

    def _advance_time(self) -> None:
        """Move simulated time forward and update the random degradation cycle."""
        self.state.elapsed_seconds += self.interval_seconds

        if self.state.scenario != "random":
            return

        if self.state.degradation_elapsed is None:
            # Healthy: a degradation starts with a small probability at each step.
            onset_probability = self.interval_seconds / self.MEAN_HEALTHY_SECONDS
            if self.random.random() < onset_probability:
                self.state.degradation_elapsed = 0
        else:
            self.state.degradation_elapsed += self.interval_seconds
            if self.state.degradation_elapsed >= self.MAINTENANCE_AFTER_SECONDS:
                # Maintenance: the machine is repaired and becomes healthy again.
                self.state.degradation_elapsed = None
                self.state.maintenance_count += 1

    def stream(
        self,
        duration_seconds: int | None = None,
        realtime: bool = False,
    ) -> Iterator[dict]:
        """
        Generate measurements continuously.

        Args:
            duration_seconds:
                Total simulated duration. None means an infinite stream.
            realtime:
                If True, wait interval_seconds between measurements.
        """
        start_elapsed = self.state.elapsed_seconds

        while (
            duration_seconds is None
            or self.state.elapsed_seconds - start_elapsed < duration_seconds
        ):
            yield self.generate_measurement()

            if realtime:
                time.sleep(self.interval_seconds)


class FleetSimulator:
    """
    Simulate several machines at the same time.

    Each machine has its own independent state and random generator,
    so degradations and maintenances happen at different moments.
    """

    def __init__(
        self,
        machine_ids: list[str],
        scenario: str = "random",
        interval_seconds: int = 5,
        seed: int | None = None,
    ):
        if not machine_ids:
            raise ValueError("at least one machine is required")

        if len(set(machine_ids)) != len(machine_ids):
            raise ValueError("machine ids must be unique")

        self.interval_seconds = interval_seconds
        self.simulators = [
            SensorSimulator(
                machine_id=machine_id,
                scenario=scenario,
                interval_seconds=interval_seconds,
                # Different seed per machine, still reproducible if seed is set.
                seed=None if seed is None else seed + index,
            )
            for index, machine_id in enumerate(machine_ids)
        ]

    def stream(
        self,
        duration_seconds: int | None = None,
        realtime: bool = False,
    ) -> Iterator[dict]:
        """Yield one measurement per machine at each interval."""
        elapsed = 0

        while duration_seconds is None or elapsed < duration_seconds:
            for simulator in self.simulators:
                yield simulator.generate_measurement()

            elapsed += self.interval_seconds

            if realtime:
                time.sleep(self.interval_seconds)

