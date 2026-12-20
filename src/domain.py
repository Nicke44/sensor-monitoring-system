from abc import ABC, abstractmethod
import math
import time
from dataclasses import dataclass
from datetime import datetime


def evaluate_threshold(value: float, min_value: float | None=None, max_value: float | None=None) -> tuple[bool, str | None]:
    if not math.isfinite(value):
        raise ValueError(f"Non-finite value: {value}")
    if min_value is not None and value < min_value:
        return True, f"value_below_min ({value} < {min_value})"
    if max_value is not None and value > max_value:
        return True, f"value_above_max ({value} > {max_value})"
    return False, None


class Sensor(ABC):
    def __init__(self, sensor_id: str, location: str, delay_ms: int, enabled: bool) -> None:
        if delay_ms < 0:
            raise ValueError(f"delay_ms must be non-negative, got {delay_ms}")
        self._sensor_id = sensor_id
        self._location = location
        self._delay_ms = delay_ms
        self._enabled = enabled

    @property
    def sensor_id(self) -> str:
        return self._sensor_id

    @property
    def location(self) -> str:
        return self._location

    @property
    def delay_ms(self) -> int:
        return self._delay_ms

    @property
    def enabled(self) -> bool:
        return self._enabled

    @property
    @abstractmethod
    def sensor_type(self) -> str:
        """Return the sensor type ('temperature', 'humidity', 'energy')."""

    def simulate_io(self) -> None:
        if self._delay_ms > 0:
            time.sleep(self._delay_ms / 1000.0)

    @abstractmethod
    def evaluate(self, value: float) -> tuple[bool, str | None]:
        """Evaluate a valid reading and return (is_alert, reason)."""


class TemperatureSensor(Sensor):
    def __init__(self, sensor_id: str, location: str, delay_ms: int, enabled: bool, min_temp: float, max_temp: float) -> None:
        super().__init__(sensor_id, location, delay_ms, enabled)
        self._min_temp = min_temp
        self._max_temp = max_temp

    @property
    def sensor_type(self) -> str:
        return "temperature"

    def evaluate(self, value: float) -> tuple[bool, str | None]:
        return evaluate_threshold(value, self._min_temp, self._max_temp)


class HumiditySensor(Sensor):
    def __init__(self, sensor_id: str, location: str, delay_ms: int, enabled: bool, min_humidity: float, max_humidity: float) -> None:
        super().__init__(sensor_id, location, delay_ms, enabled)
        self._min_humidity = min_humidity
        self._max_humidity = max_humidity

    @property
    def sensor_type(self) -> str:
        return "humidity"

    def evaluate(self, value: float) -> tuple[bool, str | None]:
        return evaluate_threshold(value, self._min_humidity, self._max_humidity)


class EnergySensor(Sensor):
    def __init__(self, sensor_id: str, location: str, delay_ms: int, enabled: bool, max_energy: float) -> None:
        super().__init__(sensor_id, location, delay_ms, enabled)
        self._max_energy = max_energy

    @property
    def sensor_type(self) -> str:
        return "energy"

    def evaluate(self, value: float) -> tuple[bool, str | None]:
        return evaluate_threshold(value, None, self._max_energy)


@dataclass(frozen=True)
class SystemConfig:
    max_workers: int
    timeout_seconds: float
    thresholds: dict[str, dict[str, float]]


@dataclass(frozen=True)
class RawReading:
    sensor_id: str
    timestamp: datetime
    value: float


@dataclass(frozen=True)
class SensorFailure:
    sensor_id: str
    timestamp: datetime | None
    category: str
    message: str


@dataclass(frozen=True)
class ProcessedReading:
    sensor_id: str
    sensor_type: str
    location: str
    timestamp: datetime
    value: float
    status: str
    alert_reason: str | None = None


@dataclass(frozen=True)
class CollectionReport:
    mode: str
    readings: list[ProcessedReading]
    alerts: list[ProcessedReading]
    failures: list[SensorFailure]
    counts: dict[str, int]
    elapsed_seconds: float