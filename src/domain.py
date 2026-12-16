from abc import ABC, abstractmethod
import math
from dataclasses import dataclass, field
from datetime import datetime


class Sensor(ABC):
    def __init__(self, _sensor_id: str, _location: str, _delay_ms: int, _enabled: bool) -> None:
        self._sensor_id = _sensor_id
        self._location = _location
        self._delay_ms = _delay_ms
        self._enabled = _enabled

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
        return

    @abstractmethod
    def evaluate(self, value: float) -> tuple[bool, str | None]:
        """Evaluate a valid reading and return (is_alert, reason)."""


class TemperatureSensor(Sensor):
    def __init__(self, _sensor_id: str, _location: str, _delay_ms: int, _enabled: bool, _min_temp: float, _max_temp: float) -> None:
        super().__init__(_sensor_id, _location, _delay_ms, _enabled)
        self._min_temp = _min_temp
        self._max_temp = _max_temp

    @property
    def sensor_type(self) -> str:
        return "temperature"

    def evaluate(self, value: float) -> tuple[bool, str | None]:
        if not math.isfinite(value):
            raise ValueError(f"Non-finite temperature value: {value}")
        if value < self._min_temp:
            return True, f"temperature_below_min ({value} < {self._min_temp})"
        if value > self._max_temp:
            return True, f"temperature_above_max ({value} > {self._max_temp})"
        return False, None


class HumiditySensor(Sensor):
    def __init__(self, _sensor_id: str, _location: str, _delay_ms: int, _enabled: bool, _min_humidity: float, _max_humidity: float) -> None:
        super().__init__(_sensor_id, _location, _delay_ms, _enabled)
        self._min_humidity = _min_humidity
        self._max_humidity = _max_humidity

    @property
    def sensor_type(self) -> str:
        return "humidity"

    def evaluate(self, value: float) -> tuple[bool, str | None]:
        if not math.isfinite(value):
            raise ValueError(f"Non-finite humidity value: {value}")
        if value < self._min_humidity:
            return True, f"humidity_below_min ({value} < {self._min_humidity})"
        if value > self._max_humidity:
            return True, f"humidity_above_max ({value} > {self._max_humidity})"
        return False, None


class EnergySensor(Sensor):
    def __init__(self, _sensor_id: str, _location: str, _delay_ms: int, _enabled: bool, _max_energy: float) -> None:
        super().__init__(_sensor_id, _location, _delay_ms, _enabled)
        self._max_energy = _max_energy

    @property
    def sensor_type(self) -> str:
        return "energy"

    def evaluate(self, value: float) -> tuple[bool, str | None]:
        if not math.isfinite(value):
            raise ValueError(f"Non-finite energy value: {value}")
        if value > self._max_energy:
            return True, f"energy_above_max ({value} > {self._max_energy})"
        return False, None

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