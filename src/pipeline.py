import csv
import json
import math
from pathlib import Path
from typing import Iterable, Iterator
from datetime import datetime

from src.domain import (
    CollectionReport,
    EnergySensor,
    HumiditySensor,
    ProcessedReading,
    RawReading,
    Sensor,
    SensorFailure,
    SystemConfig,
    TemperatureSensor
)


def load_config(path: Path) -> SystemConfig:
    with path.open("r", encoding="utf-8") as f:
        data = json.load(f)

    if not isinstance(data, dict):
        raise ValueError("Configuration file must contain a JSON object.")

    max_workers = data.get("max_workers")
    if isinstance(max_workers, bool) or not isinstance(max_workers, int) or max_workers <= 0:
        raise ValueError(f"max_workers must be a positive integer, got {max_workers!r}.")

    timeout_seconds = data.get("timeout_seconds")
    if isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, (int, float)) or not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
        raise ValueError(f"timeout_seconds must be a positive integer or float, got {timeout_seconds!r}.")

    thresholds = data.get("thresholds")
    if not isinstance(thresholds, dict):
        raise ValueError(f"thresholds must be a JSON, got {thresholds!r}.")

    validated_thresholds: dict[str, dict[str, float]] = {}

    for sensor_type, required_keys in {
        "temperature": ["min", "max"],
        "humidity": ["min", "max"],
        "energy": ["max"]
    }.items():
        bounds = thresholds.get(sensor_type)
        if not isinstance(bounds, dict):
            raise ValueError(f"Missing or invalid threshold for '{sensor_type}'.")

        parsed_bounds: dict[str, float] = {}
        for key in required_keys:
            value = bounds.get(key)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
                raise ValueError(f"Threshold '{sensor_type}.{key}' must be a finite number, got {value!r}.")
            parsed_bounds[key] = float(value)

        if "min" in parsed_bounds and "max" in parsed_bounds and parsed_bounds["min"] > parsed_bounds["max"]:
            raise ValueError(f"Threshold '{sensor_type}.min' ({parsed_bounds['min']}) cannot exceed 'max' ({parsed_bounds['max']}).")
        
        validated_thresholds[sensor_type] = parsed_bounds

    return SystemConfig(
        max_workers=max_workers,
        timeout_seconds=float(timeout_seconds),
        thresholds=validated_thresholds
    )

def stream_readings(path: Path) -> Iterator[RawReading | SensorFailure]:
    required_columns = {"sensor_id", "timestamp", "value"}

    with path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames or not required_columns.issubset(reader.fieldnames):
            missing = required_columns - set(reader.fieldnames or [])
            raise ValueError(f"Readings CSV missing required columns: {sorted(missing)}")

        for row_num, row in enumerate(reader, start=2):
            sensor_id = (row.get("sensor_id") or "").strip()
            raw_ts = (row.get("timestamp") or "").strip()
            raw_value = (row.get("value") or "").strip()

            if not sensor_id:
                yield SensorFailure(
                    sensor_id="UNKNOWN",
                    timestamp=None,
                    category="invalid_sensor_id",
                    message=f"Row {row_num}: missing sensor_id.",
                )
                continue

            try:
                timestamp = datetime.fromisoformat(raw_ts)
            except ValueError:
                yield SensorFailure(
                    sensor_id=sensor_id,
                    timestamp=None,
                    category="invalid_timestamp",
                    message=f"Row {row_num}: invalid ISO timestamp {raw_ts!r}.",
                )
                continue

            try:
                value = float(raw_value)
                if not math.isfinite(value):
                    raise ValueError(f"Value must be finite, got {value!r}.")
            except ValueError:
                yield SensorFailure(
                    sensor_id=sensor_id,
                    timestamp=timestamp,
                    category="invalid_value",
                    message=f"Row {row_num}: invalid value {raw_value!r}.",
                )
                continue

            yield RawReading(
                sensor_id=sensor_id,
                timestamp=timestamp,
                value=value
            )


class SensorRegistry:

    def __init__(self) -> None:
        self._sensors: dict[str, Sensor] = {}
        self._registration_failures: list[SensorFailure] = []

    def load_from_csv(self, path: Path, config: SystemConfig) -> None:
        pass

    def get_sensor(self, sensor_id: str) -> Sensor | None:
        return self._sensors.get(sensor_id)

    def registration_failures(self) -> list[SensorFailure]:
        return list(self._registration_failures)


class SensorCollector:

    def __init__(self, registry: SensorRegistry, config: SystemConfig) -> None:
        self._registry = registry
        self._config = config

    def _process_single(self, reading: RawReading) -> ProcessedReading | SensorFailure:
        pass

    @staticmethod
    def _build_report(mode: str, 
                      readings: list[ProcessedReading],
                      failures: list[SensorFailure],
                      elapsed_seconds: float) -> CollectionReport:
        pass

    def collect_sequential(self, readings: Iterable[RawReading | SensorFailure]) -> CollectionReport:
        pass

    def collect_concurrent(self, readings: Iterable[RawReading | SensorFailure]) -> CollectionReport:
        pass


class ReportExporter:

    @staticmethod
    def to_json(report: CollectionReport, output_path: Path) -> None:
        pass

    @staticmethod
    def to_csv(report: CollectionReport, output_path: Path) -> None:
        pass