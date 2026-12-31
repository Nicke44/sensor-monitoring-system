import csv
import json
import math
import time
from pathlib import Path
from typing import Iterable, Iterator
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor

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
        raise ValueError(f"timeout_seconds must be a positive finite number, got {timeout_seconds!r}.")

    thresholds = data.get("thresholds")
    if not isinstance(thresholds, dict):
        raise ValueError(f"thresholds must be a JSON object, got {thresholds!r}.")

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

    @staticmethod
    def _build_sensor(
        sensor_id: str,
        sensor_type: str,
        location: str,
        delay_ms: int,
        enabled: bool,
        bounds: dict[str, float],
    ) -> Sensor:
        # Instantiate the concrete sensor subclass because each type has a different constructor signature.
        match sensor_type:
            case "temperature":
                return TemperatureSensor(
                    sensor_id=sensor_id,
                    location=location,
                    delay_ms=delay_ms,
                    enabled=enabled,
                    min_temp=bounds["min"],
                    max_temp=bounds["max"],
                )
            case "humidity":
                return HumiditySensor(
                    sensor_id=sensor_id,
                    location=location,
                    delay_ms=delay_ms,
                    enabled=enabled,
                    min_humidity=bounds["min"],
                    max_humidity=bounds["max"],
                )
            case "energy":
                return EnergySensor(
                    sensor_id=sensor_id,
                    location=location,
                    delay_ms=delay_ms,
                    enabled=enabled,
                    max_energy=bounds["max"],
                )
            case _:
                raise ValueError(f"Unsupported sensor type: {sensor_type!r}")

    def load_from_csv(self, path: Path, config: SystemConfig) -> None:
        required_columns = {"sensor_id", "sensor_type", "location", "delay_ms", "enabled"}

        with path.open("r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            # Fail fast if the CSV schema itself is missing mandatory columns.
            if not reader.fieldnames or not required_columns.issubset(reader.fieldnames):
                missing = required_columns - set(reader.fieldnames or [])
                raise ValueError(f"Sensors CSV missing required columns: {sorted(missing)}")

            for row_num, row in enumerate(reader, start=2):
                sensor_id = (row.get("sensor_id") or "").strip()
                sensor_type = (row.get("sensor_type") or "").strip().lower()
                location = (row.get("location") or "").strip()
                raw_delay = (row.get("delay_ms") or "0").strip()
                raw_enabled = (row.get("enabled") or "true").strip().lower()

                if not sensor_id:
                    self._registration_failures.append(
                        SensorFailure(
                            sensor_id="UNKNOWN",
                            timestamp=None,
                            category="invalid_sensor_id",
                            message=f"Row {row_num}: missing sensor_id.",
                        )
                    )
                    continue
                
                if sensor_id in self._sensors:
                    self._registration_failures.append(
                        SensorFailure(
                            sensor_id=sensor_id,
                            timestamp=None,
                            category="duplicate_sensor",
                            message=f"Row {row_num}: duplicate sensor_id {sensor_id!r}.",
                        )
                    )
                    continue

                try:
                    delay_ms = int(raw_delay)
                    if delay_ms < 0:
                        raise ValueError("delay_ms must be non-negative")
                except ValueError:
                    self._registration_failures.append(
                        SensorFailure(
                            sensor_id=sensor_id,
                            timestamp=None,
                            category="invalid_delay_ms",
                            message=f"Row {row_num}: invalid delay_ms {raw_delay!r}.",
                        )
                    )
                    continue

                # Strict boolean parsing matching the CSV format ("true" / "false").
                if raw_enabled == "true":
                    enabled = True
                elif raw_enabled == "false":
                    enabled = False
                else:
                    self._registration_failures.append(
                        SensorFailure(
                            sensor_id=sensor_id,
                            timestamp=None,
                            category="invalid_enabled",
                            message=f"Row {row_num}: invalid enabled flag {raw_enabled!r} (expected 'true' or 'false').",
                        )
                    )
                    continue

                # Record a registration failure instead of aborting the whole CSV load.
                bounds = config.thresholds.get(sensor_type)
                if bounds is None:
                    self._registration_failures.append(
                        SensorFailure(
                            sensor_id=sensor_id,
                            timestamp=None,
                            category="unsupported_sensor_type",
                            message=f"Row {row_num}: unsupported sensor type {sensor_type!r}.",
                        )
                    )
                    continue

                self._sensors[sensor_id] = self._build_sensor(
                    sensor_id=sensor_id,
                    sensor_type=sensor_type,
                    location=location,
                    delay_ms=delay_ms,
                    enabled=enabled,
                    bounds=bounds,
                )

    def get_sensor(self, sensor_id: str) -> Sensor | None:
        return self._sensors.get(sensor_id)

    def registration_failures(self) -> list[SensorFailure]:
        return list(self._registration_failures)


class SensorCollector:

    def __init__(self, registry: SensorRegistry, config: SystemConfig) -> None:
        self._registry = registry
        self._config = config

    def _process_single(self, reading: RawReading) -> ProcessedReading | SensorFailure:
        """Simulate I/O and evaluate threshold rules for a single raw reading."""
        sensor = self._registry.get_sensor(reading.sensor_id)
        if sensor is None:
            return SensorFailure(
                sensor_id=reading.sensor_id,
                timestamp=reading.timestamp,
                category="unknown_sensor",
                message=f"Sensor {reading.sensor_id!r} is not registered.",
            )

        if not sensor.enabled:
            return SensorFailure(
                sensor_id=reading.sensor_id,
                timestamp=reading.timestamp,
                category="sensor_disabled",
                message=f"Sensor {reading.sensor_id!r} is disabled.",
            )

        sensor.simulate_io()
        is_alert, alert_reason = sensor.evaluate(reading.value)

        return ProcessedReading(
            sensor_id=reading.sensor_id,
            sensor_type=sensor.sensor_type,
            location=sensor.location,
            timestamp=reading.timestamp,
            value=reading.value,
            status="alert" if is_alert else "ok",
            alert_reason=alert_reason,
        )

    @staticmethod
    def _build_report(
        mode: str,
        readings: list[ProcessedReading],
        failures: list[SensorFailure],
        elapsed_seconds: float,
    ) -> CollectionReport:
        # Extract alert records separately so callers can inspect alerts without re-filtering.
        sorted_readings = sorted(readings, key=lambda r: (r.timestamp, r.sensor_id))
        sorted_alerts = [r for r in sorted_readings if r.status == "alert"]
        sorted_failures = sorted(failures, key=lambda f: (f.timestamp is None, f.timestamp or datetime.min, f.sensor_id, f.category))
        
        healthy_count = sum(1 for r in sorted_readings if r.status == "ok")
        alert_count = len(sorted_alerts)
        skipped_count = sum(1 for f in sorted_failures if f.category == "sensor_disabled")
        failed_count = len(sorted_failures) - skipped_count

        # Build a flat summary dictionary matching the CollectionReport contract.
        summary_counts = {
            "total": len(sorted_readings) + len(sorted_failures),
            "healthy": healthy_count,
            "alert": alert_count,
            "failed": failed_count,
            "skipped": skipped_count,
        }

        # Copy lists defensively so later mutations outside the report cannot corrupt it.
        return CollectionReport(
            mode=mode,
            readings=sorted_readings,
            alerts=sorted_alerts,
            failures=sorted_failures,
            counts=summary_counts,
            elapsed_seconds=elapsed_seconds,
        )

    def collect_sequential(self, readings: Iterable[RawReading | SensorFailure]) -> CollectionReport:
        start = time.perf_counter()
        processed: list[ProcessedReading] = []
        failures: list[SensorFailure] = self._registry.registration_failures()

        for item in readings:
            # Preserve upstream parsing failures without re-processing them.
            if isinstance(item, SensorFailure):
                failures.append(item)
                continue

            try:
                item_start = time.perf_counter()
                result = self._process_single(item)
                if time.perf_counter() - item_start > self._config.timeout_seconds:
                    failures.append(
                        SensorFailure(
                            sensor_id=item.sensor_id,
                            timestamp=item.timestamp,
                            category="timeout",
                            message=f"Processing timed out after {self._config.timeout_seconds}s.",
                        )
                    )
                    continue
            except Exception as exc:
                # Keep processing remaining readings even if one raises unexpectedly.
                failures.append(
                    SensorFailure(
                        sensor_id=item.sensor_id,
                        timestamp=item.timestamp,
                        category="processing_error",
                        message=f"Unexpected error for {item.sensor_id!r}: {exc}",
                    )
                )
            else:
                if isinstance(result, SensorFailure):
                    failures.append(result)
                else:
                    processed.append(result)

        elapsed = time.perf_counter() - start
        return self._build_report("sequential", processed, failures, elapsed)

    def collect_concurrent(self, readings: Iterable[RawReading | SensorFailure]) -> CollectionReport:
        start = time.perf_counter()
        processed: list[ProcessedReading] = []
        failures: list[SensorFailure] = self._registry.registration_failures()
        raw_readings: list[RawReading] = []

        # Separate upstream parsing failures from valid raw readings to process.
        for item in readings:
            if isinstance(item, SensorFailure):
                failures.append(item)
            else:
                raw_readings.append(item)

        executor = ThreadPoolExecutor(max_workers=self._config.max_workers)
        timed_out = False

        try:
            # Submit all readings to the thread pool while preserving input order.
            futures = [
                (executor.submit(self._process_single, reading), reading)
                for reading in raw_readings
            ]

            for future, reading in futures:
                try:
                    result = future.result(timeout=self._config.timeout_seconds)
                except TimeoutError:
                    timed_out = True
                    future.cancel()
                    failures.append(
                        SensorFailure(
                            sensor_id=reading.sensor_id,
                            timestamp=reading.timestamp,
                            category="timeout",
                            message=f"Processing timed out after {self._config.timeout_seconds}s.",
                        )
                    )
                except Exception as exc:
                    # Record unexpected runtime errors without stopping the remaining readings.
                    failures.append(
                        SensorFailure(
                            sensor_id=reading.sensor_id,
                            timestamp=reading.timestamp,
                            category="processing_error",
                            message=f"Unexpected error for {reading.sensor_id!r}: {exc}",
                        )
                    )
                else:
                    if isinstance(result, SensorFailure):
                        failures.append(result)
                    else:
                        processed.append(result)
        finally:
            # Avoid hanging on timed-out worker threads when exiting.
            executor.shutdown(wait=not timed_out, cancel_futures=timed_out)

        elapsed = time.perf_counter() - start
        return self._build_report("concurrent", processed, failures, elapsed)


class ReportExporter:
    """Export a CollectionReport to JSON or CSV with consistent formatting."""

    @staticmethod
    def _serialize_reading(item: ProcessedReading) -> dict[str, object]:
        return {
            "sensor_id": item.sensor_id,
            "sensor_type": item.sensor_type,
            "location": item.location,
            "timestamp": item.timestamp.isoformat(),
            "value": item.value,
            "status": item.status,
            "alert_reason": item.alert_reason,
        }

    @staticmethod
    def to_json(report: CollectionReport, output_path: Path) -> None:
        """Write a CollectionReport as formatted JSON using explicit dicts.

        Creates missing parent directories automatically and formats
        timestamps as ISO-8601 strings (preserving None for failures without
        a timestamp).
        """
        output_path.parent.mkdir(parents=True, exist_ok=True)

        payload = {
            "mode": report.mode,
            "elapsed_seconds": report.elapsed_seconds,
            "counts": dict(report.counts),
            "readings": [
                ReportExporter._serialize_reading(item)
                for item in report.readings
            ],
            "alerts": [
                ReportExporter._serialize_reading(item)
                for item in report.alerts
            ],
            "failures": [
                {
                    "sensor_id": err.sensor_id,
                    "timestamp": err.timestamp.isoformat() if err.timestamp is not None else None,
                    "category": err.category,
                    "message": err.message,
                }
                for err in report.failures
            ],
        }

        with output_path.open("w", encoding="utf-8", newline="\n") as f:
            json.dump(payload, f, indent=2)

    @staticmethod
    def to_csv(report: CollectionReport, output_path: Path) -> None:
        """Write readings and failures from a CollectionReport into a single CSV.

        Creates missing parent directories automatically and unifies processed
        readings (including alerts) and failures under a single schema using
        ``record_type`` ('reading' or 'failure') and ISO-8601 timestamps.
        """
        output_path.parent.mkdir(parents=True, exist_ok=True)

        fieldnames = [
            "record_type",
            "sensor_id",
            "sensor_type",
            "location",
            "timestamp",
            "value",
            "status",
            "alert_reason",
            "category",
            "message",
        ]

        with output_path.open("w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()

            for item in report.readings:
                writer.writerow(
                    {
                        "record_type": "reading",
                        "sensor_id": item.sensor_id,
                        "sensor_type": item.sensor_type,
                        "location": item.location,
                        "timestamp": item.timestamp.isoformat(),
                        "value": item.value,
                        "status": item.status,
                        "alert_reason": item.alert_reason or "",
                        "category": "",
                        "message": "",
                    }
                )

            for err in report.failures:
                writer.writerow(
                    {
                        "record_type": "failure",
                        "sensor_id": err.sensor_id,
                        "sensor_type": "",
                        "location": "",
                        "timestamp": err.timestamp.isoformat() if err.timestamp is not None else "",
                        "value": "",
                        "status": "failure",
                        "alert_reason": "",
                        "category": err.category,
                        "message": err.message,
                    }
                )