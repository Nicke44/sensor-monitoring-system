import csv
from datetime import datetime
import json
import math
from pathlib import Path

import pytest

from src.domain import (
    EnergySensor,
    HumiditySensor,
    RawReading,
    SystemConfig,
    TemperatureSensor,
    evaluate_threshold
)
from src.pipeline import (
    ReportExporter,
    SensorCollector,
    SensorRegistry,
    load_config,
    stream_readings
)

def _config(timeout_seconds: float = 0.2) -> SystemConfig:
    return SystemConfig(
        max_workers=4,
        timeout_seconds=timeout_seconds,
        thresholds={
            "temperature": {"min": 0.0, "max": 30.0},
            "humidity": {"min": 20.0, "max": 70.0},
            "energy": {"max": 500.0},
        },
    )

def test_evaluate_threshold_normal_and_alert() -> None:
    assert evaluate_threshold(22.0, 0.0, 30.0) == (False, None)
    assert evaluate_threshold(35.0, 0.0, 30.0) is True
    assert evaluate_threshold(-2.0, 0.0, 30.0) is True

def test_sensor_boundaries_and_non_finite() -> None:
    temp = TemperatureSensor("T01", "Lab-A", 0, True, 0.0, 30.0)
    hum = HumiditySensor("H01", "Lab-A", 0, True, 20.0, 70.0)
    eng = EnergySensor("E01", "Lab-B", 0, True, 500.0)

    assert temp.evaluate(30.0) == (False, None)
    assert hum.evaluate(20.0) == (False, None)
    assert eng.evaluate(500.0) == (False, None)
    assert eng.evaluate(501.0)[0] is True

    with pytest.raises(ValueError):
        evaluate_threshold(math.nan, 0.0, 30.0)

