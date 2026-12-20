# Alternative JSON Export Using `dataclasses.asdict()`

In `ReportExporter.to_json`, the primary implementation builds explicit dictionaries for `readings`, `alerts`, and `failures`. An alternative is to use `dataclasses.asdict()` to serialize dataclass instances into dictionaries and override `timestamp` with an ISO-8601 string.

## Example Implementation

```python
from dataclasses import asdict
import json
from pathlib import Path


def export_report_json_with_asdict(report: CollectionReport, output_path: Path) -> None:
    """Serialize a CollectionReport to JSON using dataclasses.asdict()."""
    output_path.parent.mkdir(parents=True, exist_ok=True)

    payload = {
        "mode": report.mode,
        "elapsed_seconds": report.elapsed_seconds,
        "counts": dict(report.counts),
        "readings": [
            {**asdict(item), "timestamp": item.timestamp.isoformat()}
            for item in report.readings
        ],
        "alerts": [
            {**asdict(item), "timestamp": item.timestamp.isoformat()}
            for item in report.alerts
        ],
        "failures": [
            {
                **asdict(err),
                "timestamp": err.timestamp.isoformat() if err.timestamp is not None else None,
            }
            for err in report.failures
        ],
    }

    with output_path.open("w", encoding="utf-8", newline="\n") as handle:
        json.dump(payload, handle, indent=2)

```

## How It Works

asdict(item) recursively converts a dataclass instance (such as ProcessedReading or SensorFailure) into a plain dict. Dictionary unpacking with "timestamp": ... replaces the datetime object (or None) with an ISO-8601 string so json.dump() can serialize it.

### Trade-offs vs. Explicit Dictionaries

Pros: Less boilerplate; new fields added to a dataclass appear in the JSON output automatically unless explicitly filtered.

Cons: Less obvious schema at the call site; performs a recursive deep copy (copy.deepcopy) on nested values, which adds overhead on large reports.

Best fit: Projects where dataclass schemas evolve frequently and report sizes are moderate. For fixed CSV pipelines with strict output contracts, explicit dictionaries are often easier to audit.