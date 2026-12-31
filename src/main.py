import argparse
from pathlib import Path
import sys

from src.domain import CollectionReport
from src.pipeline import (
    ReportExporter,
    SensorCollector,
    SensorRegistry,
    load_config,
    stream_readings,
)

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run sequential and/or concurrent sensor monitoring pipeline.",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=Path("data/shared/config.json"),
        help="Path to configuration JSON file.",
    )
    parser.add_argument(
        "--sensors",
        type=Path,
        default=Path("data/shared/sensors.csv"),
        help="Path to sensors definition CSV file.",
    )
    parser.add_argument(
        "--readings",
        type=Path,
        default=Path("data/shared/readings.csv"),
        help="Path to sensor readings CSV file.",
    )
    parser.add_argument(
        "--mode",
        choices=("sequential", "concurrent", "both"),
        default="both",
        help="Execution mode.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("output"),
        help="Directory where JSON/CSV reports will be saved.",
    )
    parser.add_argument(
        "--format",
        choices=["json", "csv", "both"],
        default="both",
        help="Export format for generated reports.",
    )
    return parser.parse_args()

def _export_report(report: CollectionReport, output_dir: Path, fmt: str) -> None:
    if fmt in ("json", "both"):
        ReportExporter.to_json(report, output_dir / f"report_{report.mode}.json")
    if fmt in ("csv", "both"):
        ReportExporter.to_csv(report, output_dir / f"report_{report.mode}.csv")

def _print_summary(report: CollectionReport) -> None:
    c = report.counts
    print(
        f"[{report.mode}] elapsed={report.elapsed_seconds:.3f}s | "
        f"total={c['total']} healthy={c['healthy']} alert={c['alert']} "
        f"failed={c['failed']} skipped={c['skipped']}"
    )

def _reports_equivalent(seq: CollectionReport, conc: CollectionReport) -> bool:
    return (
        seq.readings == conc.readings
        and seq.alerts == conc.alerts
        and seq.failures == conc.failures
        and seq.counts == conc.counts
    )

def main() -> None:
    args = parse_args()

    config = load_config(args.config)
    registry = SensorRegistry()
    registry.load_from_csv(args.sensors, config)
    collector = SensorCollector(registry, config)

    raw_items = (
        list(stream_readings(args.readings))
        if args.mode == "both"
        else stream_readings(args.readings)
    )

    seq_report: CollectionReport | None = None
    conc_report: CollectionReport | None = None

    if args.mode in ("sequential", "both"):
        seq_report = collector.collect_sequential(raw_items)
        _print_summary(seq_report)
        _export_report(seq_report, args.output_dir, args.format)

    if args.mode in ("concurrent", "both"):
        conc_report = collector.collect_concurrent(raw_items)
        _print_summary(conc_report)
        _export_report(conc_report, args.output_dir, args.format)

    if seq_report is not None and conc_report is not None:
        equivalent = _reports_equivalent(seq_report, conc_report)
        speedup = (
            seq_report.elapsed_seconds / conc_report.elapsed_seconds
            if conc_report.elapsed_seconds > 0
            else 0.0
        )
        print(f"Equivalence check: {'PASS' if equivalent else 'FAIL'}")
        print(f"Speedup (sequential vs concurrent): {speedup:.2f}x")
        if not equivalent:
            return 1

    return 0

if __name__ == "__main__":
    sys.exit(main())