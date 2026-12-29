"""Appends connection metrics to a CSV file that keeps every run."""
import csv
from dataclasses import asdict, fields
from pathlib import Path

from app.models import ConnectionMetric

COLUMNS = [f.name for f in fields(ConnectionMetric)]


def append_metrics(filepath: str, metrics: list[ConnectionMetric]) -> None:
    """Add one row per attempt. A file with old columns is converted once."""
    if not metrics:
        return
    path = Path(filepath)
    header, old_rows = None, []
    if path.exists():
        with path.open(newline="", encoding="utf-8") as handle:
            reader = csv.DictReader(handle)
            header = reader.fieldnames
            if header != COLUMNS:
                old_rows = list(reader)
    rewrite = header != COLUMNS
    with path.open("w" if rewrite else "a", newline="",
                   encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, COLUMNS, restval="unknown",
                                extrasaction="ignore")
        if rewrite:
            writer.writeheader()
            writer.writerows(old_rows)
        for metric in metrics:
            row = asdict(metric)
            row["connection_time_ms"] = f"{metric.connection_time_ms:.2f}"
            writer.writerow(row)
