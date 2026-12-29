"""Tests for NAT classification and the accumulating CSV file."""
import csv

from app.metrics_csv import append_metrics
from app.models import ConnectionMetric
from app.network.nat import classify


def test_nat_classification():
    local = ("192.168.1.5", 5000)
    assert classify(local, []) == "blocked"
    assert classify(local, [local, local]) == "open"
    assert classify(local, [("1.1.1.1", 7), ("1.1.1.1", 7)]) == "cone"
    assert classify(local, [("1.1.1.1", 7), ("1.1.1.1", 8)]) == "symmetric"


def test_rows_accumulate_and_old_rows_are_kept(tmp_path):
    path = tmp_path / "m.csv"
    path.write_text("timestamp,room_id\nold,r0\n", encoding="utf-8")
    metric = ConnectionMetric("t", "r", 1, 2, 3.0, "success", "", "host",
                              "cone", "symmetric")
    append_metrics(str(path), [metric])
    append_metrics(str(path), [metric])
    with path.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert [r["room_id"] for r in rows] == ["r0", "r", "r"]
    assert rows[0]["local_nat_type"] == "unknown"
    assert rows[2]["remote_nat_type"] == "symmetric"
