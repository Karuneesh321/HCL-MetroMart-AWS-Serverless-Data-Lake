"""Convert MetroMart quality JSON reports into curated Parquet."""

import argparse
import json
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


SCHEMA = pa.schema([
    ("run_id", pa.string()),
    ("source", pa.string()),
    ("timestamp", pa.string()),
    ("input_count", pa.int64()),
    ("accepted_count", pa.int64()),
    ("rejected_count", pa.int64()),
    ("duplicate_count", pa.int64()),
    ("total_quarantined", pa.int64()),
    ("quality_score_percent", pa.float64()),
    ("rejection_rate_percent", pa.float64()),
    ("reconciliation_difference", pa.int64()),
    ("reconciliation_status", pa.string()),
    ("rejection_breakdown", pa.map_(pa.string(), pa.int64()))
])


def convert_reports(input_dir, output_dir):
    files = sorted(Path(input_dir).rglob("*.json"))

    if not files:
        raise FileNotFoundError("No quality JSON reports found")

    records = []
    seen = set()

    for path in files:
        report = json.loads(path.read_text())

        record = {
            field.name: report[field.name]
            for field in SCHEMA
        }

        key = (record["run_id"], record["source"])

        if key in seen:
            raise ValueError(f"Duplicate quality report: {key}")

        seen.add(key)

        datetime.fromisoformat(
            record["timestamp"].replace("Z", "+00:00")
        )

        expected_quarantined = (
            record["rejected_count"] +
            record["duplicate_count"]
        )

        if expected_quarantined != record["total_quarantined"]:
            raise ValueError(
                f"Quarantine count mismatch: {path.name}"
            )

        expected_difference = (
            record["input_count"] -
            record["accepted_count"] -
            record["total_quarantined"]
        )

        if expected_difference != record["reconciliation_difference"]:
            raise ValueError(
                f"Reconciliation mismatch: {path.name}"
            )

        record["rejection_breakdown"] = list(
            record["rejection_breakdown"].items()
        )

        records.append(record)
        print("Validated:", path.name)

    table = pa.Table.from_pylist(records, schema=SCHEMA)

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    output = output_dir / "quality_reports.parquet"

    pq.write_table(
        table,
        output,
        compression="snappy"
    )

    print("Converted reports:", len(records))
    print("Output:", output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument("input_dir")
    parser.add_argument("output_dir")

    args = parser.parse_args()

    convert_reports(args.input_dir, args.output_dir)
