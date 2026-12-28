import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

BATCH = json.loads(
    (ROOT / "config/athena_table_definitions.json").read_text()
)

STREAM = json.loads(
    (ROOT / "config/athena_stream_table_definitions.json").read_text()
)

EXPECTED_COLUMNS = {
    "event_id": "string",
    "event_type": "string",
    "event_timestamp": "timestamp",
    "ingestion_time": "timestamp",
    "order_id": "string",
    "source": "string",
    "payload_json": "string",
}


def test_existing_six_tables_preserved():
    assert {table["name"] for table in BATCH} == {
        "orders",
        "payments",
        "inventory_events",
        "delivery_events",
        "customers",
        "data_quality",
    }


def test_streaming_schema():
    assert len(STREAM) == 1
    assert STREAM[0]["name"] == "stream_events"

    columns = {
        column["Name"]: column["Type"]
        for column in STREAM[0]["columns"]
    }

    assert columns == EXPECTED_COLUMNS


def test_streaming_partition():
    assert STREAM[0]["partition_keys"] == [
        {"Name": "event_date", "Type": "date"}
    ]


def test_streaming_storage_location():
    config = json.loads(
        (ROOT / "config/analytics_config.json").read_text()
    )

    bucket = config["aws"]["bucket"]

    assert STREAM[0]["location"] == (
        f"s3://{bucket}/curated/stream_events/"
    )


def test_business_queries_remain_independent():
    for name in [
        "daily_sales",
        "top_products",
        "payment_reconciliation",
        "inventory_analysis",
        "delivery_analysis",
        "data_quality",
    ]:
        sql = (ROOT / "sql" / f"{name}.sql").read_text().lower()
        assert "stream_events" not in sql


def test_streaming_monitoring_query_contract():
    sql = (
        ROOT / "sql/streaming_monitoring.sql"
    ).read_text().lower()

    for field in [
        "total_events",
        "unique_events",
        "duplicate_events",
        "missing_event_ids",
        "missing_timestamps",
        "negative_latency_events",
        "avg_ingestion_latency_seconds",
        "event_freshness_seconds",
    ]:
        assert field in sql

    assert "from metromart_catalog.stream_events" in sql


def test_registration_configuration_arguments():
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "src.catalog.register_curated_tables",
            "--help",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    )

    assert "--definitions" in result.stdout
    assert "--plan-name" in result.stdout
    assert "--apply" in result.stdout
