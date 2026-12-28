
import json

from datetime import date

import pytest
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from src.transformation.stream_transformation import (
    run_stream_pipeline
)


EXPECTED_COLUMNS = {
    "event_id",
    "event_type",
    "event_timestamp",
    "ingestion_time",
    "order_id",
    "source",
    "payload_json",
    "event_date"
}


def write_event(folder, filename, event):

    folder.mkdir(
        parents=True,
        exist_ok=True
    )

    (folder / filename).write_text(
        json.dumps(event, indent=4),
        encoding="utf-8"
    )


def canonical_event(event_id="EVT001", **changes):

    event = {
        "event_id": event_id,
        "event_type": "ORDER_CREATED",
        "event_time": "2026-12-28T16:00:00+05:30",
        "ingestion_time": "2026-12-28T10:31:00Z",
        "source": "web",
        "payload": {
            "order_id": "ORD001",
            "customer_id": "CUST001",
            "product_id": "PROD001",
            "quantity": 2,
            "unit_price": 500,
            "discount": 20,
            "channel": "WEB",
            "order_status": "PENDING"
        }
    }

    event.update(changes)

    return event


def read_curated(output_root):

    curated_path = (
        output_root
        / "curated"
        / "stream_events"
    )

    return ds.dataset(
        str(curated_path),
        format="parquet",
        partitioning=ds.partitioning(
            pa.schema([
                ("event_date", pa.date32())
            ]),
            flavor="hive"
        )
    ).to_table()


@pytest.fixture(scope="module")
def contract_result(tmp_path_factory):

    root = tmp_path_factory.mktemp(
        "stream_contract"
    )

    input_dir = root / "input"
    output_root = root / "output"

    # 1. Canonical event with nested payload
    write_event(
        input_dir,
        "canonical.json",
        canonical_event()
    )

    # 2. Legacy flat JSON
    write_event(
        input_dir,
        "legacy.json",
        {
            "event_id": "EVT002",
            "event_type": "ORDER_CREATED",
            "event_timestamp": "2026-12-27T09:00:00Z",
            "order_id": "ORD002",
            "source": "mobile"
        }
    )

    # 3. Both timestamps represent the same instant
    write_event(
        input_dir,
        "matching_timestamps.json",
        canonical_event(
            "EVT003",
            event_timestamp="2026-12-28T10:30:00Z"
        )
    )

    # 4. Conflicting timestamps
    write_event(
        input_dir,
        "conflicting_timestamps.json",
        canonical_event(
            "EVT004",
            event_timestamp="2026-12-28T12:30:00Z"
        )
    )

    # 5. Invalid ingestion timestamp
    write_event(
        input_dir,
        "invalid_ingestion.json",
        canonical_event(
            "EVT005",
            ingestion_time="invalid"
        )
    )

    # 6. Invalid payload structure
    write_event(
        input_dir,
        "invalid_payload.json",
        canonical_event(
            "EVT006",
            payload=["invalid"]
        )
    )

    # 7. Conflicting order identifiers
    write_event(
        input_dir,
        "conflicting_order.json",
        canonical_event(
            "EVT007",
            order_id="ORD999"
        )
    )

    # 8. Sensitive payload field
    sensitive_event = canonical_event("EVT008")

    sensitive_event["payload"]["email"] = (
        "test@example.com"
    )

    write_event(
        input_dir,
        "sensitive_payload.json",
        sensitive_event
    )

    # 9 and 10. Conflicting event IDs
    write_event(
        input_dir,
        "conflict_a.json",
        canonical_event("EVT009")
    )

    write_event(
        input_dir,
        "conflict_b.json",
        canonical_event(
            "EVT009",
            event_time="2026-12-28T11:30:00Z"
        )
    )

    # 11. Identical replay within the input batch
    write_event(
        input_dir,
        "duplicate.json",
        canonical_event(
            ingestion_time="2026-12-28T12:00:00Z"
        )
    )

    report = run_stream_pipeline(
        input_path=str(input_dir),
        output_root=str(output_root)
    )

    table = read_curated(output_root)

    records = {
        row["event_id"]: row
        for row in table.to_pylist()
    }

    quarantine_path = (
        output_root
        / "quarantine"
        / "stream_events"
        / report["run_id"]
        / "rejected.parquet"
    )

    quarantine = pq.read_table(
        str(quarantine_path)
    ).to_pylist()

    return {
        "report": report,
        "table": table,
        "records": records,
        "quarantine": quarantine,
        "output_root": output_root
    }


# 1. Input record count
def test_contract_input_count(contract_result):

    assert (
        contract_result["report"]["input_count"]
        == 11
    )


# 2. Accepted record count
def test_contract_accepted_count(contract_result):

    assert (
        contract_result["report"]["accepted_count"]
        == 3
    )


# 3. Rejected record count
def test_contract_rejected_count(contract_result):

    assert (
        contract_result["report"]["rejected_count"]
        == 7
    )


# 4. Duplicate record count
def test_contract_duplicate_count(contract_result):

    assert (
        contract_result["report"]["duplicate_count"]
        == 1
    )


# 5. Reconciliation
def test_contract_reconciliation(contract_result):

    report = contract_result["report"]

    assert report["reconciliation_status"] == "PASSED"
    assert report["reconciliation_difference"] == 0


# 6. Exact approved curated columns
def test_approved_curated_schema(contract_result):

    table = contract_result["table"]

    assert set(table.column_names) == EXPECTED_COLUMNS
    assert len(table.column_names) == 8


# 7. Approved data types
def test_curated_data_types(contract_result):

    schema = contract_result["table"].schema

    for column in [
        "event_id",
        "event_type",
        "order_id",
        "source",
        "payload_json"
    ]:

        assert pa.types.is_string(
            schema.field(column).type
        )

    assert pa.types.is_timestamp(
        schema.field("event_timestamp").type
    )

    assert pa.types.is_timestamp(
        schema.field("ingestion_time").type
    )

    assert pa.types.is_date32(
        schema.field("event_date").type
    )


# 8. Canonical timestamp normalized to UTC
def test_utc_timestamp_normalization(contract_result):

    event = contract_result["records"]["EVT001"]

    timestamp = event["event_timestamp"]

    assert timestamp.isoformat().startswith(
        "2026-12-28T10:30:00"
    )


# 9. Ingestion timestamp preservation
def test_first_ingestion_timestamp(contract_result):

    event = contract_result["records"]["EVT001"]

    assert event["ingestion_time"].isoformat().startswith(
        "2026-12-28T10:31:00"
    )


# 10. Nested order ID extraction
def test_nested_order_id(contract_result):

    event = contract_result["records"]["EVT001"]

    assert event["order_id"] == "ORD001"


# 11. Payload JSON serialization
def test_payload_serialization(contract_result):

    event = contract_result["records"]["EVT001"]

    payload = json.loads(
        event["payload_json"]
    )

    assert payload["order_id"] == "ORD001"
    assert payload["quantity"] == 2
    assert payload["unit_price"] == 500


# 12. Legacy event compatibility
def test_legacy_event_compatibility(contract_result):

    event = contract_result["records"]["EVT002"]

    assert event["order_id"] == "ORD002"
    assert event["ingestion_time"] is None
    assert event["payload_json"] is None
    assert event["source"] == "MOBILE"


# 13. Matching timestamp aliases
def test_matching_timestamp_aliases(contract_result):

    assert "EVT003" in contract_result["records"]


# 14. Conflicting timestamps rejected
def test_conflicting_timestamp_rejection(contract_result):

    assert "EVT004" not in contract_result["records"]

    assert any(
        "CONFLICTING_EVENT_TIMESTAMPS"
        in row["rejection_reason"]
        for row in contract_result["quarantine"]
    )


# 15. Invalid ingestion timestamp rejected
def test_invalid_ingestion_rejection(contract_result):

    assert "EVT005" not in contract_result["records"]

    assert any(
        "INVALID_INGESTION_TIME"
        in row["rejection_reason"]
        for row in contract_result["quarantine"]
    )


# 16. Invalid payload rejected
def test_invalid_payload_rejection(contract_result):

    assert "EVT006" not in contract_result["records"]

    assert any(
        "INVALID_PAYLOAD_STRUCTURE"
        in row["rejection_reason"]
        for row in contract_result["quarantine"]
    )


# 17. Conflicting order identifiers rejected
def test_conflicting_order_id(contract_result):

    assert "EVT007" not in contract_result["records"]

    assert any(
        "CONFLICTING_ORDER_ID"
        in row["rejection_reason"]
        for row in contract_result["quarantine"]
    )


# 18. Sensitive payload protection
def test_sensitive_payload_rejection(contract_result):

    assert "EVT008" not in contract_result["records"]

    assert any(
        "SENSITIVE_PAYLOAD_FIELD"
        in row["rejection_reason"]
        for row in contract_result["quarantine"]
    )


# 19. Conflicting event identifiers rejected
def test_conflicting_event_ids(contract_result):

    assert "EVT009" not in contract_result["records"]

    conflicts = [
        row for row in contract_result["quarantine"]
        if "CONFLICTING_EVENT_ID"
        in row["rejection_reason"]
    ]

    assert len(conflicts) == 2


# 20. Hive-style partition compatibility
def test_hive_partitions(contract_result):

    curated_path = (
        contract_result["output_root"]
        / "curated"
        / "stream_events"
    )

    assert (
        curated_path / "event_date=2026-12-28"
    ).exists()

    assert (
        curated_path / "event_date=2026-12-27"
    ).exists()

    assert (
        contract_result["records"]["EVT001"]["event_date"]
        == date(2026, 12, 28)
    )


# 21. Unique event identifiers
def test_unique_event_ids(contract_result):

    records = contract_result["table"].to_pylist()

    event_ids = [
        row["event_id"]
        for row in records
    ]

    assert len(event_ids) == len(set(event_ids))


# 22. Quarantine reconciliation
def test_quarantine_count(contract_result):

    assert len(
        contract_result["quarantine"]
    ) == 8


# 23. Snappy compression
def test_snappy_compression(contract_result):

    curated_path = (
        contract_result["output_root"]
        / "curated"
        / "stream_events"
    )

    files = list(
        curated_path.rglob("*.parquet")
    )

    assert files

    for file in files:

        metadata = pq.ParquetFile(file).metadata

        for group_index in range(
            metadata.num_row_groups
        ):

            group = metadata.row_group(group_index)

            for column_index in range(
                group.num_columns
            ):

                assert (
                    group.column(column_index).compression
                    == "SNAPPY"
                )
