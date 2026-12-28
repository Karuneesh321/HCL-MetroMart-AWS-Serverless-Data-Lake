
from datetime import datetime, date, timezone

import pytest
import pyarrow as pa
import pyarrow.dataset as ds

from src.transformation.safe_parquet_writer import (
    safe_incremental_write
)


STREAM_SCHEMA = pa.schema([
    ("event_id", pa.string()),
    ("event_type", pa.string()),
    ("event_timestamp", pa.timestamp("us", tz="UTC")),
    ("ingestion_time", pa.timestamp("us", tz="UTC")),
    ("order_id", pa.string()),
    ("source", pa.string()),
    ("payload_json", pa.string()),
    ("event_date", pa.date32())
])


LEGACY_SCHEMA = pa.schema([
    field for field in STREAM_SCHEMA
    if field.name not in {
        "ingestion_time",
        "payload_json"
    }
])


def make_event(event_id="EVT001", **changes):

    record = {
        "event_id": event_id,
        "event_type": "ORDER_CREATED",
        "event_timestamp": datetime(
            2026, 12, 28, 10, 30,
            tzinfo=timezone.utc
        ),
        "ingestion_time": datetime(
            2026, 12, 28, 10, 31,
            tzinfo=timezone.utc
        ),
        "order_id": "ORD001",
        "source": "WEB",
        "payload_json": '{"order_id":"ORD001"}',
        "event_date": date(2026, 12, 28)
    }

    record.update(changes)

    return record


def write_events(records, output_path):

    table = pa.Table.from_pylist(
        records,
        schema=STREAM_SCHEMA
    )

    return safe_incremental_write(
        table=table,
        output_path=output_path,
        business_key="event_id",
        partition="event_date",
        allowed_new_columns={
            "ingestion_time",
            "payload_json"
        },
        preserve_on_replay={
            "ingestion_time"
        }
    )


def read_events(output_path):

    return ds.dataset(
        str(output_path),
        format="parquet",
        partitioning=ds.partitioning(
            pa.schema([
                ("event_date", pa.date32())
            ]),
            flavor="hive"
        )
    ).to_table().to_pylist()


@pytest.fixture
def legacy_output(tmp_path):

    output_path = tmp_path / "stream_events"

    legacy_table = pa.Table.from_pylist(
        [make_event()],
        schema=LEGACY_SCHEMA
    )

    safe_incremental_write(
        table=legacy_table,
        output_path=output_path,
        business_key="event_id",
        partition="event_date"
    )

    return output_path


# 1. Approved schema evolution
def test_add_approved_columns(legacy_output):

    write_events(
        [make_event("EVT002")],
        legacy_output
    )

    records = read_events(legacy_output)

    assert len(records) == 2

    for record in records:
        assert "ingestion_time" in record
        assert "payload_json" in record


# 2. Preserve legacy records
def test_preserve_legacy_records(legacy_output):

    write_events(
        [make_event("EVT002")],
        legacy_output
    )

    records = read_events(legacy_output)

    legacy = next(
        row for row in records
        if row["event_id"] == "EVT001"
    )

    assert legacy["order_id"] == "ORD001"
    assert legacy["ingestion_time"] is None
    assert legacy["payload_json"] is None


# 3. Preserve historical partitions
def test_preserve_existing_partitions(legacy_output):

    late_event = make_event(
        "EVT002",
        event_timestamp=datetime(
            2026, 12, 20, 10, 30,
            tzinfo=timezone.utc
        ),
        event_date=date(2026, 12, 20)
    )

    write_events(
        [late_event],
        legacy_output
    )

    assert (
        legacy_output / "event_date=2026-12-28"
    ).exists()

    assert (
        legacy_output / "event_date=2026-12-20"
    ).exists()


# 4. Preserve first ingestion timestamp
def test_preserve_first_ingestion_time(tmp_path):

    output_path = tmp_path / "stream_events"

    original = make_event()

    write_events([original], output_path)

    replay = make_event(
        ingestion_time=datetime(
            2026, 12, 28, 12, 0,
            tzinfo=timezone.utc
        )
    )

    result = write_events(
        [replay],
        output_path
    )

    records = read_events(output_path)

    assert len(records) == 1
    assert result["replayed_count"] == 1

    assert (
        records[0]["ingestion_time"]
        == original["ingestion_time"]
    )


# 5. Identical replay must not create duplicates
def test_identical_replay(tmp_path):

    output_path = tmp_path / "stream_events"

    event = make_event()

    write_events([event], output_path)

    result = write_events(
        [event],
        output_path
    )

    assert result["inserted_count"] == 0
    assert result["replayed_count"] == 1
    assert result["final_count"] == 1


# 6. Reject conflicting event timestamps
def test_conflicting_event_timestamp(tmp_path):

    output_path = tmp_path / "stream_events"

    original = make_event()

    write_events([original], output_path)

    conflicting = make_event(
        event_timestamp=datetime(
            2026, 12, 28, 11, 30,
            tzinfo=timezone.utc
        )
    )

    with pytest.raises(
        ValueError,
        match="Conflicting record"
    ):
        write_events(
            [conflicting],
            output_path
        )

    records = read_events(output_path)

    assert len(records) == 1

    assert (
        records[0]["event_timestamp"]
        == original["event_timestamp"]
    )


# 7. Reject conflicting payloads
def test_conflicting_payload(tmp_path):

    output_path = tmp_path / "stream_events"

    original = make_event()

    write_events([original], output_path)

    conflicting = make_event(
        payload_json='{"order_id":"ORD999"}'
    )

    with pytest.raises(
        ValueError,
        match="Conflicting record"
    ):
        write_events(
            [conflicting],
            output_path
        )

    records = read_events(output_path)

    assert len(records) == 1

    assert (
        records[0]["payload_json"]
        == original["payload_json"]
    )


# 8. Reject unauthorized schema additions
def test_unauthorized_schema_change(tmp_path):

    output_path = tmp_path / "stream_events"

    write_events(
        [make_event()],
        output_path
    )

    table = pa.Table.from_pylist(
        [make_event("EVT002")],
        schema=STREAM_SCHEMA
    )

    table = table.append_column(
        "unexpected_column",
        pa.array(["unexpected"])
    )

    with pytest.raises(
        ValueError,
        match="Missing columns"
    ):
        safe_incremental_write(
            table=table,
            output_path=output_path,
            business_key="event_id",
            partition="event_date",
            allowed_new_columns={
                "ingestion_time",
                "payload_json"
            }
        )

    assert len(read_events(output_path)) == 1


# 9. Reject incompatible data types
def test_incompatible_data_type(tmp_path):

    output_path = tmp_path / "stream_events"

    write_events(
        [make_event()],
        output_path
    )

    table = pa.Table.from_pylist(
        [make_event("EVT002")],
        schema=STREAM_SCHEMA
    )

    index = table.schema.get_field_index("source")

    table = table.set_column(
        index,
        "source",
        pa.array([123], type=pa.int32())
    )

    with pytest.raises(
        ValueError,
        match="Incompatible type"
    ):
        safe_incremental_write(
            table=table,
            output_path=output_path,
            business_key="event_id",
            partition="event_date"
        )

    assert len(read_events(output_path)) == 1


# 10. Preserve unknown legacy ingestion time
def test_legacy_replay_preserves_null_ingestion_time(
    legacy_output
):

    replay = make_event(
        payload_json=None
    )

    result = write_events(
        [replay],
        legacy_output
    )

    records = read_events(legacy_output)

    assert result["replayed_count"] == 1
    assert len(records) == 1
    assert records[0]["ingestion_time"] is None
