
import json

from datetime import date, datetime, timezone

import pytest
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from src.transformation.stream_transformation import (
    run_stream_pipeline
)

from src.transformation.safe_parquet_writer import (
    safe_write_parquet
)


LEGACY_SCHEMA = pa.schema([
    ("event_id", pa.string()),
    ("event_type", pa.string()),
    ("event_timestamp", pa.timestamp("us", tz="UTC")),
    ("order_id", pa.string()),
    ("source", pa.string()),
    ("event_date", pa.date32())
])


def canonical_event(event_id="EVT002", **changes):

    event = {
        "event_id": event_id,
        "event_type": "ORDER_CREATED",
        "event_time": "2026-12-28T10:30:00Z",
        "ingestion_time": "2026-12-28T10:31:00Z",
        "source": "WEB",
        "payload": {
            "order_id": "ORD002",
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


def write_input(input_dir, event):

    input_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    (input_dir / "event.json").write_text(
        json.dumps(event, indent=4),
        encoding="utf-8"
    )


def read_curated(curated_path):

    table = ds.dataset(
        str(curated_path),
        format="parquet",
        partitioning=ds.partitioning(
            pa.schema([
                ("event_date", pa.date32())
            ]),
            flavor="hive"
        )
    ).to_table()

    return {
        row["event_id"]: row
        for row in table.to_pylist()
    }


@pytest.fixture(scope="module")
def migration_result(tmp_path_factory):

    root = tmp_path_factory.mktemp(
        "stream_migration"
    )

    input_dir = root / "input"
    output_root = root / "output"

    curated_path = (
        output_root
        / "curated"
        / "stream_events"
    )

    # 1. Simulate previously curated legacy data
    legacy_record = {
        "event_id": "EVT001",
        "event_type": "ORDER_CREATED",
        "event_timestamp": datetime(
            2026, 12, 27, 9, 0,
            tzinfo=timezone.utc
        ),
        "order_id": "ORD001",
        "source": "WEB",
        "event_date": date(2026, 12, 27)
    }

    legacy_table = pa.Table.from_pylist(
        [legacy_record],
        schema=LEGACY_SCHEMA
    )

    safe_write_parquet(
        legacy_table,
        curated_path,
        partition="event_date"
    )

    # 2. Process a canonical event
    original_event = canonical_event()

    write_input(
        input_dir,
        original_event
    )

    migration_report = run_stream_pipeline(
        input_path=str(input_dir),
        output_root=str(output_root)
    )

    migrated_records = read_curated(
        curated_path
    )

    # 3. Replay with a different ingestion time
    replay_event = canonical_event(
        ingestion_time="2026-12-28T15:00:00Z"
    )

    write_input(
        input_dir,
        replay_event
    )

    replay_report = run_stream_pipeline(
        input_path=str(input_dir),
        output_root=str(output_root)
    )

    replayed_records = read_curated(
        curated_path
    )

    # 4. Process a late-arriving event
    late_event = canonical_event(
        "EVT003",
        event_time="2026-12-20T08:00:00Z",
        ingestion_time="2026-12-28T15:30:00Z"
    )

    late_event["payload"]["order_id"] = "ORD003"

    write_input(
        input_dir,
        late_event
    )

    late_report = run_stream_pipeline(
        input_path=str(input_dir),
        output_root=str(output_root)
    )

    final_records = read_curated(
        curated_path
    )

    return {
        "input_dir": input_dir,
        "output_root": output_root,
        "curated_path": curated_path,
        "legacy_record": legacy_record,
        "migration_report": migration_report,
        "migrated_records": migrated_records,
        "replay_report": replay_report,
        "replayed_records": replayed_records,
        "late_report": late_report,
        "final_records": final_records
    }


# 1. Legacy schema migration
def test_legacy_schema_migration(migration_result):

    records = migration_result["migrated_records"]

    assert len(records) == 2

    legacy = records["EVT001"]

    assert "ingestion_time" in legacy
    assert "payload_json" in legacy


# 2. Preserve original legacy data
def test_preserve_legacy_data(migration_result):

    legacy = migration_result[
        "migrated_records"
    ]["EVT001"]

    original = migration_result["legacy_record"]

    for column, value in original.items():

        assert legacy[column] == value

    assert legacy["ingestion_time"] is None
    assert legacy["payload_json"] is None


# 3. Canonical record inserted
def test_canonical_event_inserted(migration_result):

    records = migration_result["migrated_records"]

    assert "EVT002" in records

    assert records["EVT002"]["order_id"] == "ORD002"

    assert records["EVT002"]["payload_json"] is not None


# 4. Historical replay does not duplicate records
def test_historical_replay(migration_result):

    before = migration_result["migrated_records"]
    after = migration_result["replayed_records"]

    assert len(before) == len(after)
    assert before == after


# 5. First ingestion timestamp remains unchanged
def test_preserve_first_ingestion_time(
    migration_result
):

    before = migration_result[
        "migrated_records"
    ]["EVT002"]

    after = migration_result[
        "replayed_records"
    ]["EVT002"]

    assert (
        before["ingestion_time"]
        == after["ingestion_time"]
    )

    assert after["ingestion_time"].isoformat().startswith(
        "2026-12-28T10:31:00"
    )


# 6. Preserve original event timestamp
def test_preserve_event_timestamp(migration_result):

    before = migration_result[
        "migrated_records"
    ]["EVT002"]

    after = migration_result[
        "replayed_records"
    ]["EVT002"]

    assert (
        before["event_timestamp"]
        == after["event_timestamp"]
    )


# 7. Late-arriving event accepted
def test_late_event_inserted(migration_result):

    records = migration_result["final_records"]

    assert len(records) == 3

    assert "EVT003" in records

    assert records["EVT003"]["event_date"] == date(
        2026, 12, 20
    )


# 8. Historical partitions preserved
def test_historical_partitions(migration_result):

    curated_path = migration_result["curated_path"]

    expected_partitions = [
        "event_date=2026-12-20",
        "event_date=2026-12-27",
        "event_date=2026-12-28"
    ]

    for partition in expected_partitions:

        assert (
            curated_path / partition
        ).is_dir()


# 9. All successful runs reconcile
def test_migration_reconciliation(migration_result):

    for name in [
        "migration_report",
        "replay_report",
        "late_report"
    ]:

        report = migration_result[name]

        assert (
            report["reconciliation_status"]
            == "PASSED"
        )

        assert report["reconciliation_difference"] == 0


# 10. Reject conflicting historical records
def test_historical_conflict_preserves_data(
    migration_result
):

    curated_path = migration_result["curated_path"]

    before = read_curated(curated_path)

    conflicting_event = canonical_event(
        event_time="2026-12-28T11:30:00Z"
    )

    write_input(
        migration_result["input_dir"],
        conflicting_event
    )

    with pytest.raises(
        ValueError,
        match="Conflicting record"
    ):

        run_stream_pipeline(
            input_path=str(
                migration_result["input_dir"]
            ),
            output_root=str(
                migration_result["output_root"]
            )
        )

    after = read_curated(curated_path)

    assert before == after


# 11. Simulated publishing failure
def test_pipeline_failure_preserves_data(
    migration_result,
    monkeypatch
):

    curated_path = migration_result["curated_path"]

    before = read_curated(curated_path)

    new_event = canonical_event("EVT999")

    new_event["payload"]["order_id"] = "ORD999"

    write_input(
        migration_result["input_dir"],
        new_event
    )

    def simulated_failure(*args, **kwargs):

        raise OSError(
            "Simulated Parquet publishing failure"
        )

    monkeypatch.setattr(
        pq,
        "write_to_dataset",
        simulated_failure
    )

    with pytest.raises(
        OSError,
        match="Simulated Parquet publishing failure"
    ):

        run_stream_pipeline(
            input_path=str(
                migration_result["input_dir"]
            ),
            output_root=str(
                migration_result["output_root"]
            )
        )

    after = read_curated(curated_path)

    assert before == after

    assert "EVT999" not in after

    staging_folders = list(
        curated_path.parent.glob(
            ".stream_events_staging_*"
        )
    )

    assert not staging_folders
