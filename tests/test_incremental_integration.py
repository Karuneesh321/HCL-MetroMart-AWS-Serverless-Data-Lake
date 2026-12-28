
import csv
import json
import shutil

import pytest
import pyarrow.parquet as pq

from src.transformation.pipeline import (
    run_pipeline
)

from src.transformation.stream_transformation import (
    run_stream_pipeline
)


# Batch incremental integration
@pytest.fixture(scope="module")
def batch_output(tmp_path_factory):

    root = tmp_path_factory.mktemp(
        "batch_incremental"
    )

    input_file = root / "orders_batch.csv"
    output = root / "output"

    shutil.copyfile(
        "tests/fixtures/orders_batch.csv",
        input_file
    )

    # First pipeline run
    run_pipeline(
        input_path=str(input_file),
        source="orders",
        output_root=str(output)
    )

    curated = output / "curated" / "orders"

    initial_count = pq.read_table(
        curated
    ).num_rows

    initial_partitions = {
        p.name for p in curated.iterdir()
        if p.is_dir()
    }

    # Replay the same input
    run_pipeline(
        input_path=str(input_file),
        source="orders",
        output_root=str(output)
    )

    replay_count = pq.read_table(
        curated
    ).num_rows

    # Prepare a new late-arriving order
    with input_file.open(
        newline="",
        encoding="utf-8"
    ) as file:

        reader = csv.DictReader(file)
        fieldnames = reader.fieldnames

    new_order = {
        "order_id": "ORD999",
        "customer_id": "CUST001",
        "product_id": "PROD001",
        "channel": "WEB",
        "order_timestamp": "2026-12-01T10:00:00Z",
        "quantity": "2",
        "unit_price": "500",
        "discount": "50",
        "order_status": "COMPLETED"
    }

    # Replace input with only the new order
    with input_file.open(
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )

        writer.writeheader()
        writer.writerow(new_order)

    # Incremental pipeline run
    run_pipeline(
        input_path=str(input_file),
        source="orders",
        output_root=str(output)
    )

    return {
        "curated": curated,
        "initial_count": initial_count,
        "replay_count": replay_count,
        "initial_partitions": initial_partitions
    }


def test_batch_replay(batch_output):

    assert (
        batch_output["initial_count"]
        == batch_output["replay_count"]
    )


def test_batch_historical_records(batch_output):

    table = pq.read_table(
        batch_output["curated"]
    )

    assert table.num_rows == (
        batch_output["initial_count"] + 1
    )


def test_batch_partition_preservation(batch_output):

    current_partitions = {
        p.name
        for p in batch_output["curated"].iterdir()
        if p.is_dir()
    }

    assert batch_output[
        "initial_partitions"
    ].issubset(current_partitions)

    assert "order_date=2026-12-01" in (
        current_partitions
    )


def test_batch_unique_orders(batch_output):

    records = pq.read_table(
        batch_output["curated"]
    ).to_pylist()

    ids = [
        row["order_id"] for row in records
    ]

    assert len(ids) == len(set(ids))
    assert "ORD999" in ids


# Streaming incremental integration
@pytest.fixture(scope="module")
def stream_output(tmp_path_factory):

    root = tmp_path_factory.mktemp(
        "stream_incremental"
    )

    input_dir = root / "events"
    output = root / "output"

    shutil.copytree(
        "tests/fixtures/stream_events",
        input_dir
    )

    # First streaming run
    run_stream_pipeline(
        input_path=str(input_dir),
        output_root=str(output)
    )

    curated = (
        output / "curated" / "stream_events"
    )

    initial_count = pq.read_table(
        curated
    ).num_rows

    initial_partitions = {
        p.name for p in curated.iterdir()
        if p.is_dir()
    }

    # Replay existing events
    run_stream_pipeline(
        input_path=str(input_dir),
        output_root=str(output)
    )

    replay_count = pq.read_table(
        curated
    ).num_rows

    # Simulate a new batch containing only
    # a late-arriving event
    for file in input_dir.glob("*.json"):

        file.unlink()

    new_event = {
        "event_id": "EVT999",
        "event_type": "ORDER_CREATED",
        "event_timestamp": "2026-12-01T12:00:00Z",
        "order_id": "ORD999",
        "source": "web"
    }

    (input_dir / "EVT999.json").write_text(
        json.dumps(new_event),
        encoding="utf-8"
    )

    # Incremental streaming run
    run_stream_pipeline(
        input_path=str(input_dir),
        output_root=str(output)
    )

    return {
        "curated": curated,
        "initial_count": initial_count,
        "replay_count": replay_count,
        "initial_partitions": initial_partitions
    }


def test_stream_replay(stream_output):

    assert (
        stream_output["initial_count"]
        == stream_output["replay_count"]
    )


def test_stream_historical_records(stream_output):

    table = pq.read_table(
        stream_output["curated"]
    )

    assert table.num_rows == (
        stream_output["initial_count"] + 1
    )


def test_stream_partition_preservation(stream_output):

    current_partitions = {
        p.name
        for p in stream_output["curated"].iterdir()
        if p.is_dir()
    }

    assert stream_output[
        "initial_partitions"
    ].issubset(current_partitions)

    assert "event_date=2026-12-01" in (
        current_partitions
    )


def test_stream_unique_events(stream_output):

    records = pq.read_table(
        stream_output["curated"]
    ).to_pylist()

    ids = [
        row["event_id"] for row in records
    ]

    assert len(ids) == len(set(ids))
    assert "EVT999" in ids
