
import pytest
import pyarrow as pa
import pyarrow.parquet as pq

from src.transformation.safe_parquet_writer import (
    safe_incremental_write
)


def make_table(ids, dates, amounts):

    return pa.table({
        "order_id": ids,
        "order_date": dates,
        "net_amount": amounts
    })


def test_initial_incremental_write(tmp_path):

    output = tmp_path / "orders"

    table = make_table(
        ["ORD001"],
        ["2026-12-27"],
        [500]
    )

    result = safe_incremental_write(
        table, output, "order_id", "order_date"
    )

    assert result["inserted_count"] == 1
    assert result["final_count"] == 1


def test_existing_records_preserved(tmp_path):

    output = tmp_path / "orders"

    first = make_table(
        ["ORD001"], ["2026-12-27"], [500]
    )

    second = make_table(
        ["ORD002"], ["2026-12-28"], [800]
    )

    safe_incremental_write(
        first, output, "order_id", "order_date"
    )

    result = safe_incremental_write(
        second, output, "order_id", "order_date"
    )

    assert result["existing_count"] == 1
    assert result["inserted_count"] == 1
    assert result["final_count"] == 2

    records = pq.read_table(output).to_pylist()

    assert {r["order_id"] for r in records} == {
        "ORD001", "ORD002"
    }


def test_existing_partitions_preserved(tmp_path):

    output = tmp_path / "orders"

    first = make_table(
        ["ORD001"], ["2026-12-27"], [500]
    )

    second = make_table(
        ["ORD002"], ["2026-12-28"], [800]
    )

    safe_incremental_write(
        first, output, "order_id", "order_date"
    )

    safe_incremental_write(
        second, output, "order_id", "order_date"
    )

    assert (output / "order_date=2026-12-27").exists()
    assert (output / "order_date=2026-12-28").exists()


def test_duplicate_replay(tmp_path):

    output = tmp_path / "orders"

    table = make_table(
        ["ORD001"], ["2026-12-27"], [500]
    )

    safe_incremental_write(
        table, output, "order_id", "order_date"
    )

    result = safe_incremental_write(
        table, output, "order_id", "order_date"
    )

    assert result["inserted_count"] == 0
    assert result["replayed_count"] == 1
    assert result["final_count"] == 1


def test_conflicting_record(tmp_path):

    output = tmp_path / "orders"

    first = make_table(
        ["ORD001"], ["2026-12-27"], [500]
    )

    conflicting = make_table(
        ["ORD001"], ["2026-12-27"], [900]
    )

    safe_incremental_write(
        first, output, "order_id", "order_date"
    )

    with pytest.raises(ValueError):

        safe_incremental_write(
            conflicting,
            output,
            "order_id",
            "order_date"
        )

    records = pq.read_table(output).to_pylist()

    assert len(records) == 1
    assert records[0]["net_amount"] == 500


def test_incremental_failure_recovery(
    tmp_path, monkeypatch
):

    output = tmp_path / "orders"

    first = make_table(
        ["ORD001"], ["2026-12-27"], [500]
    )

    second = make_table(
        ["ORD002"], ["2026-12-28"], [800]
    )

    safe_incremental_write(
        first, output, "order_id", "order_date"
    )

    def simulate_failure(*args, **kwargs):

        raise RuntimeError("Simulated write failure")

    monkeypatch.setattr(
        pq,
        "write_to_dataset",
        simulate_failure
    )

    with pytest.raises(RuntimeError):

        safe_incremental_write(
            second,
            output,
            "order_id",
            "order_date"
        )

    records = pq.read_table(output).to_pylist()

    assert len(records) == 1
    assert records[0]["order_id"] == "ORD001"

    assert (output / "order_date=2026-12-27").exists()

    assert not (
        output / "order_date=2026-12-28"
    ).exists()


def test_unpartitioned_incremental_write(tmp_path):

    output = tmp_path / "customers"

    first = pa.table({
        "customer_id": ["CUST001"],
        "city": ["BENGALURU"]
    })

    second = pa.table({
        "customer_id": ["CUST002"],
        "city": ["MYSURU"]
    })

    safe_incremental_write(
        first, output, "customer_id"
    )

    result = safe_incremental_write(
        second, output, "customer_id"
    )

    assert result["final_count"] == 2
    assert pq.read_table(output).num_rows == 2


def test_missing_business_key(tmp_path):

    table = pa.table({
        "net_amount": [500]
    })

    with pytest.raises(ValueError):

        safe_incremental_write(
            table,
            tmp_path / "orders",
            "order_id"
        )


def test_late_arriving_record(tmp_path):

    output = tmp_path / "orders"

    first = make_table(
        ["ORD002"], ["2026-12-28"], [800]
    )

    late = make_table(
        ["ORD001"], ["2026-12-26"], [500]
    )

    safe_incremental_write(
        first, output, "order_id", "order_date"
    )

    result = safe_incremental_write(
        late, output, "order_id", "order_date"
    )

    assert result["final_count"] == 2

    assert (output / "order_date=2026-12-26").exists()
    assert (output / "order_date=2026-12-28").exists()

def test_actual_date_type_partitions(tmp_path):

    from datetime import date

    output = tmp_path / "orders"

    first = pa.table({
        "order_id": ["ORD001"],
        "order_date": pa.array(
            [date(2026, 12, 27)],
            type=pa.date32()
        ),
        "net_amount": [500]
    })

    second = pa.table({
        "order_id": ["ORD002"],
        "order_date": pa.array(
            [date(2026, 12, 28)],
            type=pa.date32()
        ),
        "net_amount": [800]
    })

    safe_incremental_write(
        first, output, "order_id", "order_date"
    )

    result = safe_incremental_write(
        second, output, "order_id", "order_date"
    )

    assert result["final_count"] == 2

    assert (output / "order_date=2026-12-27").exists()
    assert (output / "order_date=2026-12-28").exists()

    replay = safe_incremental_write(
        first, output, "order_id", "order_date"
    )

    assert replay["replayed_count"] == 1
    assert replay["final_count"] == 2
