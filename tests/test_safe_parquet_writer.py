
import pytest
import pyarrow as pa
import pyarrow.parquet as pq

from src.transformation.safe_parquet_writer import (
    safe_write_parquet
)


def test_initial_write(tmp_path):

    path = tmp_path / "curated"

    table = pa.table({
        "order_id": ["ORD001", "ORD002"],
        "amount": [500, 700]
    })

    result = safe_write_parquet(table, path)

    assert result["status"] == "SUCCESS"
    assert result["record_count"] == 2
    assert path.exists()


def test_partitioned_write(tmp_path):

    path = tmp_path / "curated"

    table = pa.table({
        "order_id": ["ORD001", "ORD002"],
        "order_date": ["2026-12-27", "2026-12-28"]
    })

    safe_write_parquet(
        table,
        path,
        partition="order_date"
    )

    assert (path / "order_date=2026-12-27").exists()
    assert (path / "order_date=2026-12-28").exists()


def test_successful_replacement(tmp_path):

    path = tmp_path / "curated"

    old_table = pa.table({
        "order_id": ["ORD001"]
    })

    new_table = pa.table({
        "order_id": ["ORD001", "ORD002"]
    })

    safe_write_parquet(old_table, path)
    safe_write_parquet(new_table, path)

    result = pq.read_table(str(path))

    assert result.num_rows == 2


def test_failed_write_preserves_existing_data(
    tmp_path,
    monkeypatch
):

    path = tmp_path / "curated"

    old_table = pa.table({
        "order_id": ["ORD001"]
    })

    safe_write_parquet(old_table, path)

    def simulate_failure(*args, **kwargs):
        raise RuntimeError("Simulated write failure")

    monkeypatch.setattr(
        pq,
        "write_table",
        simulate_failure
    )

    new_table = pa.table({
        "order_id": ["ORD002"]
    })

    with pytest.raises(RuntimeError):
        safe_write_parquet(new_table, path)

    result = pq.read_table(str(path))

    assert result["order_id"].to_pylist() == ["ORD001"]


def test_staging_cleanup(tmp_path):

    path = tmp_path / "curated"

    table = pa.table({
        "order_id": ["ORD001"]
    })

    safe_write_parquet(table, path)

    assert not list(
        tmp_path.glob(".curated_staging_*")
    )

    assert not list(
        tmp_path.glob(".curated_backup_*")
    )
def test_publish_failure_restores_backup(
    tmp_path,
    monkeypatch
):

    from pathlib import Path

    path = tmp_path / "curated"

    old_table = pa.table({
        "order_id": ["ORD001"]
    })

    safe_write_parquet(old_table, path)

    original_rename = Path.rename

    def simulate_publish_failure(self, target):

        if "_staging_" in self.name:
            raise OSError("Simulated publishing failure")

        return original_rename(self, target)

    monkeypatch.setattr(
        Path,
        "rename",
        simulate_publish_failure
    )

    new_table = pa.table({
        "order_id": ["ORD002"]
    })

    with pytest.raises(OSError):
        safe_write_parquet(new_table, path)

    result = pq.read_table(str(path))

    assert result["order_id"].to_pylist() == ["ORD001"]

    assert not list(
        tmp_path.glob(".curated_staging_*")
    )

    assert not list(
        tmp_path.glob(".curated_backup_*")
    )