
import pytest
import pyarrow.parquet as pq

from src.transformation.stream_transformation import (
    run_stream_pipeline
)


@pytest.fixture(scope="module")
def stream_result(tmp_path_factory):

    output = tmp_path_factory.mktemp("stream_output")

    report = run_stream_pipeline(
        input_path="tests/fixtures/stream_events",
        output_root=str(output)
    )

    return report, output


def test_input_count(stream_result):
    report, _ = stream_result
    assert report["input_count"] == 9


def test_accepted_count(stream_result):
    report, _ = stream_result
    assert report["accepted_count"] == 3


def test_rejected_count(stream_result):
    report, _ = stream_result
    assert report["rejected_count"] == 5


def test_duplicate_count(stream_result):
    report, _ = stream_result
    assert report["duplicate_count"] == 1


def test_total_quarantined(stream_result):
    report, _ = stream_result
    assert report["total_quarantined"] == 6


def test_reconciliation(stream_result):
    report, _ = stream_result
    assert report["reconciliation_status"] == "PASSED"


def test_reconciliation_difference(stream_result):
    report, _ = stream_result
    assert report["reconciliation_difference"] == 0


def test_curated_output(stream_result):
    _, output = stream_result

    path = output / "curated" / "stream_events"

    assert path.exists()
    assert len(list(path.rglob("*.parquet"))) > 0


def test_date_partitions(stream_result):
    _, output = stream_result

    path = output / "curated" / "stream_events"

    assert (path / "event_date=2026-12-27").is_dir()
    assert (path / "event_date=2026-12-28").is_dir()


def test_curated_record_count(stream_result):
    _, output = stream_result

    path = output / "curated" / "stream_events"

    table = pq.read_table(str(path))

    assert table.num_rows == 3


def test_unique_event_ids(stream_result):
    _, output = stream_result

    path = output / "curated" / "stream_events"

    table = pq.read_table(str(path))

    event_ids = table["event_id"].to_pylist()

    assert len(event_ids) == len(set(event_ids))


def test_quarantine_record_count(stream_result):
    report, output = stream_result

    path = (
        output
        / "quarantine"
        / "stream_events"
        / report["run_id"]
        / "rejected.parquet"
    )

    table = pq.read_table(str(path))

    assert table.num_rows == 6
