import json
from datetime import datetime

import pyarrow.dataset as ds
import pyarrow as pa

from src.orchestration.checkpoint_manager import CheckpointManager
from src.orchestration.reliability import ReliabilityOrchestrator
from src.orchestration.watermark_manager import WatermarkManager


def make_runner(root):
    return ReliabilityOrchestrator(
        CheckpointManager(root / "state" / "checkpoints.json"),
        WatermarkManager(root / "state" / "watermarks.json"),
        root / "state" / "failed_runs.json",
        max_retries=2,
    )


def test_real_batch_pipeline_runs_and_checkpoints_all_five_sources(tmp_path):
    runner = make_runner(tmp_path)
    output = tmp_path / "batch-output"

    results = runner.run_all_batch_datasets(
        input_dir="tests/fixtures", output_root=str(output)
    )

    assert set(results) == {
        "orders", "payments", "inventory_events", "delivery_events", "customers"
    }
    for source, result in results.items():
        assert result["status"] == "success"
        assert result["report"]["reconciliation_status"] == "PASSED"
        assert runner.checkpoints.get_checkpoint(source) is not None
        assert runner.watermarks.get_watermark(source) is not None
        assert list((output / "curated" / source).rglob("*.parquet"))


def test_real_stream_pipeline_replay_preserves_one_event_and_ingestion_time(tmp_path):
    runner = make_runner(tmp_path)
    input_dir = tmp_path / "events"
    input_dir.mkdir()
    event = {
        "event_id": "EVT-RELIABILITY-1",
        "event_type": "ORDER_CREATED",
        "event_time": "2026-12-28T10:00:00Z",
        "ingestion_time": "2026-12-28T10:05:00Z",
        "source": "web",
    }
    (input_dir / "event.json").write_text(json.dumps(event), encoding="utf-8")
    output = tmp_path / "stream-output"

    first = runner.run_stream(str(input_dir), str(output), run_id="stream-run-1")
    second = runner.run_stream(str(input_dir), str(output), run_id="stream-run-2")

    assert first["report"]["reconciliation_status"] == "PASSED"
    assert second["report"]["reconciliation_status"] == "PASSED"
    table = ds.dataset(
        str(output / "curated" / "stream_events"),
        format="parquet",
        partitioning=ds.partitioning(pa.schema([("event_date", pa.date32())]), flavor="hive"),
    ).to_table()
    assert table.num_rows == 1
    assert table.to_pylist()[0]["event_id"] == event["event_id"]
    assert table.to_pylist()[0]["ingestion_time"] == datetime.fromisoformat(
        event["ingestion_time"].replace("Z", "+00:00")
    )
    assert runner.checkpoints.get_checkpoint("stream_events") is not None
