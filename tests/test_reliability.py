import json
from datetime import datetime, timezone

import pytest

from src.orchestration.checkpoint_manager import CheckpointManager
from src.orchestration.reliability import ReliabilityOrchestrator
from src.orchestration.watermark_manager import WatermarkManager


def make_runner(tmp_path, max_retries=3, is_transient=None):
    return ReliabilityOrchestrator(
        CheckpointManager(tmp_path / "checkpoints.json"),
        WatermarkManager(tmp_path / "watermarks.json"),
        tmp_path / "failed_runs.json", max_retries, is_transient,
    )


def invoke(runner, *, select=None, transform=None, publish=None, reconcile=None,
           timestamp="2026-12-28T11:00:00Z", run_id="run-1"):
    return runner.process(
        "orders", select or (lambda checkpoint, watermark: ["new-row"]),
        transform or (lambda rows: rows), publish or (lambda output, key: {"rows": len(output)}),
        reconcile or (lambda output, result: True),
        lambda rows, output, result: timestamp, run_id,
    )


def test_success_publishes_reconciles_then_advances_both_states(tmp_path):
    runner = make_runner(tmp_path)
    calls = []
    result = invoke(runner, publish=lambda output, key: calls.append(("publish", key)) or True,
                    reconcile=lambda output, published: calls.append(("reconcile", published)) or True)
    assert result["status"] == "success"
    assert [call[0] for call in calls] == ["publish", "reconcile"]
    assert runner.checkpoints.get_checkpoint("orders")["last_processed_timestamp"] == "2026-12-28T11:00:00+00:00"
    assert runner.watermarks.get_watermark("orders") == "2026-12-28T11:00:00+00:00"


def test_failed_transformation_does_not_advance_checkpoint(tmp_path):
    runner = make_runner(tmp_path)
    runner.checkpoints.save_checkpoint("orders", "2026-12-28T10:00:00Z", "old")
    with pytest.raises(ValueError, match="bad schema"):
        invoke(runner, transform=lambda rows: (_ for _ in ()).throw(ValueError("bad schema")))
    assert runner.checkpoints.get_checkpoint("orders")["run_id"] == "old"


def test_failed_publish_does_not_advance_watermark(tmp_path):
    runner = make_runner(tmp_path)
    runner.watermarks.update_watermark("orders", "2026-12-28T10:00:00Z")
    with pytest.raises(ValueError, match="publish rejected"):
        invoke(runner, publish=lambda output, key: (_ for _ in ()).throw(ValueError("publish rejected")))
    assert runner.watermarks.get_watermark("orders") == "2026-12-28T10:00:00+00:00"


def test_transient_publish_retry_succeeds_with_same_idempotency_key(tmp_path):
    runner = make_runner(tmp_path, max_retries=3)
    attempts = []
    def publish(output, key):
        attempts.append(key)
        if len(attempts) == 1:
            raise TimeoutError("temporary outage")
        return True
    result = invoke(runner, publish=publish)
    assert result["attempts"] == 2
    assert attempts == ["run-1", "run-1"]
    assert runner.checkpoints.get_checkpoint("orders") is not None


def test_transient_input_selection_is_retried(tmp_path):
    runner = make_runner(tmp_path, max_retries=2)
    attempts = []
    def select(checkpoint, watermark):
        attempts.append(1)
        if len(attempts) == 1:
            raise ConnectionError("input temporarily unavailable")
        return ["row"]
    invoke(runner, select=select)
    assert len(attempts) == 2


def test_maximum_transient_retries_are_recorded_and_state_is_unchanged(tmp_path):
    runner = make_runner(tmp_path, max_retries=2)
    with pytest.raises(TimeoutError):
        invoke(runner, publish=lambda output, key: (_ for _ in ()).throw(TimeoutError("offline")))
    assert runner.checkpoints.get_checkpoint("orders") is None
    failures = json.loads((tmp_path / "failed_runs.json").read_text())
    assert [entry["attempt"] for entry in failures] == [1, 2]
    assert failures[-1]["error"] == "offline"


def test_permanent_validation_error_is_not_retried(tmp_path):
    runner = make_runner(tmp_path)
    calls = []
    with pytest.raises(ValueError):
        invoke(runner, transform=lambda rows: calls.append(1) or (_ for _ in ()).throw(ValueError("invalid")))
    assert len(calls) == 1


def test_duplicate_replay_uses_idempotency_key_and_does_not_count_twice(tmp_path):
    runner = make_runner(tmp_path)
    published = {}
    def publish(output, key):
        published.setdefault(key, output)
        return {"unique_runs": len(published)}
    invoke(runner, publish=publish, run_id="replay-1")
    invoke(runner, publish=publish, run_id="replay-1")
    assert len(published) == 1
    assert runner.watermarks.get_watermark("orders") == "2026-12-28T11:00:00+00:00"


def test_replayed_order_rows_are_deduplicated_before_transform(tmp_path):
    runner = make_runner(tmp_path)
    row = {"order_id": "ORD-1", "ingestion_time": "original"}
    transformed_counts = []
    invoke(runner, select=lambda checkpoint, watermark: [row, dict(row)],
           transform=lambda rows: transformed_counts.append(len(rows)) or rows,
           run_id="first-replay")
    assert transformed_counts == [1]
    assert row["ingestion_time"] == "original"


def test_late_event_does_not_move_watermark_back_or_change_event_time(tmp_path):
    runner = make_runner(tmp_path)
    runner.watermarks.update_watermark("orders", "2026-12-28T12:00:00Z")
    event = {"event_timestamp": "2026-12-27T12:00:00Z", "ingestion_time": "2026-12-28T12:30:00Z"}
    before = dict(event)
    invoke(runner, select=lambda checkpoint, watermark: [event],
           timestamp="2026-12-27T12:00:00Z", run_id="late")
    assert runner.watermarks.get_watermark("orders") == "2026-12-28T12:00:00+00:00"
    assert event == before


def test_publisher_preserves_historical_partitions_during_retry(tmp_path):
    runner = make_runner(tmp_path)
    partitions = {"2026-12-27": ["historical"]}
    def publish(output, key):
        partitions.setdefault("2026-12-28", [])
        if "new" not in partitions["2026-12-28"]:
            partitions["2026-12-28"].append("new")
        return True
    invoke(runner, select=lambda checkpoint, watermark: ["new"], publish=publish)
    assert partitions == {"2026-12-27": ["historical"], "2026-12-28": ["new"]}


def test_restart_resumes_from_saved_checkpoint_and_watermark(tmp_path):
    runner = make_runner(tmp_path)
    invoke(runner)
    restarted = make_runner(tmp_path)
    observed = []
    invoke(restarted, select=lambda checkpoint, watermark: observed.append((checkpoint, watermark)) or [])
    assert observed == [("2026-12-28T11:00:00+00:00", "2026-12-28T11:00:00+00:00")]


def test_watermark_replace_is_atomic_and_state_is_monotonic(tmp_path, monkeypatch):
    manager = WatermarkManager(tmp_path / "watermarks.json")
    import src.orchestration.watermark_manager as module
    real_replace = module.os.replace
    replaced = []
    def observe_replace(source, target):
        replaced.append((source, target))
        real_replace(source, target)
    monkeypatch.setattr(module.os, "replace", observe_replace)
    manager.update_watermark("orders", datetime(2026, 12, 28, 10, tzinfo=timezone.utc))
    assert replaced and replaced[-1][1] == manager.state_file
    assert not replaced[-1][0].exists()
    assert manager.update_watermark("orders", "2026-12-28T09:00:00Z") is False
    assert manager.get_watermark("orders") == "2026-12-28T10:00:00+00:00"


def test_corrupt_watermark_file_is_not_replaced_with_empty_progress(tmp_path):
    path = tmp_path / "watermarks.json"
    path.write_text("{ broken", encoding="utf-8")
    manager = WatermarkManager(path)
    with pytest.raises(ValueError, match="unreadable"):
        manager.get_watermark("orders")
    assert path.read_text(encoding="utf-8") == "{ broken"
