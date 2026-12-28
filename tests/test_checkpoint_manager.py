"""Unit tests for checkpoint persistence and input validation.

Author: Karunesh Pandey
Role: Lead Cloud Data Engineer
Project: MetroMart – AWS Serverless Data Lake Platform
Purpose: Verify checkpoint creation, updates, retrieval, and invalid inputs.
"""

import json
from datetime import datetime, timezone

import pytest

from src.orchestration.checkpoint_manager import CheckpointManager


def test_checkpoint_creation_and_retrieval(tmp_path):
    path = tmp_path / "checkpoints.json"
    manager = CheckpointManager(path)

    assert json.loads(path.read_text(encoding="utf-8")) == {}
    saved = manager.save_checkpoint(
        "orders", "2026-12-28T10:00:00Z", "run-001"
    )

    assert manager.get_checkpoint("orders") == saved
    assert saved["source"] == "orders"
    assert saved["last_processed_timestamp"] == "2026-12-28T10:00:00+00:00"
    assert saved["run_id"] == "run-001"
    assert datetime.fromisoformat(saved["updated_at"]).tzinfo is not None


def test_missing_checkpoint_file_is_handled(tmp_path):
    path = tmp_path / "missing" / "checkpoints.json"
    manager = CheckpointManager(path)

    assert manager.get_checkpoint("orders") is None
    assert path.exists()


def test_checkpoint_update_replaces_source_progress(tmp_path):
    manager = CheckpointManager(tmp_path / "checkpoints.json")
    manager.save_checkpoint("orders", "2026-12-28T10:00:00Z", "run-001")

    updated = manager.save_checkpoint(
        "orders", datetime(2026, 12, 28, 11, tzinfo=timezone.utc), "run-002"
    )

    assert manager.get_checkpoint("orders") == updated
    assert updated["last_processed_timestamp"] == "2026-12-28T11:00:00+00:00"
    assert updated["run_id"] == "run-002"


def test_checkpoints_are_kept_separate_by_source(tmp_path):
    manager = CheckpointManager(tmp_path / "checkpoints.json")
    manager.save_checkpoint("orders", "2026-12-28T10:00:00Z", "run-001")
    manager.save_checkpoint("products", "2026-12-28T09:00:00Z", "run-002")

    assert manager.get_checkpoint("orders")["run_id"] == "run-001"
    assert manager.get_checkpoint("products")["run_id"] == "run-002"


@pytest.mark.parametrize("source", ["", "   "])
def test_empty_source_is_rejected(tmp_path, source):
    manager = CheckpointManager(tmp_path / "checkpoints.json")

    with pytest.raises(ValueError):
        manager.save_checkpoint(source, "2026-12-28T10:00:00Z", "run-001")


def test_non_string_source_is_rejected(tmp_path):
    manager = CheckpointManager(tmp_path / "checkpoints.json")

    with pytest.raises(TypeError):
        manager.get_checkpoint(None)


@pytest.mark.parametrize("run_id", ["", "   "])
def test_empty_run_id_is_rejected(tmp_path, run_id):
    manager = CheckpointManager(tmp_path / "checkpoints.json")

    with pytest.raises(ValueError):
        manager.save_checkpoint("orders", "2026-12-28T10:00:00Z", run_id)


@pytest.mark.parametrize(
    ("timestamp", "error"),
    [(None, TypeError), ("not-a-timestamp", ValueError)],
)
def test_invalid_timestamp_is_rejected(tmp_path, timestamp, error):
    manager = CheckpointManager(tmp_path / "checkpoints.json")

    with pytest.raises(error):
        manager.save_checkpoint("orders", timestamp, "run-001")
