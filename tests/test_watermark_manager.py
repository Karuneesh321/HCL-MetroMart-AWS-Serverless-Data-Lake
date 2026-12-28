"""Unit tests for the watermark manager.

Author: Karunesh Pandey
Role: Lead Cloud Data Engineer
Project: MetroMart – AWS Serverless Data Lake Platform
Purpose: Verify creation and monotonic watermark updates.
"""

from datetime import datetime, timezone

from src.orchestration.watermark_manager import WatermarkManager


def test_watermark_creation(tmp_path):
    manager = WatermarkManager(tmp_path / "watermarks.json")

    result = manager.update_watermark(
        "orders",
        "2026-12-28T10:00:00Z"
    )

    assert result is True
    assert manager.get_watermark("orders") == "2026-12-28T10:00:00+00:00"


def test_watermark_cannot_move_backwards(tmp_path):
    manager = WatermarkManager(tmp_path / "watermarks.json")

    manager.update_watermark("orders", "2026-12-28T10:00:00Z")

    result = manager.update_watermark(
        "orders",
        "2026-12-28T09:00:00Z"
    )

    assert result is False


def test_watermark_allows_forward_progress(tmp_path):
    manager = WatermarkManager(tmp_path / "watermarks.json")

    manager.update_watermark("orders", "2026-12-28T10:00:00Z")

    result = manager.update_watermark(
        "orders",
        "2026-12-28T11:00:00Z"
    )

    assert result is True
