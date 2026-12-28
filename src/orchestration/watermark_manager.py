"""Persist per-source watermarks for incremental processing.

Author: Karunesh Pandey
Role: Lead Cloud Data Engineer
Project: MetroMart – AWS Serverless Data Lake Platform
Purpose: Store and retrieve source watermarks with UTC normalization.
"""

from datetime import datetime, timezone
from pathlib import Path
import json
import os
import tempfile


class WatermarkManager:
    def __init__(self, state_file="data/state/watermarks.json"):
        self.state_file = Path(state_file)
        self.state_file.parent.mkdir(parents=True, exist_ok=True)

        if not self.state_file.exists():
            self._save({})

    def _load(self):
        try:
            with self.state_file.open("r", encoding="utf-8") as file:
                data = json.load(file)
        except FileNotFoundError:
            return {}
        except (json.JSONDecodeError, OSError) as error:
            raise ValueError(f"Watermark state is unreadable: {self.state_file}") from error
        if not isinstance(data, dict):
            raise ValueError("Watermark state must be a JSON object")
        return data

    def _save(self, data):
        temporary_path = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=self.state_file.parent,
                prefix=f".{self.state_file.name}.", suffix=".tmp", delete=False,
            ) as file:
                temporary_path = Path(file.name)
                json.dump(data, file, indent=4)
                file.flush()
                os.fsync(file.fileno())
            os.replace(temporary_path, self.state_file)
        finally:
            if temporary_path is not None and temporary_path.exists():
                temporary_path.unlink()

    def get_watermark(self, source):
        if not isinstance(source, str) or not source.strip():
            raise ValueError("Source cannot be empty")
        return self._load().get(source)

    def update_watermark(self, source, timestamp):
        if not source:
            raise ValueError("Source cannot be empty")

        new_time = self._parse_timestamp(timestamp)
        data = self._load()
        current = data.get(source)

        if current:
            current_time = self._parse_timestamp(current)

            # Watermarks must never move backwards.
            if new_time < current_time:
                return False

        data[source] = new_time.isoformat()
        self._save(data)
        return True

    @staticmethod
    def _parse_timestamp(timestamp):
        if isinstance(timestamp, str):
            timestamp = datetime.fromisoformat(
                timestamp.replace("Z", "+00:00")
            )

        if not isinstance(timestamp, datetime):
            raise TypeError("Timestamp must be a datetime or ISO string")

        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)

        return timestamp.astimezone(timezone.utc)
