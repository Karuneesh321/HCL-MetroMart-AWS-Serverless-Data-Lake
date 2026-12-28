"""Persist per-source pipeline checkpoints safely.

Author: Karunesh Pandey
Role: Lead Cloud Data Engineer
Project: MetroMart – AWS Serverless Data Lake Platform
Purpose: Store source progress and run metadata using atomic JSON updates.
"""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import tempfile


class CheckpointManager:
    """Read and atomically update pipeline checkpoints stored as JSON."""

    def __init__(self, state_file="data/state/checkpoints.json"):
        self.state_file = Path(state_file)
        self.state_file.parent.mkdir(parents=True, exist_ok=True)

        if not self.state_file.exists():
            self._save({})

    def _load(self):
        """Load all checkpoints, treating a missing file as empty state."""
        try:
            with self.state_file.open("r", encoding="utf-8") as file:
                data = json.load(file)
        except FileNotFoundError:
            return {}

        if not isinstance(data, dict):
            raise ValueError("Checkpoint state must be a JSON object")
        return data

    def _save(self, data):
        """Write state to a sibling temporary file and atomically replace it."""
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        temporary_path = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=self.state_file.parent,
                prefix=f".{self.state_file.name}.",
                suffix=".tmp",
                delete=False,
            ) as file:
                temporary_path = Path(file.name)
                json.dump(data, file, indent=4)
                file.flush()
                os.fsync(file.fileno())
            os.replace(temporary_path, self.state_file)
        finally:
            if temporary_path is not None and temporary_path.exists():
                temporary_path.unlink()

    def get_checkpoint(self, source):
        """Return a source checkpoint, or ``None`` when it has not run yet."""
        self._validate_source(source)
        return self._load().get(source)

    def save_checkpoint(self, source, last_processed_timestamp, run_id):
        """Save the latest progress and run ID for one pipeline source."""
        self._validate_source(source)
        self._validate_run_id(run_id)
        processed_time = self._parse_timestamp(last_processed_timestamp)
        updated_at = datetime.now(timezone.utc)

        data = self._load()
        current = data.get(source)
        if current is not None:
            current_time = self._parse_timestamp(current["last_processed_timestamp"])
            if processed_time < current_time:
                return current
        data[source] = {
            "source": source,
            "last_processed_timestamp": processed_time.isoformat(),
            "run_id": run_id,
            "updated_at": updated_at.isoformat(),
        }
        self._save(data)
        return data[source]

    @staticmethod
    def _validate_source(source):
        if not isinstance(source, str):
            raise TypeError("Source must be a string")
        if not source.strip():
            raise ValueError("Source cannot be empty")

    @staticmethod
    def _validate_run_id(run_id):
        if not isinstance(run_id, str):
            raise TypeError("Run ID must be a string")
        if not run_id.strip():
            raise ValueError("Run ID cannot be empty")

    @staticmethod
    def _parse_timestamp(timestamp):
        if isinstance(timestamp, str):
            try:
                timestamp = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
            except ValueError as error:
                raise ValueError("Timestamp must be a valid ISO 8601 value") from error

        if not isinstance(timestamp, datetime):
            raise TypeError("Timestamp must be a datetime or ISO string")

        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
        return timestamp.astimezone(timezone.utc)
