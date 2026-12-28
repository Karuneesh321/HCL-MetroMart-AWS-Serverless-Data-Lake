
import json
from pathlib import Path
from datetime import datetime, timezone


class IngestionLedger:
    """Tracks processed files and events using a local JSON ledger."""

    def __init__(self, ledger_path="data/state/ingestion_ledger.json"):
        self.ledger_path = Path(ledger_path)
        self.ledger_path.parent.mkdir(parents=True, exist_ok=True)

        if not self.ledger_path.exists():
            self._save({"files": {}, "events": {}})

    def _load(self):
        try:
            with self.ledger_path.open("r", encoding="utf-8") as file:
                data = json.load(file)
                data.setdefault("files", {})
                data.setdefault("events", {})
                return data
        except (json.JSONDecodeError, OSError):
            raise ValueError("Ingestion ledger is unreadable or corrupted")

    def _save(self, data):
        temporary_path = self.ledger_path.with_suffix(".tmp")
        with temporary_path.open("w", encoding="utf-8") as file:
            json.dump(data, file, indent=4)
        temporary_path.replace(self.ledger_path)

    def is_file_processed(self, file_id):
        return file_id in self._load()["files"]

    def mark_file_processed(self, file_id):
        data = self._load()

        if file_id in data["files"]:
            return False

        data["files"][file_id] = {
            "processed_at": datetime.now(timezone.utc).isoformat(),
            "status": "processed",
        }
        self._save(data)
        return True

    def is_event_processed(self, event_id):
        return event_id in self._load()["events"]

    def mark_event_processed(self, event_id):
        data = self._load()

        if event_id in data["events"]:
            return False

        data["events"][event_id] = {
            "processed_at": datetime.now(timezone.utc).isoformat(),
            "status": "processed",
        }
        self._save(data)
        return True
