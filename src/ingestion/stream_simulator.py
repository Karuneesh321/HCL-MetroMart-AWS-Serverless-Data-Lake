
import json
from datetime import datetime, timezone
from pathlib import Path

from src.ingestion.local_storage import LocalStorage
from src.ingestion.ingestion_ledger import IngestionLedger


class StreamSimulator:
    """Simulates streaming events using local JSON storage."""

    def __init__(self, storage=None, ledger=None, late_threshold_seconds=300):
        self.storage = storage or LocalStorage()
        self.ledger = ledger or IngestionLedger()
        self.late_threshold_seconds = late_threshold_seconds

    def ingest_event(self, event):
        required_fields = {
            "event_id",
            "event_type",
            "event_timestamp",
        }

        if not isinstance(event, dict):
            raise ValueError("Event must be a JSON object")

        if not required_fields.issubset(event):
            raise ValueError("Event is missing required fields")

        event_id = str(event["event_id"]).strip()

        if not event_id:
            raise ValueError("event_id cannot be empty")

        try:
            event_time = datetime.fromisoformat(
                event["event_timestamp"].replace("Z", "+00:00")
            )
        except (ValueError, AttributeError):
            raise ValueError("Invalid event_timestamp")

        if event_time.tzinfo is None:
            raise ValueError("event_timestamp must include a timezone")

        if self.ledger.is_event_processed(event_id):
            return {"status": "skipped", "reason": "Duplicate event"}

        now = datetime.now(timezone.utc)
        late = (now - event_time.astimezone(timezone.utc)).total_seconds() > self.late_threshold_seconds

        filename = f"{event_id}.json"
        destination = self.storage.store_stream_event(
            filename,
            json.dumps(event, indent=4),
        )

        self.ledger.mark_event_processed(event_id)

        return {
            "status": "success",
            "event_id": event_id,
            "destination": str(destination),
            "late_event": late,
        }
