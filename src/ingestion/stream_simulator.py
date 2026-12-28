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
        if not isinstance(event, dict):
            raise ValueError("Event must be a JSON object")

        event = event.copy()

        event_id = str(event.get("event_id", "")).strip()
        event_type = event.get("event_type")

        if not event_id:
            raise ValueError("event_id cannot be empty")

        if not isinstance(event_type, str) or not event_type.strip():
            raise ValueError("event_type cannot be empty")

        if Path(event_id).name != event_id or event_id in {".", ".."}:
            raise ValueError("Invalid event_id for filename")

        # Support both canonical and legacy timestamp fields.
        event_time_value = event.get("event_time") or event.get("event_timestamp")

        if not isinstance(event_time_value, str):
            raise ValueError("event_time or event_timestamp is required")

        try:
            event_time = datetime.fromisoformat(
                event_time_value.replace("Z", "+00:00")
            )
        except ValueError:
            raise ValueError("Invalid event timestamp")

        if event_time.tzinfo is None:
            raise ValueError("Event timestamp must include a timezone")

        # Keep the legacy field available for older events.
        event.setdefault("event_timestamp", event_time_value)

        if "event_time" in event and "event_timestamp" in event:
            try:
                legacy_time = datetime.fromisoformat(
                    event["event_timestamp"].replace("Z", "+00:00")
                )
            except (ValueError, AttributeError):
                raise ValueError("Invalid event_timestamp")

            if legacy_time.tzinfo is None or (
                legacy_time.astimezone(timezone.utc)
                != event_time.astimezone(timezone.utc)
            ):
                raise ValueError("event_time and event_timestamp must match")

        if self.ledger.is_event_processed(event_id):
            return {"status": "skipped", "reason": "Duplicate event"}

        now = datetime.now(timezone.utc)

        # Add ingestion_time only on first receipt.
        event.setdefault("ingestion_time", now.isoformat())

        late = (
            now - event_time.astimezone(timezone.utc)
        ).total_seconds() > self.late_threshold_seconds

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