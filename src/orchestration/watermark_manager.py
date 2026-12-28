from datetime import datetime, timezone
from pathlib import Path
import json


class WatermarkManager:
    def __init__(self, state_file="data/state/watermarks.json"):
        self.state_file = Path(state_file)
        self.state_file.parent.mkdir(parents=True, exist_ok=True)

        if not self.state_file.exists():
            self._save({})

    def _load(self):
        with self.state_file.open("r", encoding="utf-8") as file:
            return json.load(file)

    def _save(self, data):
        with self.state_file.open("w", encoding="utf-8") as file:
            json.dump(data, file, indent=4)

    def get_watermark(self, source):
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