
import json
from pathlib import Path

FIXTURE_DIR = Path("tests/fixtures/stream_events")
FIXTURE_DIR.mkdir(parents=True, exist_ok=True)

events = {

    # Valid event
    "event_001.json": {
        "event_id": "EVT001",
        "event_type": "ORDER_CREATED",
        "event_timestamp": "2026-12-28T10:30:00Z",
        "order_id": "ORD001",
        "source": "web"
    },

    # Valid event
    "event_002.json": {
        "event_id": "EVT002",
        "event_type": "ORDER_CREATED",
        "event_timestamp": "2026-12-28T11:30:00Z",
        "order_id": "ORD002",
        "source": "mobile"
    },

    # Valid late-arriving event
    "event_003.json": {
        "event_id": "EVT003",
        "event_type": "ORDER_CREATED",
        "event_timestamp": "2026-12-27T09:30:00Z",
        "order_id": "ORD003",
        "source": "web"
    },

    # Duplicate event
    "event_duplicate.json": {
        "event_id": "EVT001",
        "event_type": "ORDER_CREATED",
        "event_timestamp": "2026-12-28T10:30:00Z",
        "order_id": "ORD001",
        "source": "web"
    },

    # Missing event ID
    "event_invalid_id.json": {
        "event_id": "",
        "event_type": "ORDER_CREATED",
        "event_timestamp": "2026-12-28T12:30:00Z"
    },

    # Invalid timestamp
    "event_invalid_timestamp.json": {
        "event_id": "EVT004",
        "event_type": "ORDER_CREATED",
        "event_timestamp": "invalid-date"
    },

    # Missing timezone
    "event_missing_timezone.json": {
        "event_id": "EVT005",
        "event_type": "ORDER_CREATED",
        "event_timestamp": "2026-12-28T13:30:00"
    },

    # Missing event type
    "event_missing_type.json": {
        "event_id": "EVT006",
        "event_timestamp": "2026-12-28T14:30:00Z"
    }
}


for filename, event in events.items():

    path = FIXTURE_DIR / filename

    path.write_text(
        json.dumps(event, indent=4),
        encoding="utf-8"
    )

    print(f"Created: {path}")


# Malformed JSON test
malformed_path = FIXTURE_DIR / "event_malformed.json"

malformed_path.write_text(
    '{"event_id": "EVT007", invalid json}',
    encoding="utf-8"
)

print(f"Created: {malformed_path}")

print("\nTotal streaming test files: 9")
print("Streaming test data generated successfully.")
