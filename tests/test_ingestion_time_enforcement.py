
import json

import pytest

from src.transformation.pipeline import (
    create_spark_session
)

from src.transformation.stream_transformation import (
    read_stream_events,
    clean_stream_events,
    validate_stream_events
)


@pytest.fixture(scope="module")
def validation_result(tmp_path_factory):

    folder = tmp_path_factory.mktemp(
        "ingestion_time_validation"
    )

    def canonical_event(event_id, **changes):

        event = {
            "event_id": event_id,
            "event_type": "ORDER_CREATED",
            "event_time": "2026-12-28T10:00:00Z",
            "ingestion_time": "2026-12-28T10:01:00Z",
            "source": "WEB",
            "payload": {
                "order_id": "ORD001"
            }
        }

        event.update(changes)

        return event

    events = []

    # 1. Valid UTC ingestion timestamp
    events.append(canonical_event("EVT001"))

    # 2. Missing ingestion timestamp
    missing = canonical_event("EVT002")
    missing.pop("ingestion_time")
    events.append(missing)

    # 3. Empty ingestion timestamp
    events.append(
        canonical_event(
            "EVT003",
            ingestion_time=""
        )
    )

    # 4. Null ingestion timestamp
    events.append(
        canonical_event(
            "EVT004",
            ingestion_time=None
        )
    )

    # 5. Invalid ingestion timestamp
    events.append(
        canonical_event(
            "EVT005",
            ingestion_time="invalid"
        )
    )

    # 6. Timestamp without timezone
    events.append(
        canonical_event(
            "EVT006",
            ingestion_time="2026-12-28T10:01:00"
        )
    )

    # 7. Legacy event without ingestion timestamp
    events.append({
        "event_id": "EVT007",
        "event_type": "ORDER_CREATED",
        "event_timestamp": "2026-12-27T10:00:00Z",
        "order_id": "ORD007",
        "source": "WEB"
    })

    # 8. Valid timezone offset
    events.append(
        canonical_event(
            "EVT008",
            ingestion_time="2026-12-28T15:31:00+05:30"
        )
    )

    # 9. Whitespace-only ingestion timestamp
    events.append(
        canonical_event(
            "EVT009",
            ingestion_time="   "
        )
    )

    # 10. Nested payload with legacy timestamp alias
    events.append({
        "event_id": "EVT010",
        "event_type": "ORDER_CREATED",
        "event_timestamp": "2026-12-28T10:00:00Z",
        "payload": {
            "order_id": "ORD010"
        }
    })

    for index, event in enumerate(events):

        path = folder / f"event_{index}.json"

        path.write_text(
            json.dumps(event),
            encoding="utf-8"
        )

    spark = create_spark_session()

    try:

        raw_df = read_stream_events(
            spark,
            sorted(folder.glob("*.json"))
        )

        cleaned_df = clean_stream_events(raw_df)

        valid_df, rejected_df = validate_stream_events(
            cleaned_df
        )

        accepted = {
            row["event_id"]: row.asDict()
            for row in valid_df.collect()
        }

        rejected = {
            row["event_id"]: row.asDict()
            for row in rejected_df.collect()
        }

        return {
            "accepted": accepted,
            "rejected": rejected
        }

    finally:

        spark.stop()


def test_valid_ingestion_time(validation_result):

    assert "EVT001" in validation_result["accepted"]


def test_missing_ingestion_time(validation_result):

    reason = validation_result["rejected"][
        "EVT002"
    ]["rejection_reason"]

    assert "MISSING_INGESTION_TIME" in reason


def test_empty_ingestion_time(validation_result):

    reason = validation_result["rejected"][
        "EVT003"
    ]["rejection_reason"]

    assert "MISSING_INGESTION_TIME" in reason


def test_null_ingestion_time(validation_result):

    reason = validation_result["rejected"][
        "EVT004"
    ]["rejection_reason"]

    assert "MISSING_INGESTION_TIME" in reason


def test_invalid_ingestion_time(validation_result):

    reason = validation_result["rejected"][
        "EVT005"
    ]["rejection_reason"]

    assert "INVALID_INGESTION_TIME" in reason


def test_missing_timezone(validation_result):

    reason = validation_result["rejected"][
        "EVT006"
    ]["rejection_reason"]

    assert "MISSING_INGESTION_TIMEZONE" in reason


def test_legacy_compatibility(validation_result):

    event = validation_result["accepted"]["EVT007"]

    assert event["ingestion_time"] is None


def test_timezone_offset_normalization(validation_result):

    accepted = validation_result["accepted"]

    assert "EVT008" in accepted

    assert (
        accepted["EVT008"]["ingestion_time"]
        == accepted["EVT001"]["ingestion_time"]
    )


def test_whitespace_ingestion_time(validation_result):

    reason = validation_result["rejected"][
        "EVT009"
    ]["rejection_reason"]

    assert "MISSING_INGESTION_TIME" in reason


def test_payload_requires_ingestion_time(validation_result):

    reason = validation_result["rejected"][
        "EVT010"
    ]["rejection_reason"]

    assert "MISSING_INGESTION_TIME" in reason


def test_validation_record_counts(validation_result):

    assert len(validation_result["accepted"]) == 3

    assert len(validation_result["rejected"]) == 7


def test_canonical_ingestion_not_null(validation_result):

    accepted = validation_result["accepted"]

    for event_id in ["EVT001", "EVT008"]:

        assert accepted[event_id]["ingestion_time"] is not None
