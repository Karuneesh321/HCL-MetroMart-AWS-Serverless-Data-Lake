
import json
import pytest
from datetime import datetime, timezone

from src.ingestion.local_storage import LocalStorage
from src.ingestion.ingestion_ledger import IngestionLedger
from src.ingestion.batch_ingestion import BatchIngestion
from src.ingestion.stream_simulator import StreamSimulator


def create_test_components(tmp_path):
    storage = LocalStorage(base_path=tmp_path / "data")
    ledger = IngestionLedger(
        ledger_path=tmp_path / "data" / "state" / "ingestion_ledger.json"
    )
    return storage, ledger


def test_local_storage_directories(tmp_path):
    storage, _ = create_test_components(tmp_path)
    assert (storage.raw_path / "orders").is_dir()
    assert (storage.raw_path / "customers").is_dir()
    assert (storage.raw_path / "products").is_dir()
    assert storage.events_path.is_dir()


def test_batch_ingestion_success(tmp_path):
    storage, ledger = create_test_components(tmp_path)
    source = tmp_path / "orders.csv"
    source.write_text(
        "order_id,customer_id,product_id,quantity,unit_price,discount,channel,city,order_timestamp\n"
        "ORD001,CUST001,PROD001,2,500,20,web,Bengaluru,2026-12-28T10:30:00Z\n",
        encoding="utf-8",
    )

    result = BatchIngestion(storage, ledger).ingest_file(source)

    assert result["status"] == "success"
    assert (storage.raw_path / "orders" / "orders.csv").is_file()


def test_batch_duplicate_prevention(tmp_path):
    storage, ledger = create_test_components(tmp_path)
    source = tmp_path / "orders.csv"
    source.write_text(
        "order_id,customer_id,product_id,quantity,unit_price,discount,channel,city,order_timestamp\n"
        "ORD001,CUST001,PROD001,2,500,20,web,Bengaluru,2026-12-28T10:30:00Z\n",
        encoding="utf-8",
    )

    ingestion = BatchIngestion(storage, ledger)
    first = ingestion.ingest_file(source)
    second = ingestion.ingest_file(source)

    assert first["status"] == "success"
    assert second["status"] == "skipped"


def test_stream_event_success(tmp_path):
    storage, ledger = create_test_components(tmp_path)
    simulator = StreamSimulator(storage, ledger)

    event = {
        "event_id": "EVT001",
        "event_type": "ORDER_CREATED",
        "order_id": "ORD001",
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "source": "web",
    }

    result = simulator.ingest_event(event)

    assert result["status"] == "success"
    assert (storage.events_path / "EVT001.json").is_file()


def test_stream_duplicate_prevention(tmp_path):
    storage, ledger = create_test_components(tmp_path)
    simulator = StreamSimulator(storage, ledger)

    event = {
        "event_id": "EVT002",
        "event_type": "ORDER_CREATED",
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
    }

    first = simulator.ingest_event(event)
    second = simulator.ingest_event(event)

    assert first["status"] == "success"
    assert second["status"] == "skipped"


def test_late_event_detection(tmp_path):
    storage, ledger = create_test_components(tmp_path)
    simulator = StreamSimulator(storage, ledger)

    event = {
        "event_id": "EVT_LATE_001",
        "event_type": "ORDER_CREATED",
        "event_timestamp": "2026-12-27T10:30:00Z",
    }

    result = simulator.ingest_event(event)

    assert result["status"] == "success"
    assert result["late_event"] is True


def test_stream_event_time_and_ingestion_time(tmp_path):
    storage, ledger = create_test_components(tmp_path)
    simulator = StreamSimulator(storage, ledger)

    event = {
        "event_id": "EVT003",
        "event_type": "ORDER_CREATED",
        "event_time": datetime.now(timezone.utc).isoformat(),
    }

    result = simulator.ingest_event(event)

    assert result["status"] == "success"

    saved_event = json.loads(
        (storage.events_path / "EVT003.json").read_text(encoding="utf-8")
    )

    assert saved_event["event_time"] == event["event_time"]
    assert saved_event["event_timestamp"] == event["event_time"]
    assert "ingestion_time" in saved_event


def test_stream_nested_payload_preserved(tmp_path):
    storage, ledger = create_test_components(tmp_path)
    simulator = StreamSimulator(storage, ledger)

    event = {
        "event_id": "EVT004",
        "event_type": "ORDER_CREATED",
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "order_id": "ORD004",
        "payload": {"quantity": 2, "amount": 500},
    }

    result = simulator.ingest_event(event)

    assert result["status"] == "success"

    saved_event = json.loads(
        (storage.events_path / "EVT004.json").read_text(encoding="utf-8")
    )

    assert saved_event["payload"] == event["payload"]
    assert saved_event["order_id"] == "ORD004"


def test_stream_rejects_mismatched_timestamps(tmp_path):
    storage, ledger = create_test_components(tmp_path)
    simulator = StreamSimulator(storage, ledger)

    event = {
        "event_id": "EVT005",
        "event_type": "ORDER_CREATED",
        "event_time": "2026-12-28T10:00:00Z",
        "event_timestamp": "2026-12-28T11:00:00Z",
    }

    with pytest.raises(ValueError, match="must match"):
        simulator.ingest_event(event)
