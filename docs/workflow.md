
# MetroMart – Batch and Streaming Ingestion Workflow

## 1. Overview

The ingestion module receives batch CSV files and streaming JSON events and stores them in the local data lake.

The implementation simulates AWS S3 using local folders. It supports input validation, duplicate prevention, ingestion tracking and late-event detection.

## 2. Batch Ingestion Workflow

Implemented in `src/ingestion/batch_ingestion.py`.

### Processing Steps

1. Receive an input CSV file.
2. Check whether the source file exists.
3. Validate the CSV extension and header.
4. Check the required columns for the proposed orders dataset.
5. Generate a SHA-256 hash for the file.
6. Check the ingestion ledger for previously processed files.
7. Skip duplicate files.
8. Copy valid files into the appropriate raw storage folder.
9. Record successful processing in the ingestion ledger.

### Proposed Orders Input Fields

These fields are proposed and pending approval of the common data contract.

| Field | Purpose |
|---|---|
| order_id | Unique order identifier |
| customer_id | Customer identifier |
| product_id | Product identifier |
| quantity | Ordered quantity |
| unit_price | Price per unit |
| discount | Discount amount |
| channel | Order source |
| city | Order city |
| order_timestamp | Order creation timestamp |

## 3. Streaming Ingestion Workflow

Implemented in `src/ingestion/stream_simulator.py`.

### Processing Steps

1. Receive a JSON event.
2. Validate the required event fields.
3. Extract and validate the event ID.
4. Parse the event timestamp and verify its timezone.
5. Check the ingestion ledger for duplicate events.
6. Identify whether the event is late-arriving.
7. Store the event as a JSON file.
8. Record the event ID in the ingestion ledger.

### Proposed JSON Event Structure

This structure is proposed and pending common data contract approval.

```json
{
  "event_id": "EVT001",
  "event_type": "ORDER_CREATED",
  "order_id": "ORD001",
  "event_timestamp": "2026-12-28T10:30:00Z",
  "source": "web"
}
```

## 4. Local S3 Storage Simulation

Implemented in `src/ingestion/local_storage.py`.

| Local Path | Purpose |
|---|---|
| data/raw/orders/ | Raw order CSV files |
| data/raw/customers/ | Raw customer files |
| data/raw/products/ | Raw product files |
| data/streaming/events/ | Incoming JSON events |
| data/quarantine/ | Invalid input files |
| data/state/ | Ingestion ledger and processing state |

These folders simulate Amazon S3 locally. They are not actual AWS S3 buckets.

## 5. Ingestion Ledger

Implemented in `src/ingestion/ingestion_ledger.py`.

The ledger is stored in `data/state/ingestion_ledger.json`.

It maintains two sections:

- Files: Tracks processed batch files using SHA-256 identifiers.
- Events: Tracks processed streaming events using event IDs.

This prevents the same file or event from being processed more than once.

## 6. Duplicate Prevention

### Batch Files

A SHA-256 hash is generated from the file content. If the hash already exists in the ledger, the file is skipped.

### Streaming Events

Each event is checked using its unique event ID. Previously processed events are skipped.

## 7. Late-Arriving Event Detection

The streaming module compares the event timestamp with the current UTC time.

The default late-event threshold is 300 seconds (5 minutes).

Events older than this threshold are identified with `late_event: True`. They are still stored successfully and recorded in the ledger.

## 8. Testing and Validation

Automated tests are implemented in `tests/test_ingestion.py`.

The following six test cases passed:

1. Local storage directory creation.
2. Successful batch ingestion.
3. Batch duplicate prevention.
4. Successful streaming event ingestion.
5. Streaming duplicate prevention.
6. Late-event detection.

**Test result: 6 passed in 0.37 seconds.**

Command:

```powershell
python -m pytest tests/test_ingestion.py -v
```

## 9. Implementation Files

| File | Responsibility |
|---|---|
| src/ingestion/batch_ingestion.py | CSV ingestion and validation |
| src/ingestion/stream_simulator.py | JSON streaming simulation |
| src/ingestion/local_storage.py | Local S3 storage simulation |
| src/ingestion/ingestion_ledger.py | File and event tracking |
| tests/test_ingestion.py | Automated ingestion tests |

## 10. AWS-to-Local Mapping

| AWS Service | Local Implementation |
|---|---|
| Amazon S3 | Local folder-based data lake |
| Amazon Kinesis | Python streaming event simulator |

**Deployment Note:** The current implementation is a local AWS-service simulation. It does not represent a completed deployment on AWS.

## 11. Batch Ingestion Flowchart

```mermaid
flowchart TD
    A([Start]) --> B[Receive CSV file]
    B --> C{File exists?}
    C -- No --> D[Raise file not found error]
    C -- Yes --> E[Validate CSV extension and header]
    E --> F{Valid CSV?}
    F -- No --> G[Reject invalid input]
    F -- Yes --> H[Validate required columns]
    H --> I[Generate SHA-256 hash]
    I --> J{Already processed?}
    J -- Yes --> K[Skip duplicate file]
    J -- No --> L[Store in raw zone]
    L --> M[Update ingestion ledger]
    M --> N([Complete])
```

## 12. Streaming Ingestion Flowchart

```mermaid
flowchart TD
    A([Start]) --> B[Receive JSON event]
    B --> C[Validate event fields]
    C --> D{Valid event?}
    D -- No --> E[Reject invalid event]
    D -- Yes --> F[Extract event ID]
    F --> G[Validate timestamp and timezone]
    G --> H{Already processed?}
    H -- Yes --> I[Skip duplicate event]
    H -- No --> J[Check event lateness]
    J --> K[Store JSON event]
    K --> L[Update ingestion ledger]
    L --> M([Complete])
```
