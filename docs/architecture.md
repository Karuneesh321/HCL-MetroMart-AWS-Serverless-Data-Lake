# MetroMart Data Lake Architecture

## 1. Overview and Objectives

MetroMart is a hackathon project for a modular retail data lake. It demonstrates batch and streaming ingestion, data quality, incremental processing, recovery, security, and SQL analytics.

The current implementation uses local AWS-service simulations. No live AWS deployment is claimed.

### Objectives

- Ingest batch files and streaming events.
- Store raw data in a local data lake.
- Validate, standardise, and deduplicate records.
- Maintain checkpoints and watermarks.
- Support recovery and incremental processing.
- Publish curated Parquet data.
- Enable SQL analytics and dashboard reporting.
- Demonstrate security and monitoring.

## 2. Overall System Architecture

```mermaid
flowchart LR
    S[Retail Source Systems] --> B[Batch CSV Files]
    S --> E[Streaming JSON Events]

    B --> BI[Batch Ingestion]
    E --> SS[Python Stream Simulator]

    BI --> RAW[Raw Data Zone]
    SS --> RAW

    RAW --> ORCH[Pipeline Orchestration]
    ORCH --> TRANS[PySpark Transformation]

    TRANS --> VALID{Data Quality Check}
    VALID -->|Valid| CUR[Curated Parquet]
    VALID -->|Invalid| Q[Quarantine Zone]

    CUR --> CAT[Metadata and Catalog]
    CAT --> SQL[DuckDB SQL Analytics]
    SQL --> DASH[Streamlit Dashboard]

    ORCH --> STATE[Checkpoint and Watermark]
    STATE --> ORCH

    ORCH --> MON[Monitoring and Logging]
    TRANS --> MON
    SQL --> MON
```

## 3. AWS Services and Local Counterparts

| AWS Component | Local Implementation |
|---|---|
| Amazon S3 | Local folder-based data lake |
| Amazon Kinesis | Python streaming simulator |
| AWS Glue / PySpark | PySpark transformation |
| AWS Glue Data Catalog | JSON schema registry and metadata |
| Amazon Athena | DuckDB SQL |
| AWS Step Functions | Python orchestration |
| Amazon CloudWatch | Python logging and monitoring |
| AWS IAM | Local access-control simulation |
| AWS KMS | Local encryption implementation |

These mappings represent the intended AWS architecture and local development implementation. They do not indicate that AWS services have been deployed.

## 4. Batch and Streaming Ingestion

The ingestion module is implemented and merged into the `develop` branch.

### 4.1 Batch Ingestion

Implemented in `src/ingestion/batch_ingestion.py`.

Processing steps:

1. Receive a CSV input file.
2. Verify that the source file exists.
3. Validate the CSV extension and header.
4. Validate the required orders columns.
5. Generate a SHA-256 file hash.
6. Check the ingestion ledger.
7. Skip previously processed files.
8. Store valid files in the appropriate raw dataset folder.
9. Record successful ingestion in the ledger.

### 4.2 Streaming Ingestion

Implemented in `src/ingestion/stream_simulator.py`.

Processing steps:

1. Receive a JSON event.
2. Validate required event fields.
3. Extract and validate the event ID.
4. Validate the event timestamp and timezone.
5. Check the ingestion ledger for duplicate events.
6. Detect late-arriving events.
7. Store the event as a JSON file.
8. Record the event ID in the ledger.

The default late-event threshold is 300 seconds (5 minutes). Late events are identified and stored successfully.

### 4.3 Ingestion Flowchart

```mermaid
flowchart TD
    A([Start]) --> B{Input Type}

    B -->|CSV Batch| C[Validate CSV File]
    B -->|JSON Event| D[Validate Event Fields]

    C --> E[Generate SHA-256 Hash]
    D --> F[Extract Event ID]

    E --> G{File Already Processed?}
    F --> H{Event Already Processed?}

    G -->|Yes| I[Skip Duplicate File]
    G -->|No| J[Store in Raw Dataset Folder]

    H -->|Yes| K[Skip Duplicate Event]
    H -->|No| L[Check Late Event Threshold]

    L --> M[Store JSON Event]

    J --> N[Update Ingestion Ledger]
    M --> N

    N --> O([Complete])
    I --> O
    K --> O
```

### 4.4 Local Storage Structure

| Path | Purpose |
|---|---|
| `data/raw/orders/` | Raw order CSV files |
| `data/raw/customers/` | Raw customer files |
| `data/raw/products/` | Raw product files |
| `data/streaming/events/` | Streaming JSON events |
| `data/quarantine/` | Invalid input files |
| `data/state/` | Ingestion ledger and state |

### 4.5 Ingestion Ledger

Implemented in `src/ingestion/ingestion_ledger.py`.

The ledger is stored in `data/state/ingestion_ledger.json`.

It maintains:

- Processed batch files using SHA-256 identifiers.
- Processed streaming events using event IDs.
- Processing timestamps and statuses.

This prevents duplicate files and events from being processed again.

### 4.6 Ingestion Testing

The six ingestion tests cover:

1. Local storage directory creation.
2. Successful batch ingestion.
3. Batch duplicate prevention.
4. Successful streaming event ingestion.
5. Streaming duplicate prevention.
6. Late-event detection.

All six ingestion tests passed.

## 5. PySpark Transformation and Data Quality

The intended transformation process standardises and validates raw data before publishing curated Parquet files.

```mermaid
flowchart TD
    A[Raw Data] --> B[Read Input Data]
    B --> C[Standardisation]
    C --> D[Data Quality Validation]
    D --> E{Validation Result}

    E -->|Valid| F[Deduplication]
    E -->|Invalid| G[Quarantine Records]

    F --> H[Transform and Enrich]
    H --> I[Write Curated Parquet]
    I --> J[Update Metadata]
```

The transformation implementation and shared data contract must be confirmed with the transformation owner.

Pending details include:

- Final curated schemas.
- Field data types.
- Validation rules.
- Deduplication keys.
- Parquet partitioning strategy.
- Quarantine record format.

## 6. Incremental Processing, Watermark and Checkpoint

The project includes separate watermark and checkpoint managers.

```mermaid
flowchart TD
    A[Pipeline Execution] --> B[Read Watermark]
    B --> C[Identify New Records]
    C --> D[Process Records]
    D --> E[Write Output]
    E --> F[Save Checkpoint]
    F --> G[Update Watermark]
    G --> H[Complete]
```

### Watermark Manager

Implemented in `src/orchestration/watermark_manager.py`.

- Maintains timestamps for individual sources.
- Stores state in `data/state/watermarks.json`.
- Normalises timestamps to UTC.
- Rejects backward timestamp movement.
- Supports reading existing watermark values.

### Checkpoint Manager

Implemented in `src/orchestration/checkpoint_manager.py`.

- Maintains checkpoint information per source.
- Stores state in `data/state/checkpoints.json`.
- Records source, processed timestamp, run ID, and update time.
- Supports checkpoint retrieval and updates.
- Uses a temporary file and `os.replace` for state-file replacement.

The managers currently provide independent state operations. Their integration into an end-to-end incremental processing and recovery workflow requires further confirmation and testing.

## 7. Catalog, SQL Analytics and Dashboard

```mermaid
flowchart LR
    A[Curated Parquet] --> B[Metadata and Catalog]
    B --> C[DuckDB SQL Analytics]
    C --> D[Query Results]
    D --> E[Streamlit Dashboard]
```

The intended AWS architecture uses Glue Data Catalog and Athena. The local implementation uses JSON metadata, DuckDB, and Streamlit.

The analytics owner will confirm final curated schemas, SQL outputs, and dashboard integration.

## 8. Security and Monitoring

```mermaid
flowchart TD
    A[User or Pipeline] --> B[Access Control]
    B -->|Allowed| C[Data Access]
    B -->|Denied| D[Reject Access]

    C --> E[Data Protection]
    D --> F[Log Security Event]
    E --> G[Monitoring]
    F --> G

    G --> H[Python Logging and Monitoring]
```

Security and monitoring objectives include:

- Access control.
- Sensitive data protection.
- Encryption.
- Operational logging.
- Failure monitoring.
- Error tracking.

AWS IAM, KMS, and CloudWatch are the intended cloud services. Local implementations are simulations.

## 9. Integration and Failure Testing

```mermaid
flowchart TD
    A[Code Integration] --> B[Run Unit Tests]
    B --> C[Run Integration Tests]
    C --> D{Test Scenario}

    D --> E[Duplicate Event]
    D --> F[Late Event]
    D --> G[Schema Drift]
    D --> H[Partial Pipeline Failure]
    D --> I[Permission Denial]
    D --> J[Invalid Record]

    E --> K[Verify Results]
    F --> K
    G --> K
    H --> K
    I --> K
    J --> K

    K --> L[Document Test Results]
```

Failure scenarios include duplicate delivery, late events, schema drift, partial failures, permission denial, and malformed records.

A scenario should only be reported as passed after the corresponding test has been executed.

## 10. Current Integration and Testing Status

The following results are verified in the local development environment:

| Component | Status |
|---|---|
| Batch ingestion | Implemented |
| Streaming simulation | Implemented |
| Local S3 storage simulation | Implemented |
| Ingestion ledger | Implemented |
| Duplicate prevention | Implemented |
| Late-event detection | Implemented |
| Checkpoint manager | Implemented |
| Watermark manager | Implemented |
| Ingestion documentation | Added |
| Common architecture documentation | In progress |
| Full local test suite | 20 passed |

Latest full test command:

```powershell
python -m pytest tests/ -v
```

Latest verified result: **20 passed in 0.49 seconds.**

## 11. Important Implementation Notes

- The project currently uses local AWS-service simulations.
- No live AWS deployment is claimed.
- Final curated schemas and transformation details require confirmation from the transformation owner.
- Analytics integration depends on the approved curated data contract.
- End-to-end incremental processing and recovery require further integration.
- Common architecture documentation should be updated as team modules are completed.