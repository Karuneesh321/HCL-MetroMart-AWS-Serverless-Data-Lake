
# MetroMart – PySpark Transformation and Data Quality

## 1. Objective

Develop a reliable PySpark-based transformation pipeline for
batch and streaming datasets, ensuring data accuracy,
consistency, privacy and downstream analytics readiness.

## 2. Responsibilities

- Batch and streaming data transformation.
- Schema validation and standardization.
- Data cleaning and type conversion.
- Business rule validation.
- Deterministic deduplication.
- Invalid record quarantine.
- Data quality reporting and reconciliation.
- Partitioned Parquet generation.
- Automated testing and documentation.

## 3. Tools and Technologies

- Python
- Apache PySpark
- PyArrow
- Apache Parquet
- Snappy Compression
- Pytest
- JSON and CSV
- VS Code
- Git and GitHub

## 4. Supported Datasets

| Dataset | Input Format | Curated Partition |
|---|---|---|
| Orders | CSV | order_date |
| Payments | CSV | payment_date |
| Inventory Events | CSV | event_date |
| Delivery Events | CSV | event_date |
| Customers | CSV | Unpartitioned |
| Streaming Events | JSON | event_date |

## 5. Technical Implementation

### Schema Validation

- Standardizes column names.
- Detects missing required columns.
- Detects duplicate column names.
- Handles unexpected additional columns.
- Prevents incompatible batch schemas from processing.

### Data Cleaning

- Removes unnecessary whitespace.
- Standardizes categorical values.
- Converts timestamps and numerical data types.
- Handles invalid type conversions.

### Data Validation

- Validates mandatory identifiers.
- Checks timestamps and monetary values.
- Validates positive order quantities.
- Validates applicable business status values.
- Quarantines invalid records with rejection reasons.

### Deduplication

- Uses business identifiers to identify duplicates.
- Uses timestamps and deterministic hashing.
- Retains one record per business identifier.
- Transfers duplicate records to quarantine.

### Business Transformation

Gross Amount = Quantity × Unit Price

Net Amount = Gross Amount - Discount

Date-based partition columns are derived from timestamps.

### Privacy Protection

Customer email addresses are excluded from curated customer
records.

### Streaming Transformation

- Reads individual multiline JSON event files.
- Standardizes event identifiers and event types.
- Validates timestamps and timezone information.
- Handles malformed JSON records.
- Removes duplicate event identifiers.
- Preserves valid historical events.
- Generates date-partitioned curated Parquet files.

## 6. Output Structure

    data/
    ├── raw/
    ├── streaming/
    │   └── events/
    ├── curated/
    │   ├── orders/
    │   ├── payments/
    │   ├── inventory_events/
    │   ├── delivery_events/
    │   ├── customers/
    │   └── stream_events/
    └── quarantine/
        └── <dataset>/<run_id>/

    reports/
    └── data_quality/
        └── <dataset>_<run_id>.json

## 7. Data Quality Metrics

- Input record count.
- Accepted record count.
- Rejected record count.
- Duplicate record count.
- Total quarantined records.
- Data quality score.
- Rejection rate.
- Rejection reason breakdown.
- Reconciliation difference.
- Reconciliation status.

Reconciliation formula:

Input = Accepted + Rejected + Duplicates

## 8. Testing Results

### Batch Transformation

| Dataset | Input | Accepted | Rejected | Duplicates |
|---|---:|---:|---:|---:|
| Orders | 10 | 4 | 5 | 1 |
| Payments | 6 | 3 | 2 | 1 |
| Inventory Events | 6 | 3 | 2 | 1 |
| Delivery Events | 6 | 3 | 2 | 1 |
| Customers | 6 | 3 | 2 | 1 |
| Total | 34 | 16 | 13 | 5 |

Total quarantined records: 18

Total accepted order net amount: INR 2,930

Reconciliation status: PASSED

### Streaming Transformation

| Metric | Result |
|---|---:|
| Input events | 9 |
| Accepted events | 3 |
| Rejected events | 5 |
| Duplicate events | 1 |
| Total quarantined | 6 |
| Reconciliation difference | 0 |

Reconciliation status: PASSED

### Combined Results

| Metric | Result |
|---|---:|
| Total input | 43 |
| Total accepted | 19 |
| Total rejected | 18 |
| Total duplicates | 6 |
| Total quarantined | 24 |

### Automated Testing

| Test Suite | Passed |
|---|---:|
| Batch Transformation | 20 |
| Schema Validation | 6 |
| Streaming Transformation | 12 |
| Total | 38 |

All 38 tests passed across the three local test suites.

## 9. Challenges and Solutions

### Windows Hadoop Compatibility

Native Spark Parquet writing encountered Hadoop-related
configuration issues on Windows.

Solution:
Used PyArrow to write Snappy-compressed Parquet files while
retaining PySpark for data transformation.

### Invalid and Duplicate Records

Source datasets contained invalid values and duplicate
identifiers.

Solution:
Implemented validation, deterministic deduplication and
quarantine with detailed rejection reasons.

### Schema Drift

Unexpected or missing source columns could cause processing
failures.

Solution:
Implemented schema validation and controlled handling of
additional columns.

### Streaming Integration

Streaming ingestion stores individual multiline JSON files.

Solution:
Implemented a separate transformation module compatible with
the confirmed ingestion event format.

## 10. AWS Service Mapping

| Local Implementation | AWS Equivalent |
|---|---|
| Raw folders | Amazon S3 Raw Zone |
| Local streaming JSON | Kinesis and S3 event storage |
| PySpark transformation | AWS Glue ETL |
| Curated Parquet folders | Amazon S3 Curated Zone |
| Quarantine folders | Amazon S3 Quarantine Zone |
| JSON quality reports | S3 reports and monitoring integration |
| Curated dataset schemas | AWS Glue Data Catalog |
| Downstream analytics | Amazon Athena |

## 11. Current Limitations

- Testing was performed using synthetic datasets.
- Production-scale dataset testing remains pending.
- PyArrow writing collects data into local memory.
- Streaming processing is a batch simulation rather than
  continuous Spark Structured Streaming.
- Curated outputs use full snapshot replacement.
- Cross-run idempotency, watermarking and recovery require
  integration with the reliability module.
- Additional streaming payload fields require confirmation.
- Batch ingestion filenames and schemas require alignment.
- Live AWS integration has not been independently verified.

## 12. Future Enhancements

- Distributed Spark Parquet writing on AWS Glue.
- Incremental partition processing.
- Large-scale performance testing.
- Streaming payload schema expansion.
- Integration with checkpoint and watermark management.
- Automated AWS monitoring and alerting.
- Atomic output publishing and failure recovery.

## 13. Team Contribution

Delivered reusable PySpark transformation modules, curated
Parquet datasets, data quality reports, schema validation,
quarantine outputs, reconciliation logic, automated tests
and technical documentation.

Shared initial batch curated outputs and schema information
for downstream catalog and analytics integration.


## Streaming Contract and Incremental Processing Enhancement

### Implemented Enhancements

- Aligned streaming transformation with the approved eight-column Glue Catalog schema.
- Supported canonical and legacy JSON event formats.
- Normalized event timestamps to UTC.
- Extracted nested order identifiers and serialized payloads into `payload_json`.
- Preserved original event timestamps and first ingestion timestamps during replay.
- Implemented controlled schema evolution for historical Parquet datasets.
- Prevented duplicate insertion and conflicting historical event updates.
- Preserved historical partitions while accepting late-arriving events.
- Implemented staged Parquet publishing and failure recovery.
- Rejected sensitive email fields within streaming payloads.

### Testing and Validation

| Test Category | Passed |
|---|---:|
| Batch Transformation | 20 |
| Schema Validation | 6 |
| Streaming Transformation | 12 |
| Safe Parquet Writer | 6 |
| Input Resolution | 8 |
| Incremental Writer | 10 |
| Incremental Integration | 8 |
| Streaming Schema Evolution | 10 |
| Streaming Contract | 23 |
| Migration and Failure Recovery | 11 |
| **Total** | **114** |

### Current Limitations

- Processing and recovery have been validated in a local simulation environment.
- Incremental publishing currently uses a merged snapshot rather than distributed partition-level updates.
- Concurrent writes and AWS-level transactional recovery are not yet verified.
- Streaming events remain separate from business datasets to prevent double counting.
- Actual ingestion compatibility, event-specific validation rules and business dataset update rules require coordinated integration testing.
- Record-count reconciliation does not independently guarantee successful curated publishing.
## Mandatory Ingestion Timestamp Enforcement

- Ingestion timestamps are mandatory for identifiable canonical streaming events.
- Missing, null, empty and whitespace-only canonical ingestion timestamps are rejected.
- Invalid timestamps and timestamps without timezone information are rejected.
- Valid timezone offsets are normalized to UTC.
- Legacy flat events retain null ingestion timestamps when historical values are unavailable.
- Original ingestion timestamps remain preserved during replay.
- Newly ingested events must follow the canonical format at the ingestion layer.

### Updated Test Results

- Existing regression tests: 114 passed.
- Additional ingestion timestamp enforcement tests: 12 passed.
- Combined regression suite: 126 passed.
- Failed tests: 0.

The approved curated schema remains unchanged.