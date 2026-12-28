# MetroMart - Streaming Analytics Extension

Contributor: Deekshith R

## Approved Streaming Contract

- Table: stream_events
- Local path: data/curated/stream_events/
- Storage: Snappy Parquet
- Partition: event_date (DATE)
- Timestamp convention: UTC

| Column | Data Type |
|---|---|
| event_id | STRING |
| event_type | STRING |
| event_timestamp | TIMESTAMP |
| ingestion_time | TIMESTAMP |
| order_id | STRING |
| source | STRING |
| payload_json | STRING |
| event_date | DATE (Partition) |

## Implementation

- Added an independent streaming Glue table definition.
- Extended the registration script with configurable schema
  and registration report arguments.
- Preserved all six existing Glue table definitions.
- Preserved all six existing business analytics queries.
- Implemented streaming operational monitoring SQL.

## Monitoring Metrics

- Total and unique events
- Duplicate event IDs
- Missing event IDs and timestamps
- Negative ingestion latency
- Average ingestion latency
- Latest event and ingestion timestamps
- Source-event freshness

Streaming event history is excluded from existing business
KPI queries to prevent duplicate counting.

Late-event classifications remain dependent on the agreed
pipeline watermark policy.

## Testing Results

- Existing analytics regression tests: 19/19 PASS
- Streaming compatibility tests: 7/7 PASS
- Complete regression suite: 26/26 PASS
- Execution time: 3.61 seconds
- Independent registration dry run: PASS

## Live Registration

Once curated streaming Parquet files are available in S3:

    python -m src.catalog.register_curated_tables \
      --definitions config/athena_stream_table_definitions.json \
      --plan-name stream_glue_registration_plan.json \
      --apply

## Current Limitations

The streaming schema, SQL structure and compatibility tests
have been validated offline.

Live Glue registration and Athena streaming query execution
remain pending the integrated streaming Parquet outputs.
