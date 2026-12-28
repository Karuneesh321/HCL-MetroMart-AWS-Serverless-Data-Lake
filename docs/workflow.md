# MetroMart Processing Workflow

## Local data path

The repository's normal development path uses local files as AWS-service counterparts. Batch CSV files and simulated JSON events are stored beneath `data/raw/` and `data/streaming/events/`. `LocalStorage` provides the folder-based storage implementation; ingestion ledgers help skip already-seen batch files and event IDs.

## Batch processing

The transformation pipeline resolves the five existing batch datasets: `orders`, `payments`, `inventory_events`, `delivery_events`, and `customers`. For each dataset it validates the input schema, cleans and validates records, separates rejected rows, deduplicates, transforms, creates a quality report, and publishes curated Parquet using the existing safe writer. The pipeline owns each dataset's business key and partition contract.

`ReliabilityOrchestrator.run_batch_dataset()` wraps one dataset, and `run_all_batch_datasets()` invokes the five-source pipeline. It reads saved source state, runs the existing pipeline, checks the reconciliation report and curated output, then records progress. The adapters currently supply the resolved input file as a whole; they do not filter each source row using the checkpoint.

## Streaming processing

`StreamSimulator` validates event IDs and timezone-aware event timestamps, records first-receipt `ingestion_time`, flags late arrivals, and skips events already in the ingestion ledger. `run_stream_pipeline()` validates and deduplicates events, preserves event timestamps and ingestion time, and uses `event_id` as the curated business key. `ReliabilityOrchestrator.run_stream()` coordinates the existing stream pipeline and commits progress only after its report passes reconciliation and curated Parquet is present.

## Output areas

| Area | Purpose |
| --- | --- |
| `data/raw/` | Ingested source files |
| `data/streaming/events/` | Stored event JSON files |
| `data/quarantine/` | Invalid or rejected input/output artifacts |
| `data/curated/` | Curated Parquet datasets |
| `data/state/` | Ingestion ledger, checkpoints, watermarks, and failed-run state |
| `reports/data_quality/` | Per-source JSON quality and reconciliation reports |

These local paths are not AWS S3 locations. See [recovery.md](recovery.md) for replay and state behavior and [testing.md](testing.md) for local verification commands and limits.
