# Reliability and Recovery

## Progress state

`CheckpointManager` stores a checkpoint per source in `data/state/checkpoints.json`. `WatermarkManager` stores per-source event-time watermarks in `data/state/watermarks.json`. Both managers normalize timestamps to UTC and persist JSON through a sibling temporary file followed by `os.replace`. They reject backward progress. Unreadable or malformed state is surfaced as an error rather than silently replaced with empty progress.

The two state files are individually atomic, not a single transaction. The coordinator writes a checkpoint and then a watermark after successful publishing and reconciliation. If a process stops between those updates, the next run uses the earlier saved bound and relies on idempotent publishing to replay safely.

## Retry behavior

`ReliabilityOrchestrator` defaults to three attempts. Its default transient classification includes `TimeoutError`, `ConnectionError`, and `OSError`; callers can configure the maximum or provide a classifier. Validation errors are not retried by default. Failed attempts are recorded in `data/state/failed_runs.json` with source, run ID, attempt, time, error type, and message.

The publisher must be idempotent. The existing curated writer merges on the dataset business key, checks schema compatibility, stages output, validates row counts, and restores the prior output if publication fails. These behaviors reduce duplicate writes and preserve prior curated data during a failed replacement.

## Restart and replay

On restart, the coordinator loads the saved per-source checkpoint and watermark. Batch adapters currently rerun the resolved input file, and the stream adapter reruns its supplied event directory; input-level filtering by saved progress is not currently applied. Replaying the full input therefore depends on the existing business-key merge and ingestion ledger for duplicate safety.

The stream simulator sets `ingestion_time` on first receipt and skips a duplicate `event_id` in the ingestion ledger. The stream transformation retains `event_timestamp` and `ingestion_time`; its safe writer uses `event_id` as the key. A late event may be published with its original event timestamp, while monotonic watermark handling prevents progress from moving backward.

## Operator checks

1. Confirm the failed run and its error details in `data/state/failed_runs.json`.
2. Inspect the source quality report and `reconciliation_status`.
3. Confirm the curated dataset is readable and contains expected business keys.
4. Inspect checkpoint and watermark values before restarting.
5. Correct the underlying transient or data issue, then replay through the normal pipeline.

Do not manually advance state to bypass failed reconciliation. Local recovery tests do not establish S3 transaction behavior, concurrent-writer safety, or AWS deployment status.
