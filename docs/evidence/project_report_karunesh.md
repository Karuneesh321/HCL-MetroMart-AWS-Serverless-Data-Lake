# Individual Project Report: Reliability Engineering

**Project:** HCL MetroMart AWS Serverless Data Lake  
**Contributor:** Karunesh Pandey  
**Role:** Reliability Engineer / Lead Cloud Data Engineer  
**Branch reviewed:** `feature/reliability-integration`

## 1. Project overview

MetroMart is a retail data lake project that accepts batch datasets and streaming events, validates and transforms them, and publishes curated Parquet data for analytics. The implemented batch pipeline has five source contracts: `orders`, `payments`, `inventory_events`, `delivery_events`, and `customers`. Streaming events use a separate approved curated schema. The repository also contains local S3-style ingestion storage and AWS Glue, Athena, and Streamlit analytics components.

My reliability work focuses on retaining source progress safely and coordinating retries around the project’s existing transformation and publishing entry points. This report distinguishes locally verified behavior from cloud activity; the tests run for this report used local fixtures and temporary directories.

## 2. My role and responsibilities

As Reliability Engineer / Lead Cloud Data Engineer, I was responsible for per-source checkpoint and watermark state, monotonic progress, retry and failure recording, and integration with the existing batch and streaming pipelines. I added coordinator entry points that call the established transformation functions and wait for their publishing and reconciliation results before recording progress.

Git history identifies commit `6718509` (“Implement watermark and checkpoint management with documentation”) as my checkpoint and watermark contribution. It is included in the PR #3 merge represented by `967c470`. The reliability coordinator and current integration additions are present in this working tree and have not been committed.

## 3. Reliability engineering objectives

The implementation aims to:

- Keep state separate by source and normalize timestamps to UTC.
- Prevent checkpoint or watermark regression.
- Avoid replacing valid state with an empty object when state is malformed.
- Advance state only after a pipeline run reports successful reconciliation and a curated Parquet output is present.
- Retry only errors classified as transient and record failures with run and attempt details.
- Use existing safe incremental publishing for replay and partial-write protection.
- Preserve all dataset names, transformation logic, schemas, paths, business keys, and partition choices owned by the existing project pipeline.

## 4. Architecture and integration overview

The reliability layer is `src/orchestration/reliability.py`. Its generic `process` method receives selection, transform, publish, reconciliation, and progress callbacks. `run_batch_dataset` and `run_all_batch_datasets` wrap the existing `src/transformation/pipeline.py` entry points for one or all five batch datasets. `run_stream` wraps `src/transformation/stream_transformation.py` and its existing safe incremental writer.

For batch data, the adapter resolves the configured input and invokes `process_dataset`. For streaming data, it invokes `run_stream_pipeline` over the supplied events directory. Both existing pipelines continue to own their transformation and publishing logic. The coordinator checks the returned reconciliation report and the existence of a curated Parquet artifact before committing its state.

The adapters currently replay the resolved input file or events directory rather than filtering inputs using the saved checkpoint. Duplicate and replay safety therefore depends on the existing safe incremental writer’s business-key merge. This favors safe replay over input-level efficiency.

## 5. Checkpoint management

`src/orchestration/checkpoint_manager.py` stores one checkpoint per source in JSON. A record includes the source, last processed timestamp, run ID, and UTC `updated_at` time. Writes use a sibling temporary file, flush and `fsync`, then `os.replace`, so readers do not observe a partially written JSON document. Saving an older timestamp returns the existing checkpoint instead of moving backward.

Missing state is treated as an empty initial state. Invalid JSON or an invalid top-level structure raises an error rather than silently clearing progress. The checkpoint manager is used by the reliability coordinator after successful publishing and reconciliation.

## 6. Watermark management

`src/orchestration/watermark_manager.py` persists a source-to-timestamp map. It parses ISO timestamps, assigns UTC to naive values, normalizes aware values to UTC, and refuses backward updates. Updates are written to a temporary file and atomically replaced after flushing and syncing.

Malformed or unreadable state raises a `ValueError`; it is not silently rewritten as empty progress. For batch sources with event-time columns, the adapter reads the high-water value from the published curated snapshot. The customer snapshot has no event-time column, so its pipeline report timestamp is used. The streaming adapter reads the maximum curated `event_timestamp`.

## 7. Retry and failure recovery mechanisms

The coordinator defaults to three attempts and treats `TimeoutError`, `ConnectionError`, and `OSError` as transient. Callers can configure the attempt limit or provide another classifier. Validation and reconciliation `ValueError` failures are not retried by the default classifier.

Each failed attempt is appended to `data/state/failed_runs.json` with source, run ID, attempt number, time, exception type, and message. The failure file is also updated through a temporary file and atomic replacement. A retry uses the same reliability run ID. If a process stops after publishing but before state is committed, the next run replays input through the safe writer and can commit state after another successful run.

Checkpoint and watermark files are separate atomic writes, not one cross-file transaction. If only one update completes, the coordinator’s next selection bound is the earlier saved timestamp, which favors replay. Safe publishing is required for that recovery path.

## 8. Idempotency and duplicate prevention

The coordinator’s built-in Python batch deduplicator removes repeated `event_id` and `order_id` rows within a single list or tuple. It does not provide durable cross-run deduplication for arbitrary dataframes. In the real batch and stream adapters, durable replay handling comes from the existing safe incremental Parquet writer, which merges by each dataset’s declared business key and rejects conflicting records.

The streaming writer uses `event_id` as its business key and preserves `ingestion_time` during replay. Existing stream ingestion also records event IDs in `IngestionLedger` and skips a duplicate event before storing another raw event. These are teammate-owned components integrated by the reliability layer, not code I claim to have developed.

## 9. Safe publishing and recovery of curated datasets

`src/transformation/safe_parquet_writer.py` is an existing teammate-developed module. Its `safe_incremental_write` merges incoming rows with prior curated records, verifies business keys and schema compatibility, retains existing historical rows, and delegates snapshot publication to `safe_write_parquet`. The snapshot writer stages a complete Parquet snapshot, validates written row counts, backs up the existing output, and restores it if the new publish fails.

The reliability adapter calls the existing pipeline that uses this writer. It does not replace the writer or alter dataset schemas, output paths, partitions, or keys.

## 10. Integration with ingestion and PySpark transformation modules

Batch source resolution uses `src/transformation/input_resolver.py`; transformation runs through `src/transformation/pipeline.py`. The five existing configurations and their business keys/partitions remain in that module. Streaming input is provided by the local event workflow in `src/ingestion/stream_simulator.py` and transformed by `src/transformation/stream_transformation.py`.

My integration additions are the orchestration wrappers in `reliability.py` and a compatibility helper, `src/transformation/arrow_compat.py`. The helper uses Spark’s native `toArrow()` when available and falls back to collected Arrow batches in PySpark 3.x. For an empty Spark DataFrame, it maps the Spark schema to Arrow directly so the fallback does not require pandas or the removed Python 3.12 `distutils` module. I also configured the Spark worker to use the active Python interpreter in `pipeline.py`.

These are narrow compatibility changes. Cleaning, validation, deduplication, transformation, streaming schema, and safe writing remain owned by existing project modules.

## 11. Error handling and reconciliation

The batch pipeline produces a quality report with input, accepted, rejected, duplicate, and reconciliation counts. It raises if schema validation, transformation, or reconciliation fails. The reliability adapter requires a `PASSED` report and checks that curated Parquet files exist after the pipeline returns.

The streaming pipeline similarly validates and reconciles records before writing, then returns its quality report after the incremental writer completes. The coordinator does not advance progress when a callback raises or reconciliation fails. A publishing error leaves the state unchanged; the existing writer handles preservation and rollback of curated output.

## 12. Testing strategy and test results

Tests cover checkpoint and watermark persistence, monotonic updates, failure recording, retry behavior, replay behavior, transformation outputs, and safe writer preservation. The real batch integration test runs all five existing datasets from `tests/fixtures` through the PySpark pipeline and checks curated Parquet outputs and per-source state.

**Verified local results in this working tree:**

- `python -m pytest -q tests/test_reliability.py tests/test_checkpoint_manager.py tests/test_watermark_manager.py tests/test_reliability_pipeline_integration.py::test_real_batch_pipeline_runs_and_checkpoints_all_five_sources tests/test_transformation.py tests/test_incremental_writer.py tests/test_safe_parquet_writer.py` — **65 passed**.
- `python -m pytest -q tests --tb=no` — **121 passed, 1 failed, 62 errors**. The failed test is the new real streaming reliability integration. The errors are in streaming Spark tests whose Python workers exit unexpectedly in this Windows environment.
- `python -m pytest -q` — collection stops with `ProfileNotFound` for the configured `metromart-analytics` profile from `src/aws_connection_test.py`.
- Streamlit `AppTest` executed `dashboard/app.py` without an application exception. Its health state reported `AWS SDK: ERROR` because the configured profile is absent. No dashboard analytics or live AWS services were verified in this run.

The test results are local. No AWS Glue deployment, Athena query, S3 write, or cloud infrastructure operation was performed as part of this report.

## 13. Challenges encountered and solutions implemented

The checkout uses PySpark 3.5.3, where DataFrame `toArrow()` is not available. The Arrow helper supplies a PySpark 3.x fallback without changing the output schema. An initial empty-DataFrame fallback used `toPandas()` and failed under Python 3.12 because PySpark’s pandas type check imports `distutils`; I replaced that path with explicit Spark-to-Arrow schema mapping. The targeted transformation and writer suite then passed.

Spark streaming Python workers still exit unexpectedly in this Windows environment, including in a minimal worker operation. This blocks local end-to-end streaming verification. The full test tree records this failure rather than treating callback tests as proof. Separately, the analytics profile configured in `config/analytics_config.json` is absent, so AWS health checks and top-level pytest collection cannot verify live AWS access.

## 14. Files and modules developed or modified by me

**Reliability work and current integration changes:**

- `src/orchestration/checkpoint_manager.py` — per-source checkpoint state and monotonic progress.
- `src/orchestration/watermark_manager.py` — UTC watermark handling and atomic persistence.
- `src/orchestration/reliability.py` — retry orchestration, failure records, and wrappers around the existing batch and stream pipelines.
- `tests/test_checkpoint_manager.py`, `tests/test_watermark_manager.py`, and `tests/test_reliability.py` — state and coordinator tests. The state-manager tests have staged working-tree changes; the reliability test file is untracked in this branch.
- `tests/test_reliability_pipeline_integration.py` — real five-dataset batch integration and streaming replay test.
- `src/transformation/arrow_compat.py` — cross-version Spark-to-Arrow conversion helper.
- `src/transformation/pipeline.py` and `src/transformation/stream_transformation.py` — narrow imports/conversion call updates; `pipeline.py` also configures the local Spark worker interpreter.

**Existing teammate modules integrated, not claimed as my authorship:**

- Ingestion: `src/ingestion/batch_ingestion.py`, `stream_simulator.py`, `local_storage.py`, and `ingestion_ledger.py`.
- Batch transformation and contracts: `src/transformation/pipeline.py`, `input_resolver.py`, `cleaning.py`, `validation.py`, `deduplication.py`, `transform.py`, `schema_validation.py`, and `quality_report.py`.
- Streaming transformation and publishing: `src/transformation/stream_transformation.py` and `safe_parquet_writer.py`.

Git history also records teammate commits for the PySpark transformation pipeline, streaming ingestion contract, and safe incremental writer. I integrated with those APIs and kept their data contracts unchanged.

## 15. My individual contribution and learning outcomes

My individual contribution is the state-management foundation recorded in PR #3, followed by the current reliability coordinator and its integration with the existing local batch pipeline. I added guarded state advancement, bounded retries, failure details, and replay-aware execution around existing processing modules. The five-source batch integration is verified locally; streaming integration is present in code but remains blocked by this machine’s Spark worker failure.

This work reinforced that atomic writes to two separate state files do not create a transaction, that retries are safe only when publishing is idempotent, and that progress should be derived from committed output where possible. It also showed the value of separating transformation ownership from orchestration and distinguishing local evidence from cloud verification.

## 16. Final conclusion

The checkpoint and watermark foundation is in the project’s PR #3 history. The current working tree adds reliability orchestration around all five batch sources and the streaming pipeline, plus a PySpark/Arrow compatibility path. Local batch transformation and safe publishing tests pass, and curated quality reports show reconciliation passing for the five fixture datasets.

This report does not claim a fully green project regression or verified streaming execution: the `tests/` run has streaming worker errors, top-level pytest cannot collect without the configured AWS profile, and the dashboard has no working AWS SDK profile in this environment. The available evidence is presented with those limits so reviewers can distinguish implemented behavior from verified behavior.
