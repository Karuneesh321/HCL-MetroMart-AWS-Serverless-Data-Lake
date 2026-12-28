# MetroMart Testing Guide

## Test approach

The project uses pytest with local fixtures and temporary directories for ingestion, transformations, Parquet publishing, reliability state, replay, and recovery. AWS service unit tests use mocked responses where applicable. Running local tests does not verify a live AWS deployment.

## Useful commands

Run focused reliability and persistence tests:

```powershell
python -m pytest -q tests/test_reliability.py tests/test_checkpoint_manager.py tests/test_watermark_manager.py
```

Run the reliability integration tests, including the five-source batch path and streaming replay case:

```powershell
python -m pytest -q tests/test_reliability_pipeline_integration.py
```

Run ingestion and transformation tests:

```powershell
python -m pytest -q tests/test_ingestion.py tests/test_transformation.py tests/test_safe_parquet_writer.py tests/test_incremental_writer.py
```

Run the complete `tests/` directory:

```powershell
python -m pytest -q tests --tb=short
```

The repository also contains AWS analytics tests. Tests that import or contact AWS may require a configured profile and network access; use the documented mocked tests for local regression and do not provide credentials merely to run unrelated local tests.

## Reliability behaviors covered

The reliability tests exercise source-specific checkpoint and watermark state, UTC normalization, monotonic progress, atomic watermark replacement, and preservation of malformed state. Coordinator tests cover transient retry, retry exhaustion, permanent validation errors, failure recording, replay deduplication, late events, restart from saved state, and unchanged progress after failed processing.

The batch integration test uses the existing PySpark pipeline and fixture files for `orders`, `payments`, `inventory_events`, `delivery_events`, and `customers`. The streaming integration test invokes the existing stream transformation and safe incremental writer. The streaming test must be run on the target Python/PySpark platform; callback-only tests are not evidence of streaming end-to-end success.

## Recorded local verification and limitations

The recorded Windows/Python 3.12/PySpark 3.5.3 run reported:

- Focused reliability, state, five-source batch, transformation, and safe-writer command: **65 passed**.
- `python -m pytest -q tests --tb=no`: **121 passed, 1 failed, 62 errors**. The streaming integration failed and streaming tests reported Spark Python workers exiting unexpectedly.
- `python -m pytest -q`: collection stopped because the configured `metromart-analytics` AWS profile was unavailable.

These are environment-specific recorded results, not a claim that this documentation edit reran the suite. The local streaming worker issue and missing AWS profile remain blockers to those checks. No live AWS service verification is implied.

## Reviewing results

Check the pytest exit code and failure summary. For integration tests, also inspect curated Parquet output, quality reports, and checkpoint/watermark state under the test's temporary output directory. Do not infer successful processing from output-file existence alone; reconciliation must pass before progress is expected to advance.
