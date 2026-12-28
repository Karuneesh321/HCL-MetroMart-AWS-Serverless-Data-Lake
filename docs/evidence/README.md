# MetroMart Evidence Index

This folder contains historical screenshots from the original checkpoint/watermark contribution and the individual report. The screenshots are genuine PowerShell captures. They were cropped to remove the capture prompt and unused lower area; their displayed test output, code, and branch information were not altered.

The existing screenshots predate the current reliability integration. In particular, `01-targeted-test-results.png` and `02-full-test-suite-results.png` show earlier test runs, and `03-git-branch-history-status.png` shows an older branch state. Do not use those three images as evidence of the current test result or current branch state. No current dashboard, reliability test, or final integration screenshot was captured: the Computer Use native capture pipe was unavailable in this session. The Streamlit app was launched locally and executed with Streamlit AppTest, but its AWS SDK health check reported an error because the configured profile was absent.

## Existing historical screenshots

| File | What it shows |
| --- | --- |
| `images/01-targeted-test-results.png` | Earlier checkpoint, watermark, and ingestion test run. |
| `images/02-full-test-suite-results.png` | Earlier full-suite run, not the current suite result. |
| `images/03-git-branch-history-status.png` | Earlier branch, commit history, and working-tree status. |
| `images/04-watermark-manager-lines-01-32.png` | Earlier watermark-manager source excerpt. |
| `images/05-watermark-manager-lines-33-57.png` | Earlier watermark progression and timestamp parsing excerpt. |
| `images/06-watermark-manager-lines-045-065.png` | Earlier watermark progression and timestamp normalization excerpt; overlaps the prior image. |
| `images/06-checkpoint-manager-lines-01-38.png` | Earlier checkpoint persistence source excerpt. |
| `images/07-checkpoint-manager-lines-001-022.png` | Earlier checkpoint-manager header and initialization excerpt; overlaps other checkpoint images. |
| `images/08-checkpoint-manager-lines-023-044.png` | Earlier checkpoint load and atomic save excerpt. |
| `images/09-watermark-tests.png` | Earlier watermark monotonicity tests. |
| `images/10-checkpoint-tests-lines-01-43.png` | Earlier checkpoint creation and update tests. |
| `images/11-checkpoint-tests-lines-44-86.png` | Earlier checkpoint source validation and timestamp tests. |
| `images/12-watermark-tests-lines-001-022.png` | Earlier watermark creation test excerpt. |
| `images/13-watermark-tests-lines-023-041.png` | Earlier watermark backward/forward progression test excerpt. |
| `images/14-checkpoint-tests-lines-001-022.png` | Earlier checkpoint creation test excerpt. |
| `images/15-checkpoint-tests-lines-023-044.png` | Earlier checkpoint retrieval and update test excerpt. |
| `images/16-checkpoint-tests-lines-045-066.png` | Earlier per-source and input validation test excerpt. |
| `images/17-checkpoint-tests-lines-067-086.png` | Earlier checkpoint run-ID and timestamp validation test excerpt. |

`capture_evidence.py` is the existing historical capture helper. Its current embedded test and branch commands predate this integration and were not run to produce new evidence.

## Current verified local results

- Focused reliability, state, five-source batch integration, transformation, and safe-writer command: **65 passed**.
- Full `tests/` tree: **121 passed, 1 failed, 62 errors**. The streaming integration and stream test errors come from Spark Python workers exiting unexpectedly on this Windows/PySpark setup.
- Top-level `python -m pytest -q`: collection stops because the configured AWS profile `metromart-analytics` is not present.
- Streamlit `AppTest`: no application exception; AWS SDK health state reports an error for the missing profile. No live AWS verification is claimed.

See [`project_report_karunesh.md`](project_report_karunesh.md) for contribution attribution, architecture, testing details, and limitations.
