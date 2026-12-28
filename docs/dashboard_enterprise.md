# MetroMart enterprise dashboard

**Contributor:** Deekshith R  
**Branch:** feature/catalog-athena-analytics  
**Execution mode:** AWS

## Scope

A local Streamlit presentation layer for the existing live AWS analytics backend. The dashboard reuses `src/analytics/query_runner.py`, `src/catalog/glue_catalog_manager.py`, `config/analytics_config.json` and the existing six SQL files. No AWS resources are created by installing the dashboard. No credentials are included.

| Page | Functions |
| --- | --- |
| Executive Overview | Net revenue, distinct eligible orders, weighted valid-record percentage, payment match rate, catalog readiness and service probes |
| Daily Sales | Date, city and channel filters, revenue and quantity, trend and city summaries |
| Top Products | Separate top-ten ranks for revenue and volume, product filter |
| Payment Reconciliation | Matched, unpaid, unmatched and mismatched results; status filter |
| Inventory Movement | Product/location filters, inbound, outbound and net movement |
| Delivery Performance | Status/location filters, missing delivery events, open-order ageing |
| Data Quality & Freshness | Run/source filters, weighted quality and record totals, freshness |
| System Health | Read-only STS/S3/Glue/Athena/CloudWatch discovery, Athena smoke test, session telemetry, selected CloudWatch time series, downloadable operational JSON |

## Operation

1. Activate the project's virtual environment and the restricted AWS profile.
2. Run `python -m pip install -r requirements-analytics.txt` if dependencies are missing.
3. Run `python -m pytest -q tests/test_analytics_dashboard.py`.
4. Launch using `python -m streamlit run dashboard/app.py --server.address 127.0.0.1 --server.port 8502`.
5. Open http://127.0.0.1:8502.

Business query execution is explicit. Session state stores successful results until the browser session is reset. Filters and downloads work on retrieved rows, not additional Athena queries; these filters do not reduce Athena scanned bytes. A failed refresh preserves the previous successful result and displays its timestamp.

Overview executes up to four available queries when requested, including a separate distinct-order query rather than summing grouped order counts. Business calculations inherit the team's provisional Athena SQL semantics; currency is shown in INR. Missing data is displayed as unavailable, not as zero-valued fictional sales. Weighted data quality is total valid / total processed across returned result rows, not an average of row-specific percentages. Payment match rate is matched result rows divided by reconciliation result rows.

## Monitoring and limitations

- AWS probes are read-only. Athena workgroup availability is not proof that every query will succeed; the optional smoke test executes `SELECT 1`.
- Session query telemetry contains actual returned Athena statistics. It is not account-wide billing telemetry.
- CloudWatch discovers existing AWS/Athena metric descriptors (first page) and retrieves the selected metric on demand. Empty responses are reported without claiming an outage. The interface does not create alarms.
- Optional scan-only estimate uses raw decimal-TB scan volume multiplied by a user-entered rate; excludes minimums, rounding and other charges. It is not a billing report.
- Catalog readiness only confirms required table names, not schema correctness or complete data integration.
- Pipeline run history, recovery evidence, data quality definitions, final schema compatibility and actual business results depend on the team's upstream integration.
- The app rejects root identity on service probes and query submission; it relies on the existing configured IAM identity and policies for other access controls.
- Application-level filters use existing Athena result columns. Adjust queries and dashboard together once the curated contract is confirmed.

## Validation

Offline automated tests use mocked AWS responses and synthetic rows only in the test process. They cover the eight-page navigation and query paths, empty catalog handling, unique-order overview, weighted quality, payment match rate, filters without new query calls and root rejection. These tests are not live AWS acceptance tests.

Capture separate live AWS evidence only after starting the application on your Mac and verifying your intended restricted account. Use System Health to confirm connectivity, then run the six business queries once actual Glue tables and curated Parquet data are available. Do not describe test fixtures as live production data.
