# MetroMart AWS Analytics Testing Report

Contributor: Deekshith R

## Automated Regression Results

| Test Suite | Total | Passed | Failed |
|---|---:|---:|---:|
| Athena Query Engine | 5 | 5 | 0 |
| Glue Catalog Manager | 8 | 8 | 0 |
| Enterprise Dashboard | 6 | 6 | 0 |
| Total | 19 | 19 | 0 |

Pass rate: 100%
Regression execution time: 3.10 seconds

## Test Coverage

### Athena
- Successful query execution
- Paginated results and null handling
- Failed and cancelled query handling
- Timeout and query cancellation
- SQL file execution

### Glue Catalog
- Database validation
- Paginated table discovery
- External Parquet table creation
- Existing table updates
- Raw zone location rejection
- Partition creation
- Invalid partition value rejection
- Partition location validation

### Dashboard
- Executive KPI calculations
- Filters and cost estimation
- Empty catalog handling
- Eight-page navigation
- Root identity rejection
- CloudWatch metric read logic

## Troubleshooting

Initial regression result: 18 passed, 1 failed.

The failed test expected Python None, whereas Pandas
represented the missing value as NaN.

The assertion was corrected to validate missing values
using isna(), without changing production backend code.

Final regression result: 19/19 PASS.

## Test Artifacts

- reports/testing/aws_backend_tests.xml
- reports/testing/analytics_regression_tests.xml
- docs/Execution_Evidence/Deekshith/26_AWS_Backend_Regression_Testing.png

## Validation Scope

Automated tests use mocked AWS service responses.

Actual AWS connectivity and Athena smoke tests were
verified separately. Final live table registration,
partition registration and business query validation
remain dependent on the curated datasets.
