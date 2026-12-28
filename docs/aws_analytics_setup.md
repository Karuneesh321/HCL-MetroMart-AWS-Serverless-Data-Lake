# MetroMart AWS Analytics Infrastructure

## Contributor
Deekshith R

## AWS Configuration
- Region: ap-south-1 (Mumbai)
- S3 Bucket: metromart-day7-deekshith-data-lake
- Glue Database: metromart_catalog
- Athena Workgroup: primary
- Athena Results: athena-results/
- AWS CLI Profile: metromart-analytics

## Security Implementation
- Dedicated IAM analytics user
- Custom least-privilege IAM policy
- Passkey-based MFA authentication
- Temporary browser-based AWS credentials
- No permanent access keys required
- Restricted raw and quarantine object access
- Read-only curated data access
- Dedicated Athena query results location
- Git credential protection through .gitignore

## Connectivity Testing
| Test | Result |
|---|---|
| Restricted IAM authentication | PASS |
| S3 curated zone connectivity | PASS |
| Glue Catalog connectivity | PASS |
| Athena workgroup connectivity | PASS |
| Raw zone listing restriction | PASS |
| Python dependency integrity | PASS |

## Troubleshooting

### Incorrect AWS Region
Resolved invalid region configuration by setting
the AWS profile region to ap-south-1.

### Root Session Authentication
Resolved repeated root authentication by using
remote browser authentication with a dedicated
metromart-analytics profile.

### Missing AWS CRT Dependency
Resolved the Python MissingDependencyException
by installing botocore[crt].

## Pending Integration
- Final curated dataset schema confirmation
- Glue table and partition registration
- Athena SQL execution under restricted IAM
- Streamlit dashboard integration
- Operational monitoring and reporting
- End-to-end acceptance testing

## Athena Query Execution Engine

The Python Athena query engine supports:

- Configuration-driven AWS connectivity.
- Asynchronous query execution and status polling.
- Query timeout and cancellation.
- Query failure handling.
- Paginated result retrieval.
- Pandas DataFrame output.
- Query execution statistics.
- SQL file execution.

### Live AWS Verification

- Execution mode: Actual AWS Athena
- IAM profile: metromart-analytics
- Query status: SUCCEEDED
- Smoke test data scanned: 0 bytes
- Connectivity and result retrieval: PASS

### Evidence

- docs/Execution_Evidence/Deekshith/16_Athena_Query_Execution_Engine.png
- reports/testing/athena_connectivity.json

Business query validation remains pending curated dataset availability.
