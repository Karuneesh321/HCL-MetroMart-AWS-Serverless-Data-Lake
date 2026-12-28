# MetroMart – AWS Analytics Architecture and Service Workflow

**Contributor:** Deekshith R  
**Module:** AWS Glue Catalog, Athena, Analytics and Monitoring  
**Implementation:** Actual AWS services with local upstream integration

## 1. End-to-End Architecture

```mermaid
flowchart TD
    A[Batch CSV and JSON Events] --> B[Ingestion Module]
    B --> C[Raw Data Lake Zone]
    C --> D[PySpark Transformation and Validation]
    D --> E{Data Quality Passed?}
    E -->|No| F[Quarantine Zone]
    E -->|Yes| G[Curated Parquet Datasets]
    G --> H[Authorized Upload to Amazon S3]

    subgraph AWS["Deekshith - Actual AWS Analytics Module"]
        H --> I[S3 Curated Zone]
        I --> J[AWS Glue Data Catalog]
        J --> K[Amazon Athena SQL]
        K --> L[Streamlit Dashboard]
        K --> M[S3 Athena Query Results]
        N[Restricted IAM and MFA] -.-> I
        N -.-> J
        N -.-> K
        O[Amazon CloudWatch] -.-> K
        O --> L
    end
```

## 2. AWS Service Workflow

```mermaid
flowchart TD
    A[Start Analytics Workflow] --> B[Authenticate Restricted IAM User]
    B --> C[Verify AWS Services]
    C --> D{Connectivity Successful?}
    D -->|No| E[Report Error and Reauthenticate]
    E --> B
    D -->|Yes| F[Check Curated Parquet Files]
    F --> G{Datasets Available?}
    G -->|No| H[Display Awaiting Data Status]
    G -->|Yes| I[Register Glue Tables and Partitions]
    I --> J[Validate Catalog Schemas]
    J --> K[Execute Six Athena Queries]
    K --> L{Query Successful?}
    L -->|No| M[Record Error and Execution Status]
    L -->|Yes| N[Generate Analytics Results]
    N --> O[Display Streamlit Charts and KPIs]
    O --> P[Export Analytics and Monitoring Reports]
```

## 3. AWS and Local Service Mapping

| AWS Service | Local Equivalent | Current Status |
|---|---|---|
| Amazon S3 | Local data lake folders | Actual AWS storage configured |
| Amazon Kinesis | Python streaming simulator | Upstream local implementation |
| AWS Glue ETL | PySpark | Upstream team implementation |
| AWS Glue Data Catalog | JSON schema registry | Actual AWS database configured |
| Amazon Athena | DuckDB | Actual AWS query engine verified |
| Amazon CloudWatch | Python logging | Actual AWS metric discovery verified |
| AWS IAM | Permission simulation | Actual restricted IAM implemented |
| AWS KMS | Python encryption | Team security design |
| AWS Step Functions | Python orchestration | Team orchestration design |

## 4. Security Workflow

- Dedicated analytics IAM user.
- Custom least-privilege IAM policy.
- Passkey-based multi-factor authentication.
- Temporary AWS credentials through AWS CLI login.
- Restricted access to raw and quarantine objects.
- Read-only curated data access for the analytics identity.
- Separate Athena query results location.
- Credential exclusions in Git configuration.
- Authorized upload identity required for curated data loading.

## 5. Analytics and Monitoring Workflow

The Streamlit dashboard contains eight modules:

1. Executive Overview
2. Daily Sales
3. Top Products
4. Payment Reconciliation
5. Inventory Movement
6. Delivery Performance
7. Data Quality and Freshness
8. System Health and Monitoring

Athena queries execute on demand. Query statistics,
result counts, scanned bytes and execution duration
are available in the monitoring interface.

## 6. Verified Implementation Results

| Verification | Result |
|---|---|
| Live AWS connectivity | 5/5 PASS |
| AWS Glue database connectivity | PASS |
| Athena API query execution | PASS |
| Dashboard Athena smoke test | PASS |
| Athena smoke test data scanned | 0 bytes |
| CloudWatch metric discovery | PASS |
| Automated regression testing | 19/19 PASS |
| Dashboard pages | 8 |
| Regression execution time | 3.10 seconds |

Automated regression tests use mocked AWS responses.
Live infrastructure checks and Athena smoke queries
were performed separately.

## 7. Pending Integration

- Final curated Parquet datasets and schemas.
- Authorized S3 curated dataset upload.
- Live Glue table and partition registration.
- Six business analytics query executions.
- Dashboard business KPI and chart validation.
- Complete pipeline acceptance testing.

The actual AWS analytics infrastructure is operational.
The complete end-to-end business data pipeline remains
dependent on the upstream curated datasets.

## 8. Supporting Documentation

- docs/aws_analytics_setup.md
- docs/glue_catalog_design.md
- docs/athena_analytics.md
- docs/dashboard_enterprise.md
- docs/aws_analytics_testing.md
- docs/Execution_Evidence/Deekshith/

