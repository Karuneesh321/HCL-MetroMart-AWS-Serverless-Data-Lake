# MetroMart – AWS Serverless Data Lake Platform

**An end-to-end retail data engineering platform demonstrating batch and streaming ingestion, PySpark transformation, data quality, reliability engineering, analytics, and monitoring through an AWS-inspired data lake architecture.**

**Project:** HCL Hackathon – MetroMart  
**Repository:** [HCL-MetroMart-AWS-Serverless-Data-Lake](https://github.com/Karuneesh321/HCL-MetroMart-AWS-Serverless-Data-Lake)  
**Team:** 5 Members  
**Status:** Integrated project – final submission

---

## 1. Project Overview

MetroMart is a retail data lake platform designed to bring data from multiple retail business sources into a unified analytical environment.

Retail businesses generate data across orders, customers, payments, inventory, and deliveries. Processing these sources independently can create inconsistencies, duplicate records, delayed reporting, and limited visibility into business operations.

Our solution addresses these challenges through a modular data engineering pipeline that ingests, validates, transforms, stores, and prepares retail data for analytics.

The platform demonstrates:

- Batch and simulated streaming data ingestion.
- Centralised raw, quarantine, and curated data zones.
- PySpark-based data cleaning and transformation.
- Schema validation, deduplication, and data-quality reporting.
- Incremental processing, checkpointing, and watermark management.
- Retry, failure handling, replay, and recovery.
- Parquet-based curated data storage.
- AWS Glue Catalog and Athena integration components.
- SQL-based business analytics.
- A Streamlit analytics and monitoring dashboard.

## 2. Architecture

The platform follows an AWS-inspired serverless data lake architecture.

```mermaid
flowchart TD
    A[Retail Data Sources] --> B[Batch CSV Ingestion]
    A --> C[Streaming JSON Events]

    B --> D[Raw Data Zone]
    C --> D

    D --> E[PySpark Transformation]
    E --> F[Schema Validation and Cleaning]
    F --> G[Deduplication and Data Quality]

    G -->|Valid Records| H[Curated Parquet Zone]
    G -->|Rejected Records| I[Quarantine Zone]

    J[Reliability Orchestration] --> E
    J --> K[Checkpoints and Watermarks]
    E --> L[Reconciliation and Recovery]
    L --> J

    H --> M[Catalog Integration]
    M --> N[SQL Analytics]
    N --> O[Streamlit Dashboard]

    E --> P[Quality Reports]
    J --> Q[Failure and Run Tracking]
```

### AWS services and implementation approach

| AWS service / concept | Project implementation |
|---|---|
| Amazon S3 | Local folder-based data lake and S3 integration design |
| Amazon Kinesis | Python streaming event simulator |
| AWS Glue / PySpark | PySpark transformation pipeline |
| AWS Glue Data Catalog | Glue Catalog integration and table registration code |
| Amazon Athena | Athena query execution integration |
| AWS Step Functions | Python-based pipeline orchestration |
| Amazon CloudWatch | Monitoring and logging design |
| AWS IAM | Access-control implementation and design |
| AWS KMS | Data-protection and encryption design |

**Deployment clarification:** The project combines locally executed data engineering workflows with AWS integration components. Local folder storage and simulated streaming are used for development and testing. AWS Glue, Athena, S3, IAM, KMS, and CloudWatch are represented through integration code or architectural mappings; a complete live AWS deployment is not claimed.

## 3. End-to-End Data Workflow

### Stage 1 – Data Ingestion

The ingestion layer receives retail data through batch files and simulated streaming events.

Batch sources include:

- Orders
- Customers
- Payments
- Inventory events
- Delivery events

Streaming events are received as JSON records.

The ingestion layer validates inputs, tracks processed files and events, and helps prevent duplicate ingestion.

**Key modules:**
- `src/ingestion/batch_ingestion.py`
- `src/ingestion/stream_simulator.py`
- `src/ingestion/ingestion_ledger.py`
- `src/ingestion/local_storage.py`

### Stage 2 – Data Transformation

The transformation layer processes the ingested datasets using PySpark.

Its responsibilities include:

- Reading and resolving source inputs.
- Schema validation.
- Data standardisation and cleaning.
- Record validation.
- Deduplication.
- Curated dataset generation.
- Data-quality reporting.

Invalid and duplicate records are separated for quarantine and reporting.

**Key modules:**
- `src/transformation/pipeline.py`
- `src/transformation/cleaning.py`
- `src/transformation/validation.py`
- `src/transformation/deduplication.py`
- `src/transformation/transform.py`
- `src/transformation/quality_report.py`

### Stage 3 – Curated Data Storage

Validated records are published as Parquet datasets.

The curated layer is organised by business dataset, with date-based partitioning where applicable.

The safe writer supports staged publishing, validation, incremental updates, and restoration of previous output when publishing fails.

**Key module:**
- `src/transformation/safe_parquet_writer.py`

### Stage 4 – Reliability Engineering

Reliability is an important part of the platform because a data pipeline must handle failures and repeated processing without corrupting its output.

The reliability layer includes:

- Source-specific checkpoint management.
- UTC-normalised watermark management.
- Monotonic processing-state progression.
- Retry handling for transient failures.
- Failed-run recording.
- Reconciliation before state advancement.
- Replay and recovery using idempotent publishing.

The reliability coordinator integrates with the existing batch and streaming transformation entry points.

**Key modules:**
- `src/orchestration/reliability.py`
- `src/orchestration/checkpoint_manager.py`
- `src/orchestration/watermark_manager.py`

The checkpoint and watermark files are persisted independently. Their updates are not one distributed transaction, so replay safety relies on the idempotent publishing and recovery design.

### Stage 5 – Catalog and Analytics

The catalog and analytics layer provides integration components for registering curated datasets and executing business queries.

The project includes AWS Glue Catalog management and Athena query execution modules.

The six planned business analytics areas are:

1. Daily net sales by channel and city.
2. Top products by revenue and quantity.
3. Payment and order reconciliation.
4. Inventory movements by product and location.
5. Delivery status and ageing.
6. Data quality and pipeline freshness.

**Key modules:**
- `src/catalog/glue_catalog_manager.py`
- `src/catalog/register_curated_tables.py`
- `src/analytics/query_runner.py`
- `sql/`

Live Athena query execution and final AWS business-result verification remain subject to AWS account access and environment validation.

### Stage 6 – Dashboard and Monitoring

The Streamlit application provides a business-oriented interface for retail analytics and operational visibility.

The dashboard is designed around:
- Business performance.
- Sales and product analytics.
- Payment, inventory, and delivery insights.
- Data quality and pipeline health.
- AWS service connectivity and operational status.

**Key files:**
- `dashboard/app.py`
- `dashboard/analytics_helpers.py`

The dashboard's AWS-facing data and health checks require a valid configured AWS profile and access to the relevant services.

## 4. Data Lake Organisation

The project separates incoming, rejected, and processed data.

| Zone | Purpose |
|---|---|
| Raw | Original ingested batch files and streaming events |
| Quarantine | Invalid and rejected records |
| Curated | Validated and transformed Parquet datasets |
| State | Ingestion ledger, checkpoints, watermarks, and failed-run information |
| Reports | Data-quality and reconciliation reports |

The five principal batch datasets are orders, customers, payments, inventory events, and delivery events. Streaming events are processed through a separate event pipeline.

## 5. Technology Stack

| Area | Technologies |
|---|---|
| Programming | Python |
| Data processing | PySpark, Pandas |
| Storage format | Apache Parquet, PyArrow |
| Query and analytics | SQL, AWS Athena integration |
| Catalog | AWS Glue integration |
| Dashboard | Streamlit, Plotly |
| Cloud architecture | Amazon S3, AWS Glue, Athena, IAM, KMS, CloudWatch |
| Testing | Pytest |
| Version control | Git and GitHub |

## 6. Testing and Validation

Testing covers individual modules, integration points, data quality, and reliability behaviour.

Verified local results include:

- **65 focused tests passed**, covering reliability, checkpoint and watermark state, five-source batch integration, transformation, and safe publishing.
- The five-source batch integration test passed against the actual PySpark transformation pipeline and safe Parquet writer.

Known validation limitations:

- Streaming end-to-end validation encountered Spark Python worker failures in the Windows environment.
- The broader test run reported 121 passed, 1 failed, and 62 errors, primarily involving streaming worker failures.
- The top-level test collection also encountered an unavailable `metromart-analytics` AWS profile.
- Live AWS deployment and service verification are not claimed.

These limitations are documented rather than presented as successful tests.

## 7. Team Contributions

The platform was developed collaboratively, with each member responsible for a major engineering area.

| Team member | Responsibility | Key contribution |
|---|---|---|
| Karunesh Pandey | Team Lead and Reliability Engineer | Checkpoint and watermark management, reliability orchestration, retry and recovery, integration, testing, and coordination |
| Prajana BR | Ingestion Engineer | Batch and streaming ingestion, local storage, ingestion ledger, duplicate prevention, and input contract alignment |
| Khushi | PySpark Transformation Engineer | Data cleaning, schema validation, deduplication, transformation, quality reporting, and safe Parquet publishing |
| Deekshith | Cloud Analytics Engineer | Glue Catalog integration, Athena query execution, SQL analytics, dashboard integration, and monitoring design |
| Team | Collaborative integration | Shared contracts, GitHub pull requests, testing, reviews, documentation, and final integration |

## 8. Repository Structure

```text
HCL-MetroMart-AWS-Serverless-Data-Lake/
│
├── aws/                       # AWS references and configuration
├── config/                    # Pipeline, schema and analytics configuration
├── data/
│   ├── raw/                   # Batch source data
│   ├── streaming/             # Streaming JSON events
│   ├── quarantine/            # Rejected records
│   ├── curated/               # Curated Parquet outputs
│   └── state/                 # Checkpoints, watermarks and ledgers
│
├── dashboard/
│   ├── app.py                 # Streamlit dashboard
│   └── analytics_helpers.py
│
├── docs/                      # Architecture and technical documentation
├── reports/                   # Quality and execution reports
├── sql/                       # Business analytics queries
│
├── src/
│   ├── ingestion/
│   ├── transformation/
│   ├── orchestration/
│   ├── catalog/
│   ├── analytics/
│   ├── monitoring/
│   └── security/
│
├── tests/                     # Automated test suite
├── main.py
├── requirements.txt
└── README.md
```

## 9. Getting Started

### Clone the repository

```bash
git clone https://github.com/Karuneesh321/HCL-MetroMart-AWS-Serverless-Data-Lake.git
cd HCL-MetroMart-AWS-Serverless-Data-Lake
```

### Create a virtual environment

```bash
python -m venv .venv
```

Windows PowerShell:

```powershell
.venv\Scripts\Activate.ps1
```

### Install dependencies

```bash
pip install -r requirements.txt
```

### Run focused tests

```powershell
python -m pytest -q tests/test_reliability.py tests/test_checkpoint_manager.py tests/test_watermark_manager.py
```

For the broader test suite:

```powershell
python -m pytest -q tests
```

Review the testing limitations above when interpreting the full-suite result.

### Run the Streamlit dashboard

```powershell
python -m streamlit run dashboard/app.py
```

The dashboard requires its analytics configuration and a valid AWS profile with the required permissions. If those are unavailable, its AWS health checks and live analytics may not load.

## 10. GitHub Collaboration Workflow

The project uses a branch-based collaboration model.

- `main` – final integrated submission branch.
- `develop` – team integration branch.
- `feature/*` – individual development branches.

Team members developed their assigned modules independently, submitted pull requests, and integrated their work through `develop` before the final merge into `main`.

Repository: [View MetroMart on GitHub](https://github.com/Karuneesh321/HCL-MetroMart-AWS-Serverless-Data-Lake)

## 11. Project Outcome

MetroMart demonstrates how a modular retail data lake can combine ingestion, data transformation, quality validation, reliable processing, catalog integration, and business analytics.

The project brings together individual engineering contributions into a shared architecture, with emphasis on data quality, replay safety, recoverability, and collaborative software development.

**The final outcome is an integrated, testable AWS-inspired retail data engineering platform, with its local execution results and cloud-validation limitations clearly documented.**
