# MetroMart – AWS Serverless Data Lake Platform

An end-to-end data engineering project designed to simulate an AWS serverless data lake for MetroMart. The platform focuses on batch and streaming ingestion, data transformation, quality validation, incremental processing, reliability, security, and analytics.

> **Project status:** In development  
> **Execution approach:** Local AWS-service simulation  
> **Hackathon:** HCL – Day 7

## Project Overview

MetroMart aims to build a reliable data lake platform that processes large volumes of retail data from multiple sources.

The proposed pipeline supports:

- Batch and streaming data ingestion.
- Raw, quarantine, and curated data zones.
- Data standardisation, validation, and deduplication.
- Parquet-based curated data storage.
- Incremental processing and watermark management.
- Checkpointing, idempotency, replay, and recovery.
- Data masking and access-control simulation.
- SQL-based business analytics.
- Pipeline monitoring and failure testing.

## Architecture

The project follows an AWS-inspired architecture.

| AWS Service        | Local Implementation              |
| ------------------ | --------------------------------- |
| Amazon S3          | Local folder-based data lake      |
| Amazon Kinesis     | Python streaming simulator        |
| AWS Glue / PySpark | PySpark transformation pipeline   |
| Glue Data Catalog  | JSON schema registry and metadata |
| Amazon Athena      | DuckDB SQL query engine           |
| AWS Step Functions | Python pipeline orchestration     |
| Amazon CloudWatch  | Python logging and monitoring     |
| AWS IAM            | Local access-control simulation   |
| AWS KMS            | Local encryption implementation   |

**Important:** Due to AWS account access limitations, the current implementation is designed to run locally. The AWS services above represent the intended cloud architecture and their local equivalents, not a completed AWS deployment.

## Project Workflow

1. **Ingestion:** Receive batch files and simulated streaming events.
2. **Storage:** Organise incoming data in the raw data zone.
3. **Transformation:** Standardise, validate, and deduplicate records.
4. **Data Quality:** Separate invalid records into quarantine.
5. **Curated Storage:** Write validated datasets in Parquet format.
6. **Reliability:** Manage incremental loads, watermarks, checkpoints, and recovery.
7. **Analytics:** Execute business SQL queries using DuckDB.
8. **Monitoring:** Track pipeline runs, failures, freshness, and data quality.

## Repository Structure

```text
MetroMart/
├── aws/                  # AWS service mapping and deployment references
├── config/               # Pipeline and schema configurations
├── data/
│   ├── synthetic/        # Generated source datasets
│   ├── raw/              # Incoming batch data
│   ├── streaming/        # Simulated streaming events
│   ├── quarantine/       # Invalid and rejected records
│   ├── curated/          # Validated output datasets
│   └── state/            # Checkpoints and processing state
├── dashboard/            # Streamlit dashboard
├── docs/                 # Technical documentation
├── reports/              # Quality, monitoring and test evidence
├── sql/                  # Business analytics SQL queries
├── src/
│   ├── ingestion/
│   ├── transformation/
│   ├── orchestration/
│   ├── security/
│   ├── analytics/
│   └── monitoring/
├── tests/                # Automated test cases
├── main.py               # Pipeline entry point
└── requirements.txt      # Python dependencies
```

## Planned Analytics

The platform is designed to produce six business analytics outputs:

1. Daily net sales by channel and city.
2. Top 10 products by net sales and quantity.
3. Payment and order reconciliation.
4. Inventory movement by product and location.
5. Delivery status ageing and orders without delivery events.
6. Data freshness and quality by source and pipeline run.

## Reliability and Failure Testing

The project will validate the following scenarios:

- Duplicate event delivery.
- Late-arriving events.
- Schema drift.
- Partial pipeline failure.
- Permission denial.
- Invalid or malformed records.

Reliability mechanisms will include checkpoints, watermarks, idempotent processing, replay safety, and recovery/backfill.

## Technology Stack

- Python
- PySpark
- Pandas
- PyArrow
- DuckDB
- Streamlit
- Plotly
- Pytest
- Cryptography

## Getting Started

### 1. Clone the repository

```bash
git clone https://github.com/Karuneesh321/HCL-MetroMart-AWS-Serverless-Data-Lake.git
cd HCL-MetroMart-AWS-Serverless-Data-Lake
```

### 2. Create a virtual environment

```bash
python -m venv .venv
```

Activate it on Windows PowerShell:

```powershell
.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Run tests

```bash
pytest -v
```

### 5. Run the pipeline

The pipeline entry point is planned as:

```bash
python main.py
```

**Note:** The pipeline and test commands will become usable as their implementations are merged into the integration branch.

## Team Development Workflow

- `main` – stable submission branch.
- `develop` – integration and testing branch.
- `feature/reliability-engineering` – Karunesh.
- `feature/ingestion-storage` – Prajana BR.
- `feature/pyspark-transformation` – Khushi.
- `feature/catalog-athena-analytics` – Deekshith.

All feature branches should submit pull requests to `develop`. The final tested version will be merged into `main`.

## Security

- Do not commit AWS credentials, API keys, or `.env` files.
- Use synthetic data for development and testing.
- Apply data masking to sensitive fields.
- Validate access permissions before protected operations.
- Document the intended IAM and KMS cloud implementation.

## Project Objective

Build a modular, reliable, and testable data lake platform that demonstrates practical data engineering concepts and maps local execution to an AWS serverless architecture.
