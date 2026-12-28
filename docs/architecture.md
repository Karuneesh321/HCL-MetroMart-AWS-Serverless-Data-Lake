# MetroMart Data Lake Architecture

## Overview and objectives

MetroMart is a hackathon project for a modular retail data lake. Its intended design demonstrates batch and streaming ingestion, data quality, incremental processing, recoverability, access protection, and SQL analytics. The repository describes a **local AWS-service simulation**. The AWS design below is a target architecture; no AWS deployment is claimed as complete.

Objectives:

- Land incoming data in raw storage and retain invalid records for review.
- Standardise, validate, and deduplicate data before publishing curated Parquet.
- Support incremental progress, replay, idempotency, and recovery.
- Make curated data available for SQL analysis and a dashboard.
- Exercise security controls and operational failure scenarios.

Concrete source systems, event contracts, schemas, retention periods, AWS account topology, and production service settings are **awaiting teammate confirmation**. This document does not prescribe those details.

## System architecture

Solid conceptual stages show the intended data path. Labels identify the intended AWS service and the repository's stated local counterpart. Local counterparts are simulations or development components, not provisioned AWS resources.

```mermaid
flowchart LR
    S[Retail source systems<br/>details awaiting confirmation]
    B[Batch files]
    E[Streaming events]
    K[Amazon Kinesis<br/>local: Python stream simulator]
    L[Amazon S3 data lake<br/>local: folder based storage]
    O[Orchestration<br/>AWS Step Functions<br/>local: Python orchestration]
    T[Transform and quality<br/>AWS Glue / PySpark<br/>local: PySpark pipeline]
    Q[Quarantine zone]
    C[Curated Parquet zone]
    G[Glue Data Catalog<br/>local: JSON schema registry and metadata]
    A[Amazon Athena<br/>local: DuckDB SQL]
    D[Dashboard<br/>local: Streamlit]
    X[CloudWatch<br/>local: Python logging and monitoring]
    I[IAM and KMS<br/>local: access control and encryption simulation]
    R[Checkpoint, watermark,<br/>run state and recovery]

    S --> B --> L
    S --> E --> K --> L
    L --> O --> T
    T -->|invalid records| Q
    T -->|valid records| C
    C --> G --> A --> D
    O -. state and progress .-> R
    R -. resume and replay .-> O
    O -. run and quality signals .-> X
    T -. run and quality signals .-> X
    A -. query signals .-> X
    I -. access and data protection .-> L
    I -. access and data protection .-> A
```

## AWS services and local counterparts

| Intended AWS component | Local project counterpart | Status and boundary |
| --- | --- | --- |
| Amazon S3 | Local folder based data lake | AWS target only; folders are the local storage approach. Exact zone paths and lifecycle are awaiting confirmation. |
| Amazon Kinesis | Python streaming simulator | Local event simulation; not a live Kinesis integration. |
| AWS Glue with PySpark | PySpark transformation pipeline | Local processing target; Glue jobs and deployment are not established. |
| AWS Glue Data Catalog | JSON schema registry and metadata | Local metadata representation; catalog contents and table schemas await confirmation. |
| Amazon Athena | DuckDB SQL query engine | Local SQL execution; Athena workgroups and AWS connectivity are not established. |
| AWS Step Functions | Python pipeline orchestration | Local orchestration counterpart; deployed state machine is not established. |
| Amazon CloudWatch | Python logging and monitoring | Local monitoring simulation; cloud metrics and alarms are not established. |
| AWS IAM | Local access-control simulation | Demonstration counterpart; AWS roles and policies await confirmation. |
| AWS KMS | Local encryption implementation | Demonstration counterpart; AWS keys and key policy await confirmation. |

The mappings reflect the project README and are architectural intent, not evidence of cloud deployment. Exact local behavior and integration coverage should be checked against the implementation as components are completed.

## Batch and streaming ingestion

```mermaid
flowchart TD
    BF[Batch source file<br/>format and origin awaiting confirmation]
    SF[Streaming source event<br/>contract awaiting confirmation]
    BI[Batch ingestion component<br/>local implementation status to confirm]
    SS[Python stream simulator<br/>local simulation]
    RAW[Raw data zone<br/>local folder storage]
    LED[Ingestion ledger / duplicate handling<br/>behavior to confirm]
    NEXT[Orchestrated transformation]

    BF --> BI --> RAW
    SF --> SS --> RAW
    RAW --> LED --> NEXT
```

The intended batch path lands source files in raw storage. The intended streaming path passes events through Kinesis in AWS, represented locally by a Python simulator, and lands them in raw storage for downstream processing. File formats, event envelopes, delivery guarantees, partitioning, and ingestion schedules are awaiting teammate confirmation. Repository filenames indicate batch, streaming, local-storage, and ledger components, but their current contents and operational behavior must be confirmed before treating them as implemented.

## PySpark transformation and data quality

```mermaid
flowchart LR
    RAW[Raw records] --> READ[Read and standardise<br/>PySpark / AWS Glue target]
    READ --> VALID{Data contract and<br/>quality checks}
    VALID -->|pass| DEDUP[Deduplicate]
    VALID -->|fail| BAD[Quarantine invalid records]
    DEDUP --> PARQ[Write curated Parquet]
    PARQ --> META[Publish or update catalog metadata]
```

The intended processing stages are standardisation, validation, deduplication, and Parquet output, with failed records routed to quarantine. The repository has corresponding transformation module names, but implementation details are not assumed here. Quality rules, field-level schemas, deduplication keys, partition columns, and quarantine record shape are **awaiting teammate confirmation**. PySpark is the local processing technology; AWS Glue is the intended managed AWS counterpart.

## Incremental processing, watermark, checkpoint, and recovery

```mermaid
flowchart TD
    CALLER[Caller / pipeline integration<br/>connection not implemented here]
    CALLER -->|read or update timestamp| WM[WatermarkManager]
    WM --> WFILE[data/state/watermarks.json]
    CALLER -->|read or save checkpoint| CM[CheckpointManager]
    CM --> CFILE[data/state/checkpoints.json]
    CALLER -. selection, commit ordering,<br/>retry and replay policy .-> TODO[Awaiting implementation / confirmation]
```

The implemented managers currently provide independent state operations; they are not wired together into an end-to-end incremental or recovery workflow:

- `WatermarkManager` stores one ISO timestamp per source in `data/state/watermarks.json` by default. It creates an empty JSON object when the file is absent. Updates accept a `datetime` or ISO timestamp, normalize it to UTC, and return `False` without writing when the proposed timestamp is earlier than the stored watermark. Reads return the stored timestamp or `None` for an unknown source. The manager writes directly to the state file; atomic replacement is not implemented.
- `CheckpointManager` stores one object per source in `data/state/checkpoints.json` by default. Each object contains `source`, `last_processed_timestamp`, `run_id`, and `updated_at`. It normalizes the processed timestamp to UTC, updates the timestamp and run ID when saved, and returns `None` for an unknown source. Missing state is treated as empty. Writes use a sibling temporary file and `os.replace` to replace the JSON state file. Saving a checkpoint does not enforce monotonic timestamp progress.
- Unit tests cover watermark creation, backward rejection, and forward progress. Checkpoint tests cover creation and retrieval, missing files, replacing a source's saved progress, multiple sources, and invalid source/run ID/timestamp inputs. They do not test the managers together or verify pipeline retry, replay, backfill, or crash recovery.

The repository also contains module names for incremental loading, recovery, run tracking, and idempotency, but this section makes no claim about their behavior. How a pipeline uses these two managers, when state is committed relative to output writes, and how failures, late-arriving records, retries, and backfills are handled are **awaiting teammate confirmation and integration**. Do not infer successful processing from a persisted watermark or checkpoint alone.

## Catalog, SQL analytics, and dashboard

```mermaid
flowchart LR
    CUR[Curated Parquet] --> CAT[Metadata and catalog]
    CAT --> SQL[Business SQL analytics]
    SQL --> OUT[Query results]
    OUT --> DASH[Dashboard]
    CAT -. AWS target .-> GLUE[Glue Data Catalog]
    SQL -. AWS target .-> ATHENA[Amazon Athena]
    CAT -. local .-> REG[JSON schema registry / metadata]
    SQL -. local .-> DUCK[DuckDB]
    DUCK --> OUT
    DASH -. local dashboard .-> STREAMLIT[Streamlit]
    STREAMLIT --> OUT
```

The intended cloud path is curated S3 data, Glue Data Catalog metadata, Athena SQL, and a consuming dashboard. The local mapping is Parquet, JSON metadata, DuckDB, and Streamlit. SQL files in `sql/` describe planned retail analyses, including sales, products, payments, inventory, delivery, and quality. Exact query schemas and dashboard wiring are awaiting teammate confirmation; no AWS catalog or Athena deployment is claimed.

## Security and monitoring

```mermaid
flowchart LR
    ACTOR[Pipeline or analyst] --> AUTH[Authorize access]
    AUTH -->|allowed| DATA[Storage and analytics]
    AUTH -->|denied| DENY[Reject and record denial]
    PROTECT[Mask sensitive data<br/>and protect stored data] --> DATA
    PIPE[Ingestion, processing,<br/>queries and recovery] --> OBS[Operational signals]
    DATA --> OBS
    DENY --> OBS
    OBS --> CW[CloudWatch in AWS<br/>Python logging and monitor locally]
```

The architecture intends least-privilege access, sensitive-data masking, and encryption, mapped to IAM and KMS in AWS and local access-control/encryption simulations. CloudWatch is the target for operational visibility; Python logging and monitoring are the stated local counterpart. Specific IAM principals, policies, KMS key design, masking rules, metrics, alert thresholds, and retention are awaiting teammate confirmation. Do not place credentials or secrets in the repository.

## Integration and failure-testing workflow

```mermaid
flowchart TD
    CHANGE[Integrate component changes] --> UNIT[Run component unit tests]
    UNIT --> INT[Run pipeline integration checks]
    INT --> CASE{Failure scenario}
    CASE --> DUP[Duplicate event]
    CASE --> LATE[Late event]
    CASE --> DRIFT[Schema drift]
    CASE --> PARTIAL[Partial pipeline failure]
    CASE --> PERM[Permission denial]
    CASE --> INVALID[Malformed or invalid record]
    DUP --> VERIFY[Check state, output,<br/>quarantine and run evidence]
    LATE --> VERIFY
    DRIFT --> VERIFY
    PARTIAL --> VERIFY
    PERM --> VERIFY
    INVALID --> VERIFY
    VERIFY --> REPORT[Record test results and<br/>known implementation gaps]
```

The repository README lists duplicate delivery, late events, schema drift, partial failure, permission denial, and malformed records as failure scenarios. The intended workflow is to run component tests, exercise integration and failure paths, then retain evidence and document gaps. Test coverage and integration readiness vary by component; do not present a scenario as passing until the corresponding test has been run and its result recorded. AWS-side failure testing remains pending until AWS resources and deployment are available.
