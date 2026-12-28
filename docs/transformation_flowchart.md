
# PySpark Transformation and Data Quality Flowchart

```mermaid
flowchart TD
    A[Raw Batch CSV Files] --> C[PySpark Data Reader]
    B[Streaming JSON Events] --> C
    C --> D[Schema Validation and Standardization]
    D --> E[Data Cleaning and Type Conversion]
    E --> F[Data Quality Validation]
    F --> G{Valid Record?}
    G -->|No| H[Quarantine Invalid Records]
    G -->|Yes| I[Deterministic Deduplication]
    I --> J{Duplicate?}
    J -->|Yes| H
    J -->|No| K[Business Transformations]
    K --> L[Privacy Protection]
    L --> M[Generate Date Partitions]
    M --> N[Curated Snappy Parquet]
    H --> O[Data Quality Report]
    N --> O
    O --> P[Record Count Reconciliation]
    P --> Q{Reconciliation Passed?}
    Q -->|Yes| R[Ready for Downstream Integration]
    Q -->|No| S[Report Failure]
```
