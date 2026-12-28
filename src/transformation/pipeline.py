
from pathlib import Path
from uuid import uuid4
import shutil
import pyarrow.parquet as pq

from pyspark.sql import SparkSession

from src.transformation.cleaning import (
    clean_orders,
    clean_payments,
    clean_inventory,
    clean_delivery,
    clean_customers
)

from src.transformation.validation import (
    validate_orders,
    validate_payments,
    validate_inventory,
    validate_delivery,
    validate_customers
)

from src.transformation.deduplication import (
    deduplicate_orders,
    deduplicate_payments,
    deduplicate_inventory,
    deduplicate_delivery,
    deduplicate_customers
)

from src.transformation.transform import (
    transform_orders,
    transform_payments,
    transform_inventory,
    transform_delivery,
    transform_customers
)

from src.transformation.quality_report import (
    generate_quality_report
)

from src.transformation.schema_validation import (
    validate_schema
)


# Dataset configuration
DATASETS = {
    "orders": {
        "file": "orders_batch.csv",
        "clean": clean_orders,
        "validate": validate_orders,
        "deduplicate": deduplicate_orders,
        "transform": transform_orders,
        "partition": "order_date"
    },

    "payments": {
        "file": "payments_batch.csv",
        "clean": clean_payments,
        "validate": validate_payments,
        "deduplicate": deduplicate_payments,
        "transform": transform_payments,
        "partition": "payment_date"
    },

    "inventory_events": {
        "file": "inventory_events.csv",
        "clean": clean_inventory,
        "validate": validate_inventory,
        "deduplicate": deduplicate_inventory,
        "transform": transform_inventory,
        "partition": "event_date"
    },

    "delivery_events": {
        "file": "delivery_events.csv",
        "clean": clean_delivery,
        "validate": validate_delivery,
        "deduplicate": deduplicate_delivery,
        "transform": transform_delivery,
        "partition": "event_date"
    },

    "customers": {
        "file": "customer_master.csv",
        "clean": clean_customers,
        "validate": validate_customers,
        "deduplicate": deduplicate_customers,
        "transform": transform_customers,
        "partition": None
    }
}


# Create Spark session
def create_spark_session():

    spark = (
        SparkSession.builder
        .appName("MetroMart-Transformation")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    return spark


# Common dataset processing pipeline
def process_dataset(
    spark,
    source,
    input_path,
    run_id,
    output_root="data"
):

    config = DATASETS[source]

    print(f"\nProcessing dataset: {source}")

    if not Path(input_path).exists():
        raise FileNotFoundError(
            f"Input file not found: {input_path}"
        )

    # 1. Read raw CSV
    raw_df = (
        spark.read
        .option("header", True)
        .csv(str(input_path))
    )

    # 2. Validate input schema
    raw_df = validate_schema(raw_df, source)

    # 3. Clean records
    cleaned_df = config["clean"](raw_df)

    # 4. Validate records
    valid_df, rejected_df = config["validate"](
        cleaned_df
    )

    # 5. Deduplicate records
    unique_df, duplicate_df = config["deduplicate"](
        valid_df
    )

    # 6. Transform records
    curated_df = config["transform"](unique_df)

    # 7. Combine rejected and duplicate records
    quarantine_df = rejected_df.unionByName(
        duplicate_df,
        allowMissingColumns=True
    )

    # 8. Generate quality report
    report = generate_quality_report(
        raw_df,
        curated_df,
        rejected_df,
        duplicate_df,
        run_id,
        source=source
    )

    # 9. Reconciliation quality gate
    if report["reconciliation_status"] != "PASSED":
        raise RuntimeError(
            f"Reconciliation failed for {source}"
        )

    # 10. Prepare Arrow tables
    curated_table = curated_df.toArrow()
    quarantine_table = quarantine_df.toArrow()

    # 11. Write curated Parquet
    curated_path = (
        Path(output_root) / "curated" / source
    )

    if curated_path.exists():
        shutil.rmtree(curated_path)

    curated_path.mkdir(
        parents=True,
        exist_ok=True
    )

    partition = config["partition"]

    if partition and curated_table.num_rows > 0:

        pq.write_to_dataset(
            curated_table,
            root_path=str(curated_path),
            partition_cols=[partition],
            compression="snappy"
        )

    else:

        pq.write_table(
            curated_table,
            str(curated_path / "data.parquet"),
            compression="snappy"
        )

    # 12. Write quarantine Parquet
    quarantine_path = (
        Path(output_root)
        / "quarantine"
        / source
        / run_id
    )

    quarantine_path.mkdir(
        parents=True,
        exist_ok=True
    )

    pq.write_table(
        quarantine_table,
        str(quarantine_path / "rejected.parquet"),
        compression="snappy"
    )

    # 13. Display results
    print(f"\nDataset: {source}")
    print(f"Input: {report['input_count']}")
    print(f"Accepted: {report['accepted_count']}")
    print(f"Rejected: {report['rejected_count']}")
    print(f"Duplicates: {report['duplicate_count']}")
    print(f"Quality score: {report['quality_score_percent']}%")
    print(f"Reconciliation: {report['reconciliation_status']}")
    print(f"Curated path: {curated_path}")
    print(f"Quarantine path: {quarantine_path}")

    if source == "orders":

        total_net_amount = (
            curated_df
            .agg({"net_amount": "sum"})
            .collect()[0][0]
        )

        print(f"Total net amount: {total_net_amount}")

    return report


# Run an individual dataset
def run_pipeline(
    input_path="data/raw/orders_batch.csv",
    source="orders",
    output_root="data"
):

    run_id = uuid4().hex
    spark = create_spark_session()

    try:

        report = process_dataset(
            spark,
            source,
            input_path,
            run_id,
            output_root
        )

        print("\nPipeline completed successfully.")

        return report

    finally:
        spark.stop()


# Run all five datasets
def run_all_datasets(
    input_dir="data/raw",
    output_root="data"
):

    run_id = uuid4().hex
    spark = create_spark_session()

    reports = {}

    try:

        # Check required input files
        missing_files = [
            config["file"]
            for config in DATASETS.values()
            if not (
                Path(input_dir) / config["file"]
            ).exists()
        ]

        if missing_files:
            raise FileNotFoundError(
                f"Missing input files: {missing_files}"
            )

        # Process all datasets
        for source, config in DATASETS.items():

            input_path = (
                Path(input_dir) / config["file"]
            )

            reports[source] = process_dataset(
                spark,
                source,
                input_path,
                run_id,
                output_root
            )

        # Display final summary
        print("\n========== FINAL SUMMARY ==========")

        for source, report in reports.items():

            print(
                f"{source}: "
                f"{report['accepted_count']} accepted, "
                f"{report['total_quarantined']} quarantined, "
                f"{report['reconciliation_status']}"
            )

        print("\nAll five datasets processed successfully.")
        print(f"Run ID: {run_id}")

        return reports

    finally:
        spark.stop()


if __name__ == "__main__":
    run_all_datasets()
