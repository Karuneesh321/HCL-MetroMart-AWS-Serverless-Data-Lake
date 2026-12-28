
from pathlib import Path
from uuid import uuid4
import os
import sys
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

from src.transformation.input_resolver import (
    resolve_input_path,
    resolve_all_inputs
)

from src.transformation.safe_parquet_writer import (
    safe_incremental_write
)
from src.transformation.arrow_compat import dataframe_to_arrow


# Dataset configuration
DATASETS = {
    "orders": {
        "file": "orders_batch.csv",
        "clean": clean_orders,
        "validate": validate_orders,
        "deduplicate": deduplicate_orders,
        "transform": transform_orders,
        "partition": "order_date",
        "business_key": "order_id"
    },

    "payments": {
        "file": "payments_batch.csv",
        "clean": clean_payments,
        "validate": validate_payments,
        "deduplicate": deduplicate_payments,
        "transform": transform_payments,
        "partition": "payment_date",
        "business_key": "payment_id"
    },

    "inventory_events": {
        "file": "inventory_events.csv",
        "clean": clean_inventory,
        "validate": validate_inventory,
        "deduplicate": deduplicate_inventory,
        "transform": transform_inventory,
        "partition": "event_date",
        "business_key": "event_id"
    },

    "delivery_events": {
        "file": "delivery_events.csv",
        "clean": clean_delivery,
        "validate": validate_delivery,
        "deduplicate": deduplicate_delivery,
        "transform": transform_delivery,
        "partition": "event_date",
        "business_key": "event_id"
    },

    "customers": {
        "file": "customer_master.csv",
        "clean": clean_customers,
        "validate": validate_customers,
        "deduplicate": deduplicate_customers,
        "transform": transform_customers,
        "partition": None,
        "business_key": "customer_id"
    }
}


# Create Spark session
def create_spark_session():

    # Spark 3.x selects the Python worker from this environment variable.
    # Use the active interpreter so Windows app execution aliases are avoided.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

    spark = (
        SparkSession.builder
        .appName("MetroMart-Transformation")
        .master("local[2]")
        .config("spark.pyspark.python", sys.executable)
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
    print(f"Input path: {input_path}")

    if not Path(input_path).is_file():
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
    curated_table = dataframe_to_arrow(curated_df)
    quarantine_table = dataframe_to_arrow(quarantine_df)

    # 11. Write quarantine Parquet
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

    # 12. Safely publish incremental curated data
    curated_path = (
        Path(output_root) / "curated" / source
    )

    write_result = safe_incremental_write(
        table=curated_table,
        output_path=curated_path,
        business_key=config["business_key"],
        partition=config["partition"]
    )

    # 13. Display results
    print(f"\nDataset: {source}")
    print(f"Input: {report['input_count']}")
    print(f"Accepted: {report['accepted_count']}")
    print(f"Rejected: {report['rejected_count']}")
    print(f"Duplicates: {report['duplicate_count']}")
    print(f"Quality score: {report['quality_score_percent']}%")
    print(f"Reconciliation: {report['reconciliation_status']}")

    print("\nIncremental publishing results:")

    print(
        f"Existing records: "
        f"{write_result['existing_count']}"
    )

    print(
        f"New records inserted: "
        f"{write_result['inserted_count']}"
    )

    print(
        f"Identical replays: "
        f"{write_result['replayed_count']}"
    )

    print(
        f"Total curated records: "
        f"{write_result['final_count']}"
    )

    print(f"Curated path: {curated_path}")
    print(f"Quarantine path: {quarantine_path}")

    if source == "orders":

        total_net_amount = (
            curated_df
            .agg({"net_amount": "sum"})
            .collect()[0][0]
        )

        print(
            f"Current batch net amount: "
            f"{total_net_amount}"
        )

    return report


# Run an individual dataset
def run_pipeline(
    input_path=None,
    source="orders",
    output_root="data"
):

    if input_path is None:

        input_path = resolve_input_path(
            "data/raw",
            source
        )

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

    resolved_inputs = resolve_all_inputs(input_dir)

    run_id = uuid4().hex
    spark = create_spark_session()

    reports = {}

    try:

        for source in DATASETS:

            reports[source] = process_dataset(
                spark,
                source,
                resolved_inputs[source],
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
