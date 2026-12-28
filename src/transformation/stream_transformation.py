
from pathlib import Path
from uuid import uuid4

import pyarrow.parquet as pq

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

from src.transformation.pipeline import create_spark_session
from src.transformation.deduplication import deduplicate_records
from src.transformation.quality_report import generate_quality_report

from src.transformation.safe_parquet_writer import (
    safe_incremental_write
)


# Current streaming event schema
STREAM_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_timestamp", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("source", StringType(), True),
    StructField("_corrupt_record", StringType(), True)
])


# 1. Clean streaming events
def clean_stream_events(df):

    for column in ["event_id", "order_id"]:

        df = df.withColumn(
            column,
            F.trim(F.col(column))
        )

    df = df.withColumn(
        "event_type",
        F.upper(F.trim(F.col("event_type")))
    )

    df = df.withColumn(
        "source",
        F.upper(F.trim(F.col("source")))
    )

    df = df.withColumn(
        "raw_event_timestamp",
        F.col("event_timestamp")
    )

    df = df.withColumn(
        "event_timestamp",
        F.expr("try_cast(event_timestamp as timestamp)")
    )

    return df


# 2. Validate streaming events
def validate_stream_events(df):

    df = df.withColumn(
        "rejection_reason",
        F.concat_ws(
            "; ",

            F.when(
                F.col("_corrupt_record").isNotNull(),
                "MALFORMED_JSON"
            ),

            F.when(
                F.col("event_id").isNull() |
                (F.col("event_id") == ""),
                "MISSING_EVENT_ID"
            ),

            F.when(
                F.col("event_type").isNull() |
                (F.col("event_type") == ""),
                "MISSING_EVENT_TYPE"
            ),

            F.when(
                F.col("event_timestamp").isNull(),
                "INVALID_EVENT_TIMESTAMP"
            ),

            F.when(
                F.col("raw_event_timestamp").isNotNull() &
                ~F.col("raw_event_timestamp").rlike(
                    r"(Z|[+-]\d{2}:\d{2})$"
                ),
                "MISSING_TIMESTAMP_TIMEZONE"
            )
        )
    )

    valid_df = df.filter(
        F.col("rejection_reason") == ""
    ).drop(
        "rejection_reason",
        "_corrupt_record",
        "raw_event_timestamp"
    )

    rejected_df = df.filter(
        F.col("rejection_reason") != ""
    )

    return valid_df, rejected_df


# 3. Deduplicate streaming events
def deduplicate_stream_events(df):

    return deduplicate_records(
        df,
        "event_id",
        "event_timestamp"
    )


# 4. Transform streaming events
def transform_stream_events(df):

    df = df.withColumn(
        "event_date",
        F.to_date(F.col("event_timestamp"))
    )

    return df.select(
        "event_id",
        "event_type",
        "event_timestamp",
        "order_id",
        "source",
        "event_date"
    )


# 5. Complete streaming transformation pipeline
def run_stream_pipeline(
    input_path="data/streaming/events",
    output_root="data"
):

    run_id = uuid4().hex

    input_directory = Path(input_path)

    if not input_directory.is_dir():

        raise FileNotFoundError(
            f"Streaming folder not found: {input_path}"
        )

    json_files = sorted(
        input_directory.glob("*.json")
    )

    if not json_files:

        raise FileNotFoundError(
            f"No JSON events found in {input_path}"
        )

    spark = create_spark_session()

    raw_df = None

    try:

        print("\nProcessing streaming events")
        print(f"Run ID: {run_id}")
        print(f"Input directory: {input_directory}")
        print(f"JSON files found: {len(json_files)}")

        # Read individual multiline JSON files
        raw_df = (
            spark.read
            .schema(STREAM_SCHEMA)
            .option("multiLine", True)
            .option("mode", "PERMISSIVE")
            .option(
                "columnNameOfCorruptRecord",
                "_corrupt_record"
            )
            .json([str(path) for path in json_files])
            .cache()
        )

        # Materialize cached input
        raw_df.count()

        # Cleaning
        cleaned_df = clean_stream_events(raw_df)

        # Validation
        valid_df, rejected_df = validate_stream_events(
            cleaned_df
        )

        # Deduplication
        unique_df, duplicate_df = (
            deduplicate_stream_events(valid_df)
        )

        # Transformation
        curated_df = transform_stream_events(
            unique_df
        )

        # Quarantine
        quarantine_df = rejected_df.unionByName(
            duplicate_df,
            allowMissingColumns=True
        )

        # Quality report
        report = generate_quality_report(
            raw_df,
            curated_df,
            rejected_df,
            duplicate_df,
            run_id,
            source="stream_events"
        )

        # Reconciliation quality gate
        if report["reconciliation_status"] != "PASSED":

            raise RuntimeError(
                "Streaming reconciliation failed"
            )

        # Convert to Arrow
        curated_table = curated_df.toArrow()
        quarantine_table = quarantine_df.toArrow()

        # Write quarantine output
        quarantine_path = (
            Path(output_root)
            / "quarantine"
            / "stream_events"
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

        # Safely publish incremental curated events
        curated_path = (
            Path(output_root)
            / "curated"
            / "stream_events"
        )

        write_result = safe_incremental_write(
            table=curated_table,
            output_path=curated_path,
            business_key="event_id",
            partition="event_date"
        )

        # Final summary
        print("\n===== STREAMING SUMMARY =====")
        print(f"Input: {report['input_count']}")
        print(f"Accepted: {report['accepted_count']}")
        print(f"Rejected: {report['rejected_count']}")
        print(f"Duplicates: {report['duplicate_count']}")
        print(f"Reconciliation: {report['reconciliation_status']}")

        print("\nIncremental publishing results:")

        print(
            f"Existing events: "
            f"{write_result['existing_count']}"
        )

        print(
            f"New events inserted: "
            f"{write_result['inserted_count']}"
        )

        print(
            f"Identical replays: "
            f"{write_result['replayed_count']}"
        )

        print(
            f"Total curated events: "
            f"{write_result['final_count']}"
        )

        print(f"Curated path: {curated_path}")
        print(f"Quarantine path: {quarantine_path}")

        print("\nStreaming transformation completed.")

        return report

    finally:

        if raw_df is not None:

            raw_df.unpersist()

        spark.stop()


if __name__ == "__main__":
    run_stream_pipeline()
