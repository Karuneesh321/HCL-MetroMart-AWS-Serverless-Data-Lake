
import json

from pathlib import Path
from uuid import uuid4

import pyarrow.parquet as pq

from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

from src.transformation.pipeline import create_spark_session
from src.transformation.arrow_compat import dataframe_to_arrow
from src.transformation.quality_report import generate_quality_report
from src.transformation.safe_parquet_writer import (
    safe_incremental_write
)


# Approved streaming input schema
STREAM_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("event_timestamp", StringType(), True),
    StructField("ingestion_time", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("source", StringType(), True),
    StructField("payload_json", StringType(), True),
    StructField("input_error", StringType(), True),
    StructField("_corrupt_record", StringType(), True)
])


TIMEZONE_PATTERN = r"(Z|[+-]\d{2}:\d{2})$"


# 1. Read canonical and legacy JSON events
def read_stream_events(spark, json_files):

    records = []

    def optional_string(value):

        if value is None:
            return None

        if isinstance(value, str):
            return value

        return None

    def contains_email(value):

        if isinstance(value, dict):

            return any(
                "email" in str(key).lower()
                or contains_email(item)
                for key, item in value.items()
            )

        if isinstance(value, list):

            return any(
                contains_email(item)
                for item in value
            )

        return False

    for path in json_files:

        record = {
            field.name: None
            for field in STREAM_SCHEMA.fields
        }

        errors = []

        try:

            event = json.loads(
                path.read_text(encoding="utf-8-sig")
            )

            if not isinstance(event, dict):

                raise ValueError(
                    "Event must be a JSON object"
                )

            string_fields = [
                "event_id",
                "event_type",
                "event_time",
                "event_timestamp",
                "ingestion_time",
                "order_id",
                "source"
            ]

            for column in string_fields:

                value = event.get(column)

                if value is not None and not isinstance(
                    value, str
                ):

                    errors.append(
                        f"INVALID_{column.upper()}_TYPE"
                    )

                record[column] = optional_string(value)

            payload = event.get("payload")

            # Canonical payload support
            if "payload" in event:

                if not isinstance(payload, dict):

                    errors.append(
                        "INVALID_PAYLOAD_STRUCTURE"
                    )

                elif contains_email(payload):

                    errors.append(
                        "SENSITIVE_PAYLOAD_FIELD"
                    )

                else:

                    # Deterministic JSON serialization
                    record["payload_json"] = json.dumps(
                        payload,
                        sort_keys=True,
                        separators=(",", ":"),
                        ensure_ascii=False
                    )

                    payload_order_id = payload.get(
                        "order_id"
                    )

                    if payload_order_id is not None:

                        if not isinstance(
                            payload_order_id, str
                        ):

                            errors.append(
                                "INVALID_PAYLOAD_ORDER_ID"
                            )

                        else:

                            payload_order_id = (
                                payload_order_id.strip()
                            )

                            top_order_id = (
                                record["order_id"] or ""
                            ).strip()

                            if (
                                top_order_id
                                and payload_order_id
                                and top_order_id
                                != payload_order_id
                            ):

                                errors.append(
                                    "CONFLICTING_ORDER_ID"
                                )

                            elif not top_order_id:

                                record["order_id"] = (
                                    payload_order_id
                                )

            # Legacy flat JSON remains supported
            # without requiring a payload.

        except (
            json.JSONDecodeError,
            UnicodeError,
            ValueError
        ):

            # Do not retain potentially sensitive
            # malformed raw content in quarantine.
            record["_corrupt_record"] = path.name

        record["input_error"] = (
            "; ".join(errors) if errors else None
        )

        records.append(record)

    return spark.createDataFrame(
        records,
        schema=STREAM_SCHEMA
    )


# 2. Clean and normalize streaming events
def clean_stream_events(df):

    for column in [
        "event_id",
        "order_id",
        "event_time",
        "event_timestamp",
        "ingestion_time",
        "event_type",
        "source"
    ]:

        df = df.withColumn(
            column,
            F.trim(F.col(column))
        )

        df = df.withColumn(
            column,
            F.when(
                F.col(column) == "",
                F.lit(None).cast("string")
            ).otherwise(F.col(column))
        )

    df = df.withColumn(
        "event_type",
        F.upper(F.col("event_type"))
    )

    df = df.withColumn(
        "source",
        F.upper(F.col("source"))
    )

    # Preserve original timestamp values
    df = df.withColumn(
        "raw_event_time",
        F.col("event_time")
    )

    df = df.withColumn(
        "raw_event_timestamp",
        F.col("event_timestamp")
    )

    df = df.withColumn(
        "raw_ingestion_time",
        F.col("ingestion_time")
    )

    # Parse canonical and legacy timestamps
    df = df.withColumn(
        "parsed_event_time",
        F.expr(
            "try_cast(raw_event_time as timestamp)"
        )
    )

    df = df.withColumn(
        "parsed_legacy_timestamp",
        F.expr(
            "try_cast(raw_event_timestamp as timestamp)"
        )
    )

    # Canonical event timestamp
    df = df.withColumn(
        "event_timestamp",
        F.coalesce(
            F.col("parsed_event_time"),
            F.col("parsed_legacy_timestamp")
        )
    )

    df = df.withColumn(
        "ingestion_time",
        F.expr(
            "try_cast(raw_ingestion_time as timestamp)"
        )
    )

    return df


# 3. Validate streaming events
def validate_stream_events(df):

    df = df.withColumn(
        "rejection_reason",
        F.concat_ws(
            "; ",

            F.col("input_error"),
            F.when(
            (
                F.col("raw_event_time").isNotNull()
        |       F.col("payload_json").isNotNull()
            )
            & F.col("raw_ingestion_time").isNull(),
            "MISSING_INGESTION_TIME"
            ),

            F.when(
                F.col("_corrupt_record").isNotNull(),
                "MALFORMED_JSON"
            ),

            F.when(
                F.col("event_id").isNull(),
                "MISSING_EVENT_ID"
            ),

            F.when(
                F.col("event_type").isNull(),
                "MISSING_EVENT_TYPE"
            ),

            F.when(
                F.col("event_timestamp").isNull(),
                "INVALID_EVENT_TIMESTAMP"
            ),

            F.when(
                F.col("raw_event_time").isNotNull()
                & F.col("parsed_event_time").isNull(),
                "INVALID_EVENT_TIME"
            ),

            F.when(
                F.col("raw_event_timestamp").isNotNull()
                & F.col(
                    "parsed_legacy_timestamp"
                ).isNull(),
                "INVALID_LEGACY_TIMESTAMP"
            ),

            F.when(
                F.col("raw_event_time").isNotNull()
                & ~F.col("raw_event_time").rlike(
                    TIMEZONE_PATTERN
                ),
                "MISSING_TIMESTAMP_TIMEZONE"
            ),

            F.when(
                F.col("raw_event_timestamp").isNotNull()
                & ~F.col("raw_event_timestamp").rlike(
                    TIMEZONE_PATTERN
                ),
                "MISSING_TIMESTAMP_TIMEZONE"
            ),

            # Both timestamps must represent
            # the same instant when supplied.
            F.when(
                F.col("parsed_event_time").isNotNull()
                & F.col(
                    "parsed_legacy_timestamp"
                ).isNotNull()
                & (
                    F.col("parsed_event_time")
                    != F.col("parsed_legacy_timestamp")
                ),
                "CONFLICTING_EVENT_TIMESTAMPS"
            ),

            F.when(
                F.col("raw_ingestion_time").isNotNull()
                & F.col("ingestion_time").isNull(),
                "INVALID_INGESTION_TIME"
            ),

            F.when(
                F.col("raw_ingestion_time").isNotNull()
                & ~F.col("raw_ingestion_time").rlike(
                    TIMEZONE_PATTERN
                ),
                "MISSING_INGESTION_TIMEZONE"
            )
        )
    )

    valid_df = df.filter(
        F.col("rejection_reason") == ""
    ).select(
        "event_id",
        "event_type",
        "event_timestamp",
        "ingestion_time",
        "order_id",
        "source",
        "payload_json"
    )

    rejected_df = df.filter(
        F.col("rejection_reason") != ""
    )

    return valid_df, rejected_df


# 4. Deduplicate streaming events
def deduplicate_stream_events(df):

    # Ingestion time is metadata, not part
    # of the original business event identity.
    identity_columns = [
        "event_id",
        "event_type",
        "event_timestamp",
        "order_id",
        "source",
        "payload_json"
    ]

    df = df.withColumn(
        "_event_hash",
        F.sha2(
            F.to_json(
                F.struct(*identity_columns)
            ),
            256
        )
    )

    # Detect conflicting records sharing
    # the same event identifier.
    conflicts = (
        df.groupBy("event_id")
        .agg(
            F.countDistinct("_event_hash")
            .alias("_version_count")
        )
        .filter(F.col("_version_count") > 1)
        .select("event_id")
    )

    conflicting_df = df.join(
        conflicts,
        on="event_id",
        how="inner"
    ).drop(
        "_event_hash"
    ).withColumn(
        "rejection_reason",
        F.lit("CONFLICTING_EVENT_ID")
    )

    non_conflicting_df = df.join(
        conflicts,
        on="event_id",
        how="left_anti"
    )

    # Retain the earliest known ingestion time
    # for identical events within the same batch.
    window = (
        Window.partitionBy("event_id")
        .orderBy(
            F.col("ingestion_time").asc_nulls_last(),
            F.col("_event_hash").asc()
        )
    )

    ranked_df = non_conflicting_df.withColumn(
        "_row_number",
        F.row_number().over(window)
    )

    unique_df = ranked_df.filter(
        F.col("_row_number") == 1
    ).drop(
        "_row_number",
        "_event_hash"
    )

    duplicate_df = ranked_df.filter(
        F.col("_row_number") > 1
    ).drop(
        "_row_number",
        "_event_hash"
    ).withColumn(
        "rejection_reason",
        F.lit("DUPLICATE_EVENT_ID")
    )

    return unique_df, duplicate_df, conflicting_df


# 5. Generate approved curated streaming schema
def transform_stream_events(df):

    df = df.withColumn(
        "event_date",
        F.to_date(F.col("event_timestamp"))
    )

    return df.select(
        "event_id",
        "event_type",
        "event_timestamp",
        "ingestion_time",
        "order_id",
        "source",
        "payload_json",
        "event_date"
    )


# 6. Complete streaming transformation pipeline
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

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    raw_df = None

    try:

        print("\nProcessing streaming events")
        print(f"Run ID: {run_id}")
        print(f"Input directory: {input_directory}")
        print(f"JSON files found: {len(json_files)}")

        # Read canonical and legacy JSON
        raw_df = read_stream_events(
            spark,
            json_files
        ).cache()

        raw_df.count()

        # Cleaning
        cleaned_df = clean_stream_events(raw_df)

        # Validation
        valid_df, rejected_df = validate_stream_events(
            cleaned_df
        )

        # Deduplication and conflict detection
        unique_df, duplicate_df, conflicting_df = (
            deduplicate_stream_events(valid_df)
        )

        rejected_df = rejected_df.unionByName(
            conflicting_df,
            allowMissingColumns=True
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

        if report["reconciliation_status"] != "PASSED":

            raise RuntimeError(
                "Streaming reconciliation failed"
            )

        # Convert to Arrow
        curated_table = dataframe_to_arrow(curated_df)
        quarantine_table = dataframe_to_arrow(quarantine_df)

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

        # Curated output path
        curated_path = (
            Path(output_root)
            / "curated"
            / "stream_events"
        )

        # Safe incremental publishing
        write_result = safe_incremental_write(
            table=curated_table,
            output_path=curated_path,
            business_key="event_id",
            partition="event_date",
            allowed_new_columns={
                "ingestion_time",
                "payload_json"
            },
            preserve_on_replay={
                "ingestion_time"
            }
        )

        # Final summary
        print("\n===== STREAMING SUMMARY =====")

        print(f"Input: {report['input_count']}")
        print(f"Accepted: {report['accepted_count']}")
        print(f"Rejected: {report['rejected_count']}")
        print(f"Duplicates: {report['duplicate_count']}")

        print(
            f"Reconciliation: "
            f"{report['reconciliation_status']}"
        )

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
