
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def deduplicate_orders(df: DataFrame):

    # Generate a deterministic tie-breaker
    df = df.withColumn(
        "_record_hash",
        F.sha2(
            F.to_json(
                F.struct(*[F.col(c) for c in sorted(df.columns)])
            ),
            256
        )
    )

    # Group records by business key
    window_spec = (
        Window.partitionBy("order_id")
        .orderBy(
            F.col("order_timestamp").desc(),
            F.col("_record_hash").desc()
        )
    )

    ranked_df = df.withColumn(
        "_row_number",
        F.row_number().over(window_spec)
    )

    # Retain one record per order
    unique_df = ranked_df.filter(
        F.col("_row_number") == 1
    ).drop("_row_number", "_record_hash")

    # Separate duplicate records
    duplicate_df = ranked_df.filter(
        F.col("_row_number") > 1
    ).drop("_row_number", "_record_hash")

    duplicate_df = duplicate_df.withColumn(
        "rejection_reason",
        F.lit("DUPLICATE_ORDER_ID")
    )

    return unique_df, duplicate_df

# Reusable deduplication function
def deduplicate_records(
    df: DataFrame,
    business_key: str,
    timestamp_column=None
):

    # Generate deterministic record hash
    df = df.withColumn(
        "_record_hash",
        F.sha2(
            F.to_json(
                F.struct(
                    *[F.col(c) for c in sorted(df.columns)]
                )
            ),
            256
        )
    )

    # Define deterministic winner rule
    if timestamp_column:
        window_spec = (
            Window.partitionBy(business_key)
            .orderBy(
                F.col(timestamp_column).desc_nulls_last(),
                F.col("_record_hash").desc()
            )
        )

    else:
        window_spec = (
            Window.partitionBy(business_key)
            .orderBy(F.col("_record_hash").desc())
        )

    ranked_df = df.withColumn(
        "_row_number",
        F.row_number().over(window_spec)
    )

    # Retain unique records
    unique_df = ranked_df.filter(
        F.col("_row_number") == 1
    ).drop("_row_number", "_record_hash")

    # Separate duplicate records
    duplicate_df = ranked_df.filter(
        F.col("_row_number") > 1
    ).drop("_row_number", "_record_hash")

    duplicate_df = duplicate_df.withColumn(
        "rejection_reason",
        F.lit(f"DUPLICATE_{business_key.upper()}")
    )

    return unique_df, duplicate_df


# Payments deduplication
def deduplicate_payments(df: DataFrame):

    return deduplicate_records(
        df,
        "payment_id",
        "payment_timestamp"
    )


# Inventory deduplication
def deduplicate_inventory(df: DataFrame):

    return deduplicate_records(
        df,
        "event_id",
        "event_timestamp"
    )


# Delivery deduplication
def deduplicate_delivery(df: DataFrame):

    return deduplicate_records(
        df,
        "event_id",
        "event_timestamp"
    )


# Customer deduplication
def deduplicate_customers(df: DataFrame):

    return deduplicate_records(
        df,
        "customer_id"
    )
