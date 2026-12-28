
import re

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def standardize_columns(df: DataFrame) -> DataFrame:
    for column in df.columns:
        new_name = re.sub(
            r"[^a-zA-Z0-9]+", "_", column.strip()
        ).lower().strip("_")

        df = df.withColumnRenamed(column, new_name)

    return df


def clean_orders(df: DataFrame) -> DataFrame:
    df = standardize_columns(df)

    # Remove unnecessary whitespace
    for column in ["order_id", "customer_id", "product_id"]:
        df = df.withColumn(column, F.trim(F.col(column)))

    # Standardize channel and order status
    df = df.withColumn(
        "channel", F.upper(F.trim(F.col("channel")))
    )

    df = df.withColumn(
        "order_status", F.upper(F.trim(F.col("order_status")))
    )

    # Convert data types safely
    df = df.withColumn(
        "quantity", F.expr("try_cast(quantity as int)")
    )

    df = df.withColumn(
        "unit_price", F.expr("try_cast(unit_price as decimal(18,2))")
    )

    df = df.withColumn(
        "discount", F.expr("try_cast(discount as decimal(18,2))")
    )

    df = df.withColumn(
        "order_timestamp",
        F.expr("try_cast(order_timestamp as timestamp)")
    )

    return df

# Payments data cleaning
def clean_payments(df: DataFrame) -> DataFrame:

    df = standardize_columns(df)

    for column in ["payment_id", "order_id"]:
        df = df.withColumn(
            column, F.trim(F.col(column))
        )

    for column in ["payment_status", "payment_method"]:
        df = df.withColumn(
            column, F.upper(F.trim(F.col(column)))
        )

    df = df.withColumn(
        "payment_amount",
        F.expr("try_cast(payment_amount as decimal(18,2))")
    )

    df = df.withColumn(
        "payment_timestamp",
        F.expr("try_cast(payment_timestamp as timestamp)")
    )

    return df


# Inventory data cleaning
def clean_inventory(df: DataFrame) -> DataFrame:

    df = standardize_columns(df)

    for column in ["event_id", "product_id", "location_id"]:
        df = df.withColumn(
            column, F.trim(F.col(column))
        )

    df = df.withColumn(
        "event_type",
        F.upper(F.trim(F.col("event_type")))
    )

    df = df.withColumn(
        "stock_change",
        F.expr("try_cast(stock_change as int)")
    )

    df = df.withColumn(
        "event_timestamp",
        F.expr("try_cast(event_timestamp as timestamp)")
    )

    return df


# Delivery data cleaning
def clean_delivery(df: DataFrame) -> DataFrame:

    df = standardize_columns(df)

    for column in ["event_id", "order_id", "location_id"]:
        df = df.withColumn(
            column, F.trim(F.col(column))
        )

    df = df.withColumn(
        "delivery_status",
        F.upper(F.trim(F.col("delivery_status")))
    )

    df = df.withColumn(
        "event_timestamp",
        F.expr("try_cast(event_timestamp as timestamp)")
    )

    return df


# Customer data cleaning
def clean_customers(df: DataFrame) -> DataFrame:

    df = standardize_columns(df)

    df = df.withColumn(
        "customer_id",
        F.trim(F.col("customer_id"))
    )

    df = df.withColumn(
        "city",
        F.upper(F.trim(F.col("city")))
    )

    df = df.withColumn(
        "customer_segment",
        F.upper(F.trim(F.col("customer_segment")))
    )

    # Exclude sensitive information
    df = df.drop("email")

    return df
