
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform_orders(df: DataFrame) -> DataFrame:

    # Calculate gross amount
    df = df.withColumn(
        "gross_amount",
        (F.col("quantity") * F.col("unit_price"))
        .cast("decimal(20,2)")
    )

    # Calculate net amount after discount
    df = df.withColumn(
        "net_amount",
        (F.col("gross_amount") - F.col("discount"))
        .cast("decimal(20,2)")
    )

    # Extract order date
    df = df.withColumn(
        "order_date",
        F.to_date(F.col("order_timestamp"))
    )

    # Extract year, month and day
    df = df.withColumn(
        "year", F.year(F.col("order_timestamp"))
    )

    df = df.withColumn(
        "month", F.month(F.col("order_timestamp"))
    )

    df = df.withColumn(
        "day", F.dayofmonth(F.col("order_timestamp"))
    )

    return df

# Payments transformation
def transform_payments(df: DataFrame) -> DataFrame:

    df = df.withColumn(
        "payment_date",
        F.to_date(F.col("payment_timestamp"))
    )

    return df


# Inventory transformation
def transform_inventory(df: DataFrame) -> DataFrame:

    df = df.withColumn(
        "event_date",
        F.to_date(F.col("event_timestamp"))
    )

    return df


# Delivery transformation
def transform_delivery(df: DataFrame) -> DataFrame:

    df = df.withColumn(
        "event_date",
        F.to_date(F.col("event_timestamp"))
    )

    return df


# Customer transformation
def transform_customers(df: DataFrame) -> DataFrame:

    # Retain only approved analytics columns
    df = df.select(
        "customer_id",
        "city",
        "customer_segment"
    )

    return df
