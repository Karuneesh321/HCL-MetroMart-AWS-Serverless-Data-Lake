
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def validate_orders(df: DataFrame):

    required_fields = [
        "order_id",
        "customer_id",
        "product_id",
        "channel",
        "order_status"
    ]

    missing_key = F.lit(False)

    for field in required_fields:
        missing_key = missing_key | (
            F.col(field).isNull() |
            (F.trim(F.col(field)) == "")
        )

    df = df.withColumn(
        "rejection_reason",
        F.concat_ws(
            "; ",

            F.when(
                missing_key,
                "MISSING_REQUIRED_FIELD"
            ),

            F.when(
                F.col("order_timestamp").isNull(),
                "INVALID_TIMESTAMP"
            ),

            F.when(
                F.col("quantity").isNull() |
                (F.col("quantity") <= 0),
                "INVALID_QUANTITY"
            ),

            F.when(
                F.col("unit_price").isNull() |
                (F.col("unit_price") < 0),
                "INVALID_UNIT_PRICE"
            ),

            F.when(
                F.col("discount").isNull() |
                (F.col("discount") < 0),
                "INVALID_DISCOUNT"
            ),

            F.when(
                F.col("discount") >
                (F.col("quantity") * F.col("unit_price")),
                "DISCOUNT_EXCEEDS_GROSS_AMOUNT"
            ),

            F.when(
                ~F.col("order_status").isin(
                    "COMPLETED", "PENDING",
                    "CANCELLED", "SHIPPED",
                    "DELIVERED", "RETURNED",
                    "PROCESSING"
                ),
                "INVALID_ORDER_STATUS"
            )
        )
    )

    valid_df = df.filter(
        F.col("rejection_reason") == ""
    ).drop("rejection_reason")

    rejected_df = df.filter(
        F.col("rejection_reason") != ""
    )

    return valid_df, rejected_df

# Common helper for required fields
def missing_fields(columns):

    condition = F.lit(False)

    for column in columns:
        condition = condition | (
            F.col(column).isNull() |
            (F.trim(F.col(column).cast("string")) == "")
        )

    return condition


# Common helper to separate valid and rejected records
def split_records(df):

    valid_df = df.filter(
        F.col("rejection_reason") == ""
    ).drop("rejection_reason")

    rejected_df = df.filter(
        F.col("rejection_reason") != ""
    )

    return valid_df, rejected_df


# Payments validation
def validate_payments(df: DataFrame):

    df = df.withColumn(
        "rejection_reason",
        F.concat_ws(
            "; ",

            F.when(
                missing_fields([
                    "payment_id",
                    "order_id",
                    "payment_status",
                    "payment_method"
                ]),
                "MISSING_REQUIRED_FIELD"
            ),

            F.when(
                F.col("payment_timestamp").isNull(),
                "INVALID_TIMESTAMP"
            ),

            F.when(
                F.col("payment_amount").isNull() |
                (F.col("payment_amount") < 0),
                "INVALID_PAYMENT_AMOUNT"
            ),

            F.when(
                ~F.col("payment_status").isin(
                    "SUCCESS", "SUCCESSFUL", "FAILED",
                    "PENDING", "REFUNDED", "COMPLETED",
                    "CANCELLED", "PAID"
                ),
                "INVALID_PAYMENT_STATUS"
            )
        )
    )

    return split_records(df)


# Inventory validation
def validate_inventory(df: DataFrame):

    df = df.withColumn(
        "rejection_reason",
        F.concat_ws(
            "; ",

            F.when(
                missing_fields([
                    "event_id",
                    "product_id",
                    "location_id",
                    "event_type"
                ]),
                "MISSING_REQUIRED_FIELD"
            ),

            F.when(
                F.col("event_timestamp").isNull(),
                "INVALID_TIMESTAMP"
            ),

            F.when(
                F.col("stock_change").isNull(),
                "INVALID_STOCK_CHANGE"
            ),

            F.when(
                ~F.col("event_type").isin(
                    "RESTOCK", "SALE", "RETURN",
                    "ADJUSTMENT", "TRANSFER",
                    "STOCK_IN", "STOCK_OUT"
                ),
                "INVALID_EVENT_TYPE"
            )
        )
    )

    return split_records(df)


# Delivery validation
def validate_delivery(df: DataFrame):

    df = df.withColumn(
        "rejection_reason",
        F.concat_ws(
            "; ",

            F.when(
                missing_fields([
                    "event_id",
                    "order_id",
                    "location_id",
                    "delivery_status"
                ]),
                "MISSING_REQUIRED_FIELD"
            ),

            F.when(
                F.col("event_timestamp").isNull(),
                "INVALID_TIMESTAMP"
            ),

            F.when(
                ~F.col("delivery_status").isin(
                    "PENDING", "SHIPPED",
                    "IN_TRANSIT", "OUT_FOR_DELIVERY",
                    "DELIVERED", "FAILED",
                    "CANCELLED", "RETURNED",
                    "DISPATCHED"
                ),
                "INVALID_DELIVERY_STATUS"
            )
        )
    )

    return split_records(df)


# Customer validation
def validate_customers(df: DataFrame):

    df = df.withColumn(
        "rejection_reason",
        F.concat_ws(
            "; ",

            F.when(
                missing_fields([
                    "customer_id",
                    "city",
                    "customer_segment"
                ]),
                "MISSING_REQUIRED_FIELD"
            )
        )
    )

    return split_records(df)
