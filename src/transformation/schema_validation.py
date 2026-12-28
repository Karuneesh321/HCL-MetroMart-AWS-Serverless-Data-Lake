
from src.transformation.cleaning import standardize_columns


EXPECTED_SCHEMAS = {
    "orders": {
        "order_id", "customer_id", "product_id",
        "channel", "order_timestamp", "quantity",
        "unit_price", "discount", "order_status"
    },

    "payments": {
        "payment_id", "order_id",
        "payment_timestamp", "payment_amount",
        "payment_status", "payment_method"
    },

    "inventory_events": {
        "event_id", "product_id", "event_timestamp",
        "location_id", "stock_change", "event_type"
    },

    "delivery_events": {
        "event_id", "order_id", "event_timestamp",
        "delivery_status", "location_id"
    },

    "customers": {
        "customer_id", "city",
        "customer_segment", "email"
    }
}


def validate_schema(df, source):

    df = standardize_columns(df)

    if len(df.columns) != len(set(df.columns)):
        raise ValueError(
            f"Duplicate column names detected in {source}"
        )

    expected = EXPECTED_SCHEMAS[source]
    actual = set(df.columns)

    missing = expected - actual
    unexpected = actual - expected

    if missing:
        raise ValueError(
            f"Schema drift detected in {source}. "
            f"Missing required columns: {sorted(missing)}"
        )

    if unexpected:
        print(
            f"SCHEMA WARNING [{source}]: "
            f"Unexpected columns: {sorted(unexpected)}"
        )

        df = df.select(
            *[c for c in df.columns if c in expected]
        )

    else:
        print(f"Schema validation PASSED: {source}")

    return df
