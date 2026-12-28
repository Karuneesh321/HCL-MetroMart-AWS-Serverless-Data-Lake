
import pytest

from src.transformation.pipeline import create_spark_session
from src.transformation.schema_validation import validate_schema


@pytest.fixture(scope="module")
def spark():

    session = create_spark_session()

    yield session

    session.stop()


@pytest.fixture
def orders_df(spark):

    return spark.read.option(
        "header", True
    ).csv("tests/fixtures/orders_batch.csv")


# 1. Correct schema
def test_correct_schema(orders_df):

    result = validate_schema(orders_df, "orders")

    assert len(result.columns) == 9


# 2. Missing required column
def test_missing_column(orders_df):

    modified_df = orders_df.drop("order_id")

    with pytest.raises(
        ValueError,
        match="Missing required columns"
    ):

        validate_schema(modified_df, "orders")


# 3. Unexpected additional column
def test_unexpected_column(orders_df):

    from pyspark.sql import functions as F

    modified_df = orders_df.withColumn(
        "extra_column",
        F.lit("unexpected")
    )

    result = validate_schema(
        modified_df,
        "orders"
    )

    assert "extra_column" not in result.columns
    assert len(result.columns) == 9


# 4. Column name standardization
def test_column_standardization(orders_df):

    modified_df = orders_df.withColumnRenamed(
        "order_id",
        "Order ID"
    )

    result = validate_schema(
        modified_df,
        "orders"
    )

    assert "order_id" in result.columns


# 5. Duplicate standardized column names
def test_duplicate_columns(orders_df):

    from pyspark.sql import functions as F

    modified_df = orders_df.withColumn(
        "Order ID",
        F.lit("ORD999")
    )

    with pytest.raises(
        ValueError,
        match="Duplicate column names"
    ):

        validate_schema(modified_df, "orders")


# 6. Missing multiple required columns
def test_multiple_missing_columns(orders_df):

    modified_df = orders_df.drop(
        "quantity",
        "unit_price"
    )

    with pytest.raises(ValueError) as error:

        validate_schema(modified_df, "orders")

    assert "quantity" in str(error.value)
    assert "unit_price" in str(error.value)
