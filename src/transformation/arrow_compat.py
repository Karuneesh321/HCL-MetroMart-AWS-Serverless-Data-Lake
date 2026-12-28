"""Convert Spark DataFrames to Arrow across supported PySpark versions."""

import pyarrow as pa


def _arrow_type(data_type):
    """Convert a Spark schema type without pandas/distutils dependencies."""
    from pyspark.sql.types import (
        ArrayType, BinaryType, BooleanType, ByteType, DateType, DayTimeIntervalType,
        DecimalType, DoubleType, FloatType, IntegerType, LongType, MapType,
        NullType, ShortType, StringType, StructType, TimestampNTZType,
        TimestampType, UserDefinedType,
    )

    if isinstance(data_type, BooleanType):
        return pa.bool_()
    if isinstance(data_type, ByteType):
        return pa.int8()
    if isinstance(data_type, ShortType):
        return pa.int16()
    if isinstance(data_type, IntegerType):
        return pa.int32()
    if isinstance(data_type, LongType):
        return pa.int64()
    if isinstance(data_type, FloatType):
        return pa.float32()
    if isinstance(data_type, DoubleType):
        return pa.float64()
    if isinstance(data_type, DecimalType):
        return pa.decimal128(data_type.precision, data_type.scale)
    if isinstance(data_type, StringType):
        return pa.string()
    if isinstance(data_type, BinaryType):
        return pa.binary()
    if isinstance(data_type, DateType):
        return pa.date32()
    if isinstance(data_type, TimestampType):
        return pa.timestamp("us", tz="UTC")
    if isinstance(data_type, TimestampNTZType):
        return pa.timestamp("us")
    if isinstance(data_type, DayTimeIntervalType):
        return pa.duration("us")
    if isinstance(data_type, ArrayType):
        return pa.list_(pa.field("element", _arrow_type(data_type.elementType),
                                 nullable=data_type.containsNull))
    if isinstance(data_type, MapType):
        return pa.map_(
            pa.field("key", _arrow_type(data_type.keyType), nullable=False),
            pa.field("value", _arrow_type(data_type.valueType),
                     nullable=data_type.valueContainsNull),
        )
    if isinstance(data_type, StructType):
        return pa.struct([
            pa.field(field.name, _arrow_type(field.dataType), nullable=field.nullable)
            for field in data_type
        ])
    if isinstance(data_type, NullType):
        return pa.null()
    if isinstance(data_type, UserDefinedType):
        return _arrow_type(data_type.sqlType())
    raise TypeError(f"Unsupported Spark type for Arrow conversion: {data_type}")


def dataframe_to_arrow(dataframe):
    """Use Spark's public conversion when available, with a 3.x fallback."""
    native = getattr(dataframe, "toArrow", None)
    if callable(native):
        return native()

    batches = dataframe._collect_as_arrow()
    if batches:
        return pa.Table.from_batches(batches)

    # Spark 3.x returns no batches for an empty DataFrame. Preserve its schema
    # without requiring pandas (or distutils, removed from Python 3.12).
    schema = pa.schema([
        pa.field(field.name, _arrow_type(field.dataType), nullable=field.nullable)
        for field in dataframe.schema
    ])
    return pa.Table.from_batches([], schema=schema)
