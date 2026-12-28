
from pathlib import Path
from uuid import uuid4

import shutil
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq


def safe_write_parquet(
    table,
    output_path,
    partition=None
):
    """
    Safely publish a complete curated dataset snapshot.

    Existing data is backed up before publishing.
    Failed publishing attempts restore the previous output.
    """

    output_path = Path(output_path)

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    transaction_id = uuid4().hex

    staging_path = output_path.parent / (
        f".{output_path.name}_staging_{transaction_id}"
    )

    backup_path = output_path.parent / (
        f".{output_path.name}_backup_{transaction_id}"
    )

    staging_path.mkdir()

    try:

        # 1. Write replacement data into staging
        if partition and table.num_rows > 0:

            pq.write_to_dataset(
                table,
                root_path=str(staging_path),
                partition_cols=[partition],
                compression="snappy"
            )

        else:

            pq.write_table(
                table,
                str(staging_path / "data.parquet"),
                compression="snappy"
            )

        # 2. Validate staged Parquet files
        parquet_files = list(
            staging_path.rglob("*.parquet")
        )

        if not parquet_files:

            raise RuntimeError(
                "No Parquet files generated"
            )

        written_count = sum(
            pq.ParquetFile(file).metadata.num_rows
            for file in parquet_files
        )

        if written_count != table.num_rows:

            raise RuntimeError(
                "Parquet record count validation failed"
            )

        # 3. Preserve existing curated output
        if output_path.exists():

            output_path.rename(backup_path)

        # 4. Publish validated replacement
        try:

            staging_path.rename(output_path)

        except Exception:

            if backup_path.exists():

                backup_path.rename(output_path)

            raise

    finally:

        # Remove incomplete staging data
        if staging_path.exists():

            shutil.rmtree(staging_path)

    # 5. Remove backup after successful publishing
    if backup_path.exists():

        try:

            shutil.rmtree(backup_path)

        except OSError:

            print(f"Backup retained: {backup_path}")

    print(
        f"Safe Parquet publishing completed: {output_path}"
    )

    return {
        "status": "SUCCESS",
        "record_count": written_count,
        "output_path": str(output_path)
    }


def align_existing_schema(
    existing_table,
    incoming_schema,
    allowed_new_columns=None
):
    """
    Support explicitly approved nullable column additions.

    Unexpected columns, missing required columns and
    incompatible data types are rejected.
    """

    allowed_new_columns = set(
        allowed_new_columns or []
    )

    existing_columns = set(
        existing_table.column_names
    )

    incoming_columns = set(
        incoming_schema.names
    )

    unexpected_columns = (
        existing_columns - incoming_columns
    )

    missing_columns = (
        incoming_columns - existing_columns
    )

    if unexpected_columns:

        raise ValueError(
            "Unexpected existing curated columns: "
            f"{sorted(unexpected_columns)}"
        )

    unsupported_missing = (
        missing_columns - allowed_new_columns
    )

    if unsupported_missing:

        raise ValueError(
            "Existing curated schema does not "
            "match incoming schema. Missing columns: "
            f"{sorted(unsupported_missing)}"
        )

    # Add approved nullable columns to legacy records
    for column in sorted(missing_columns):

        field = incoming_schema.field(column)

        if not field.nullable:

            raise ValueError(
                f"Cannot add non-nullable column: {column}"
            )

        existing_table = existing_table.append_column(
            column,
            pa.nulls(
                existing_table.num_rows,
                type=field.type
            )
        )

        print(
            f"Schema evolution: added {column} "
            "with NULL values for legacy records"
        )

    # Reject unexpected type changes
    for field in incoming_schema:

        existing_type = (
            existing_table.schema.field(field.name).type
        )

        if existing_type != field.type:

            raise ValueError(
                f"Incompatible type for {field.name}: "
                f"{existing_type} != {field.type}"
            )

    return existing_table.select(
        incoming_schema.names
    ).cast(incoming_schema)


def safe_incremental_write(
    table,
    output_path,
    business_key,
    partition=None,
    allowed_new_columns=None,
    preserve_on_replay=None
):
    """
    Merge incoming records with existing curated records.

    Supports:
    - Historical record preservation
    - Identical replay deduplication
    - Controlled nullable schema evolution
    - First ingestion timestamp preservation
    - Conflicting record protection
    - Safe snapshot publishing
    """

    output_path = Path(output_path)

    allowed_new_columns = set(
        allowed_new_columns or []
    )

    preserve_on_replay = set(
        preserve_on_replay or []
    )

    if business_key not in table.column_names:

        raise ValueError(
            f"Missing business key: {business_key}"
        )

    if partition and partition not in table.column_names:

        raise ValueError(
            f"Missing partition column: {partition}"
        )

    # Validate replay preservation configuration
    if not preserve_on_replay.issubset(
        set(table.column_names)
    ):

        raise ValueError(
            "Replay preservation contains unknown columns"
        )

    protected_columns = {business_key}

    if partition:

        protected_columns.add(partition)

    if preserve_on_replay.intersection(
        protected_columns
    ):

        raise ValueError(
            "Business keys and partition columns "
            "cannot be ignored during replay"
        )

    incoming_rows = table.to_pylist()

    existing_rows = []

    # 1. Read existing curated records
    if output_path.exists():

        parquet_files = list(
            output_path.rglob("*.parquet")
        )

        if parquet_files:

            if partition:

                partition_schema = pa.schema([
                    table.schema.field(partition)
                ])

                existing_table = ds.dataset(
                    str(output_path),
                    format="parquet",
                    partitioning=ds.partitioning(
                        partition_schema,
                        flavor="hive"
                    )
                ).to_table()

            else:

                existing_table = pq.read_table(
                    str(output_path)
                )

            # Controlled schema compatibility
            existing_table = align_existing_schema(
                existing_table,
                table.schema,
                allowed_new_columns
            )

            existing_rows = (
                existing_table.to_pylist()
            )

    # 2. Index existing records
    merged_records = {}

    for row in existing_rows:

        key = row[business_key]

        if key is None or key == "":

            raise ValueError(
                "Existing record has an invalid key"
            )

        if key in merged_records:

            raise ValueError(
                f"Duplicate existing key: {key}"
            )

        merged_records[key] = row

    inserted_count = 0
    replayed_count = 0

    # 3. Merge incoming records
    for row in incoming_rows:

        key = row[business_key]

        if key is None or key == "":

            raise ValueError(
                "Incoming record has an invalid key"
            )

        # Insert previously unseen records
        if key not in merged_records:

            merged_records[key] = row
            inserted_count += 1

            continue

        existing_row = merged_records[key]

        # Preserve approved metadata during replay
        comparable_row = dict(row)

        for column in preserve_on_replay:

            comparable_row[column] = (
                existing_row[column]
            )

        # Identical business event replay
        if existing_row == comparable_row:

            replayed_count += 1

        else:

            raise ValueError(
                f"Conflicting record for key {key}. "
                "An agreed update policy is required."
            )

    # 4. Construct combined curated table
    merged_table = pa.Table.from_pylist(
        list(merged_records.values()),
        schema=table.schema
    )

    # 5. Safely publish merged dataset
    result = safe_write_parquet(
        merged_table,
        output_path,
        partition=partition
    )

    result.update({
        "existing_count": len(existing_rows),
        "incoming_count": len(incoming_rows),
        "inserted_count": inserted_count,
        "replayed_count": replayed_count,
        "final_count": merged_table.num_rows
    })

    print("\n===== INCREMENTAL WRITE SUMMARY =====")

    print(
        f"Existing records: {len(existing_rows)}"
    )

    print(
        f"Incoming records: {len(incoming_rows)}"
    )

    print(f"Inserted records: {inserted_count}")
    print(f"Replayed records: {replayed_count}")
    print(f"Final records: {merged_table.num_rows}")

    return result
