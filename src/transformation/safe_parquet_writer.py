import pyarrow as pa
import pyarrow.dataset as ds
from pathlib import Path
from uuid import uuid4

import shutil
import pyarrow.parquet as pq


def safe_write_parquet(table, output_path, partition=None):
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

    print(f"Safe Parquet publishing completed: {output_path}")

    return {
        "status": "SUCCESS",
        "record_count": written_count,
        "output_path": str(output_path)
    }

def safe_incremental_write(
    table,
    output_path,
    business_key,
    partition=None
):
    """
    Merge new records with existing curated records
    and safely publish the combined dataset.

    Identical replays are ignored.
    Conflicting records require an explicit update policy.
    """

    output_path = Path(output_path)

    if business_key not in table.column_names:
        raise ValueError(
            f"Missing business key: {business_key}"
        )

    if partition and partition not in table.column_names:
        raise ValueError(
            f"Missing partition column: {partition}"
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

            if set(existing_table.column_names) != set(
                table.column_names
            ):
                raise ValueError(
                    "Existing curated schema does not "
                    "match incoming schema"
                )

            existing_table = existing_table.select(
                table.column_names
            ).cast(table.schema)

            existing_rows = existing_table.to_pylist()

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

        if key not in merged_records:

            merged_records[key] = row
            inserted_count += 1

        elif merged_records[key] == row:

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
    print(f"Existing records: {len(existing_rows)}")
    print(f"Incoming records: {len(incoming_rows)}")
    print(f"Inserted records: {inserted_count}")
    print(f"Replayed records: {replayed_count}")
    print(f"Final records: {merged_table.num_rows}")

    return result
