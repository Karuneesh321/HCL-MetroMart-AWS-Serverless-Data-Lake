"""Manage MetroMart external tables in AWS Glue Catalog."""

import json
from pathlib import Path

import boto3
from botocore.exceptions import ClientError


ROOT = Path(__file__).resolve().parents[2]


class GlueCatalogManager:

    def __init__(self, client=None):
        config_path = ROOT / "config" / "analytics_config.json"
        self.config = json.loads(config_path.read_text())
        self.aws = self.config["aws"]
        self.database = self.aws["database"]

        if client is None:
            session = boto3.Session(
                profile_name=self.aws["profile"],
                region_name=self.aws["region"]
            )
            client = session.client("glue")

        self.client = client

    def validate_database(self):
        response = self.client.get_database(
            Name=self.database
        )
        return response["Database"]

    def list_tables(self):
        paginator = self.client.get_paginator("get_tables")

        tables = []

        for page in paginator.paginate(
            DatabaseName=self.database
        ):
            tables.extend(page.get("TableList", []))

        return tables

    def register_table(self, definition):
        name = definition["name"]
        location = definition["location"]

        allowed_prefix = (
            f"s3://{self.aws['bucket']}/curated/"
        )

        if not location.startswith(allowed_prefix):
            raise ValueError(
                "Table location must be inside curated zone"
            )

        table_input = {
            "Name": name,
            "Description": definition.get(
                "description", "MetroMart curated dataset"
            ),
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {
                "classification": "parquet",
                "EXTERNAL": "TRUE"
            },
            "PartitionKeys": definition.get(
                "partition_keys", []
            ),
            "StorageDescriptor": {
                "Columns": definition["columns"],
                "Location": location,
                "InputFormat": (
                    "org.apache.hadoop.hive.ql.io.parquet."
                    "MapredParquetInputFormat"
                ),
                "OutputFormat": (
                    "org.apache.hadoop.hive.ql.io.parquet."
                    "MapredParquetOutputFormat"
                ),
                "SerdeInfo": {
                    "SerializationLibrary": (
                        "org.apache.hadoop.hive.ql.io.parquet."
                        "serde.ParquetHiveSerDe"
                    )
                }
            }
        }

        try:
            self.client.get_table(
                DatabaseName=self.database,
                Name=name
            )

        except ClientError as error:
            if error.response["Error"]["Code"] != \
                    "EntityNotFoundException":
                raise

            self.client.create_table(
                DatabaseName=self.database,
                TableInput=table_input
            )
            return "CREATED"

        self.client.update_table(
            DatabaseName=self.database,
            TableInput=table_input
        )

        return "UPDATED"

    def get_table(self, name):
        return self.client.get_table(
            DatabaseName=self.database,
            Name=name
        )["Table"]


    def register_partition(self, table_name, values, location):
        """Register a curated Parquet partition."""

        allowed_prefix = (
            f"s3://{self.aws['bucket']}/curated/"
        )

        if not location.startswith(allowed_prefix):
            raise ValueError(
                "Partition must be inside curated zone"
            )

        table = self.get_table(table_name)
        partition_keys = table.get("PartitionKeys", [])

        if not partition_keys:
            raise ValueError("Table is not partitioned")

        if len(values) != len(partition_keys):
            raise ValueError("Incorrect partition value count")

        table_location = table["StorageDescriptor"]["Location"]

        if not location.startswith(
            table_location.rstrip("/") + "/"
        ):
            raise ValueError(
                "Partition must be inside table location"
            )

        descriptor = dict(table["StorageDescriptor"])
        descriptor["Location"] = location

        partition_input = {
            "Values": [str(value) for value in values],
            "StorageDescriptor": descriptor
        }

        try:
            self.client.create_partition(
                DatabaseName=self.database,
                TableName=table_name,
                PartitionInput=partition_input
            )
            return "CREATED"

        except ClientError as error:
            if error.response["Error"]["Code"] != (
                "AlreadyExistsException"
            ):
                raise

            self.client.update_partition(
                DatabaseName=self.database,
                TableName=table_name,
                PartitionValueList=partition_input["Values"],
                PartitionInput=partition_input
            )
            return "UPDATED"


if __name__ == "__main__":
    manager = GlueCatalogManager()
    database = manager.validate_database()
    tables = manager.list_tables()

    print("=" * 60)
    print("METROMART AWS GLUE CATALOG VALIDATION")
    print("=" * 60)
    print("Database:", database["Name"])
    print("Location:", database.get("LocationUri"))
    print("Registered tables:", len(tables))

    for table in tables:
        print(" -", table["Name"])

    print("Database connectivity: PASS")
    print("Table discovery: PASS")
    print("=" * 60)
