from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

from src.catalog.glue_catalog_manager import GlueCatalogManager


@pytest.fixture
def catalog():
    client = MagicMock()
    manager = GlueCatalogManager(client=client)
    return manager, client


def definition(manager):
    return {
        "name": "test_orders",
        "location": f"s3://{manager.aws['bucket']}/curated/test_orders/",
        "columns": [
            {"Name": "order_id", "Type": "string"}
        ],
        "partition_keys": [
            {"Name": "order_date", "Type": "string"}
        ]
    }


def test_database_validation(catalog):
    manager, client = catalog

    client.get_database.return_value = {
        "Database": {"Name": manager.database}
    }

    assert manager.validate_database()["Name"] == manager.database


def test_paginated_table_discovery(catalog):
    manager, client = catalog

    client.get_paginator.return_value.paginate.return_value = [
        {"TableList": [{"Name": "orders"}]},
        {"TableList": [{"Name": "payments"}]}
    ]

    assert len(manager.list_tables()) == 2


def test_create_new_external_table(catalog):
    manager, client = catalog

    client.get_table.side_effect = ClientError(
        {"Error": {"Code": "EntityNotFoundException"}},
        "GetTable"
    )

    assert manager.register_table(definition(manager)) == "CREATED"

    args = client.create_table.call_args.kwargs
    assert args["TableInput"]["TableType"] == "EXTERNAL_TABLE"
    assert args["TableInput"]["Parameters"]["classification"] == "parquet"


def test_update_existing_table(catalog):
    manager, client = catalog

    client.get_table.return_value = {
        "Table": {"Name": "test_orders"}
    }

    assert manager.register_table(definition(manager)) == "UPDATED"
    client.update_table.assert_called_once()


def test_reject_raw_zone_table(catalog):
    manager, client = catalog

    data = definition(manager)
    data["location"] = f"s3://{manager.aws['bucket']}/raw/orders/"

    with pytest.raises(ValueError):
        manager.register_table(data)

    client.create_table.assert_not_called()


def test_create_partition(catalog):
    manager, client = catalog
    data = definition(manager)

    client.get_table.return_value = {
        "Table": {
            "PartitionKeys": data["partition_keys"],
            "StorageDescriptor": {
                "Location": data["location"],
                "Columns": data["columns"]
            }
        }
    }

    result = manager.register_partition(
        "test_orders",
        ["2026-12-28"],
        data["location"] + "order_date=2026-12-28/"
    )

    assert result == "CREATED"
    client.create_partition.assert_called_once()


def test_invalid_partition_value_count(catalog):
    manager, client = catalog
    data = definition(manager)

    client.get_table.return_value = {
        "Table": {
            "PartitionKeys": data["partition_keys"],
            "StorageDescriptor": {
                "Location": data["location"]
            }
        }
    }

    with pytest.raises(ValueError):
        manager.register_partition(
            "test_orders",
            [],
            data["location"] + "order_date=2026-12-28/"
        )

    client.create_partition.assert_not_called()


def test_partition_outside_table_location(catalog):
    manager, client = catalog
    data = definition(manager)

    client.get_table.return_value = {
        "Table": {
            "PartitionKeys": data["partition_keys"],
            "StorageDescriptor": {
                "Location": data["location"]
            }
        }
    }

    with pytest.raises(ValueError):
        manager.register_partition(
            "test_orders",
            ["2026-12-28"],
            f"s3://{manager.aws['bucket']}/curated/another_table/"
        )
