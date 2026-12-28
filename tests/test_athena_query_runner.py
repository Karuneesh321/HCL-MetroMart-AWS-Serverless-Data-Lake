from unittest.mock import MagicMock
import pytest

from src.analytics.query_runner import AthenaQueryRunner


def test_successful_query_and_pagination():
    client = MagicMock()

    client.start_query_execution.return_value = {
        "QueryExecutionId": "test-query-001"
    }

    client.get_query_execution.return_value = {
        "QueryExecution": {
            "Status": {"State": "SUCCEEDED"},
            "Statistics": {"DataScannedInBytes": 100}
        }
    }

    client.get_paginator.return_value.paginate.return_value = [
        {
            "ResultSet": {
                "ResultSetMetadata": {
                    "ColumnInfo": [{"Name": "product_id"}]
                },
                "Rows": [
                    {"Data": [{"VarCharValue": "product_id"}]},
                    {"Data": [{"VarCharValue": "P001"}]}
                ]
            }
        },
        {
            "ResultSet": {
                "Rows": [
                    {"Data": [{"VarCharValue": "P002"}]},
                    {"Data": [{}]}
                ]
            }
        }
    ]

    runner = AthenaQueryRunner(client=client)
    result = runner.execute("SELECT product_id FROM orders")

    assert result["status"] == "SUCCEEDED"
    assert result["query_id"] == "test-query-001"
    assert len(result["data"]) == 3
    values = result["data"]["product_id"]
    assert values.iloc[:2].tolist() == ["P001", "P002"]
    assert values.isna().tolist() == [False, False, True]
    assert result["statistics"]["DataScannedInBytes"] == 100


@pytest.mark.parametrize("state", ["FAILED", "CANCELLED"])
def test_unsuccessful_query(state):
    client = MagicMock()

    client.start_query_execution.return_value = {
        "QueryExecutionId": "failed-query"
    }

    client.get_query_execution.return_value = {
        "QueryExecution": {
            "Status": {
                "State": state,
                "StateChangeReason": "Test failure"
            }
        }
    }

    runner = AthenaQueryRunner(client=client)

    with pytest.raises(RuntimeError, match="Test failure"):
        runner.execute("SELECT 1")


def test_query_timeout_and_cancellation():
    client = MagicMock()

    client.start_query_execution.return_value = {
        "QueryExecutionId": "timeout-query"
    }

    client.get_query_execution.return_value = {
        "QueryExecution": {
            "Status": {"State": "RUNNING"}
        }
    }

    runner = AthenaQueryRunner(client=client)
    runner.config["athena"]["timeout_seconds"] = 0

    with pytest.raises(TimeoutError):
        runner.execute("SELECT 1")

    client.stop_query_execution.assert_called_once_with(
        QueryExecutionId="timeout-query"
    )


def test_sql_file_execution(tmp_path):
    sql_file = tmp_path / "test.sql"
    sql_file.write_text("SELECT 1 AS result")

    runner = AthenaQueryRunner(client=MagicMock())
    runner.execute = MagicMock(return_value={"status": "SUCCEEDED"})

    result = runner.execute_file(sql_file)

    runner.execute.assert_called_once_with("SELECT 1 AS result")
    assert result["status"] == "SUCCEEDED"
