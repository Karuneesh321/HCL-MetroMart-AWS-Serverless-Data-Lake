"""Execute MetroMart analytics queries using AWS Athena."""

import json
import time
from pathlib import Path

import boto3
import pandas as pd


ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = ROOT / "config" / "analytics_config.json"


class AthenaQueryRunner:

    def __init__(self, config_path=CONFIG_PATH, client=None):
        with open(config_path, encoding="utf-8") as file:
            self.config = json.load(file)

        aws = self.config["aws"]
        self.aws = aws

        if client is None:
            session = boto3.Session(
                profile_name=aws["profile"],
                region_name=aws["region"]
            )
            client = session.client("athena")

        self.client = client

    def execute(self, query):
        response = self.client.start_query_execution(
            QueryString=query,
            QueryExecutionContext={
                "Database": self.aws["database"],
                "Catalog": self.aws["catalog"]
            },
            ResultConfiguration={
                "OutputLocation": self.aws["output_location"]
            },
            WorkGroup=self.aws["workgroup"]
        )

        query_id = response["QueryExecutionId"]
        settings = self.config["athena"]
        deadline = time.monotonic() + settings["timeout_seconds"]

        while True:
            execution = self.client.get_query_execution(
                QueryExecutionId=query_id
            )["QueryExecution"]

            status = execution["Status"]
            state = status["State"]

            if state == "SUCCEEDED":
                break

            if state in ("FAILED", "CANCELLED"):
                raise RuntimeError(
                    status.get("StateChangeReason", state)
                )

            if time.monotonic() >= deadline:
                self.client.stop_query_execution(
                    QueryExecutionId=query_id
                )
                raise TimeoutError("Athena query timed out")

            time.sleep(settings["poll_interval_seconds"])

        paginator = self.client.get_paginator(
            "get_query_results"
        )

        columns = []
        rows = []
        first_page = True

        for page in paginator.paginate(
            QueryExecutionId=query_id
        ):
            result = page["ResultSet"]

            if first_page:
                columns = [
                    column["Name"]
                    for column in result["ResultSetMetadata"]["ColumnInfo"]
                ]

            page_rows = result.get("Rows", [])

            if first_page:
                page_rows = page_rows[1:]
                first_page = False

            for row in page_rows:
                values = [
                    item.get("VarCharValue")
                    for item in row.get("Data", [])
                ]
                values += [None] * (len(columns) - len(values))
                rows.append(values)

        return {
            "query_id": query_id,
            "status": "SUCCEEDED",
            "statistics": execution.get("Statistics", {}),
            "data": pd.DataFrame(rows, columns=columns)
        }

    def execute_file(self, sql_path):
        query = Path(sql_path).read_text(encoding="utf-8")
        return self.execute(query)


if __name__ == "__main__":
    runner = AthenaQueryRunner()

    result = runner.execute("""
        SELECT
            'MetroMart Analytics' AS project,
            'SUCCESS' AS connection_status,
            current_timestamp AS execution_time
    """)

    print("=" * 60)
    print("METROMART ATHENA QUERY EXECUTION TEST")
    print("=" * 60)
    print(result["data"].to_string(index=False))
    print("Query ID:", result["query_id"])
    print("Status:", result["status"])
    print(
        "Bytes scanned:",
        result["statistics"].get("DataScannedInBytes", 0)
    )
    print("=" * 60)
