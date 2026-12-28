"""Discover S3 curated datasets and register Glue tables."""

import argparse
import json
from datetime import date
from pathlib import Path

import boto3

from src.catalog.glue_catalog_manager import GlueCatalogManager


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--apply",
        action="store_true",
        help="Apply table and partition registration"
    )

    parser.add_argument(
        "--definitions",
        default="config/athena_table_definitions.json"
    )

    parser.add_argument(
        "--plan-name",
        default="glue_registration_plan.json"
    )

    args = parser.parse_args()

    if Path(args.plan_name).name != args.plan_name:
        parser.error("--plan-name must be a filename")


    config = json.loads(
        Path("config/analytics_config.json").read_text()
    )["aws"]

    definitions = json.loads(
        Path(args.definitions).read_text()
    )

    session = boto3.Session(
        profile_name=config["profile"],
        region_name=config["region"]
    )

    identity = session.client("sts").get_caller_identity()

    if identity["Arn"].endswith(":root"):
        raise RuntimeError("Root authentication is prohibited")

    s3 = session.client("s3")
    manager = GlueCatalogManager(
        client=session.client("glue")
    )

    plans = []

    print("=" * 65)
    print("METROMART GLUE CATALOG REGISTRATION")
    print("Mode:", "APPLY" if args.apply else "DRY RUN")
    print("=" * 65)

    for definition in definitions:
        name = definition["name"]
        prefix = f"curated/{name}/"

        paginator = s3.get_paginator("list_objects_v2")

        objects = [
            obj["Key"]
            for page in paginator.paginate(
                Bucket=config["bucket"],
                Prefix=prefix
            )
            for obj in page.get("Contents", [])
            if obj["Key"].endswith(".parquet")
            and obj["Size"] > 0
        ]

        partitions = set()
        keys = definition.get("partition_keys", [])

        if keys:
            partition_name = keys[0]["Name"]

            for obj in objects:
                relative = obj.removeprefix(prefix)
                components = relative.split("/")

                if len(components) != 2:
                    raise ValueError(
                        f"Unexpected partition path: {obj}"
                    )

                folder = components[0]
                expected = f"{partition_name}="

                if not folder.startswith(expected):
                    raise ValueError(
                        f"Invalid partition: {obj}"
                    )

                value = folder.removeprefix(expected)
                date.fromisoformat(value)

                partitions.add((value, folder))

        plans.append({
            "table": name,
            "definition": definition,
            "parquet_files": len(objects),
            "partitions": sorted(partitions),
            "status": "READY" if objects else "WAITING"
        })

        print(
            f"{name}: {len(objects)} Parquet files, "
            f"{len(partitions)} partitions"
        )

    report_path = Path(
        ('reports/testing/' + args.plan_name)
    )

    report_path.parent.mkdir(parents=True, exist_ok=True)

    report_path.write_text(
        json.dumps(plans, indent=2)
    )

    missing = [
        plan["table"]
        for plan in plans
        if plan["status"] == "WAITING"
    ]

    if missing:
        print("\nAwaiting datasets:", ", ".join(missing))

        if args.apply:
            raise RuntimeError(
                "Registration stopped: datasets are missing"
            )

        print("No AWS resources modified.")
        return

    if not args.apply:
        print("\nAll datasets ready for registration.")
        print("No AWS resources modified.")
        return

    for plan in plans:
        definition = plan["definition"]

        status = manager.register_table(definition)

        print(plan["table"], status)

        for value, folder in plan["partitions"]:
            location = (
                definition["location"].rstrip("/")
                + "/" + folder + "/"
            )

            status = manager.register_partition(
                plan["table"],
                [value],
                location
            )

            print("  Partition:", value, status)

        manager.get_table(plan["table"])

    print("\nRegistered tables:", len(plans))
    print("Catalog table read-back completed")


if __name__ == "__main__":
    main()
