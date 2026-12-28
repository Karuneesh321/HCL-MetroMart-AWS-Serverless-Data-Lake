"""Validate six live Athena business queries against integration data."""

import json
from decimal import Decimal
from pathlib import Path

from src.analytics.query_runner import AthenaQueryRunner


OUTPUT = Path("reports/analytics/integration_test")
OUTPUT.mkdir(parents=True, exist_ok=True)

runner = AthenaQueryRunner()


def total(df, column):
    return sum(
        (Decimal(str(value)) for value in df[column].dropna()),
        Decimal("0")
    )


def verify(df, name):
    if name == "daily_sales":
        return {
            "net_revenue": (total(df, "total_net_sales"), 2930),
            "quantity": (total(df, "total_quantity"), 11)
        }

    if name == "top_products":
        return {
            "net_revenue": (total(df, "total_net_sales"), 2930),
            "quantity": (total(df, "total_quantity"), 11)
        }

    if name == "payment_reconciliation":
        counts = df["reconciliation_status"].value_counts()
        return {
            "matched": (int(counts.get("MATCHED", 0)), 2),
            "unpaid": (int(counts.get("UNPAID_ORDER", 0)), 2),
            "total_rows": (len(df), 4)
        }

    if name == "inventory_analysis":
        return {
            "stock_in": (total(df, "stock_in"), 110),
            "stock_out": (total(df, "stock_out"), 5),
            "net_movement": (total(df, "net_stock_movement"), 105)
        }

    if name == "delivery_analysis":
        return {
            "orders": (df["order_id"].nunique(), 4),
            "missing_delivery": (
                int(df["delivery_status"].eq("NO_DELIVERY_EVENT").sum()),
                2
            )
        }

    if name == "data_quality":
        return {
            "input": (total(df, "total_records"), 34),
            "accepted": (total(df, "valid_records"), 16),
            "rejected": (total(df, "rejected_records"), 13),
            "duplicates": (total(df, "duplicate_records"), 5),
            "quarantined": (total(df, "quarantined_records"), 18)
        }

    raise ValueError("Unknown query")


queries = [
    "daily_sales",
    "top_products",
    "payment_reconciliation",
    "inventory_analysis",
    "delivery_analysis",
    "data_quality"
]

report = []

print("=" * 70)
print("METROMART LIVE AWS ATHENA BUSINESS VALIDATION")
print("Dataset: Synthetic integration test data")
print("=" * 70)

for name in queries:
    print(f"\nExecuting: {name}")

    entry = {
        "query": name,
        "execution_mode": "AWS",
        "dataset": "synthetic_integration",
        "status": "FAIL"
    }

    try:
        result = runner.execute_file(Path("sql") / f"{name}.sql")
        df = result["data"]
        checks = verify(df, name)

        validation = [
            {
                "metric": metric,
                "actual": str(actual),
                "expected": str(expected),
                "passed": actual == expected
            }
            for metric, (actual, expected) in checks.items()
        ]

        passed = all(check["passed"] for check in validation)

        entry.update({
            "status": "PASS" if passed else "FAIL",
            "query_id": result["query_id"],
            "rows": len(df),
            "statistics": result["statistics"],
            "validation": validation
        })

        df.to_csv(OUTPUT / f"{name}.csv", index=False)

        for check in validation:
            print(
                f"{check['metric']}: {check['actual']} "
                f"(expected {check['expected']}) "
                f"{'PASS' if check['passed'] else 'FAIL'}"
            )

    except Exception as error:
        entry["error"] = str(error)
        print("ERROR:", error)

    report.append(entry)
    print("Query validation:", entry["status"])

(OUTPUT / "live_athena_validation.json").write_text(
    json.dumps(report, indent=2, default=str)
)

passed_queries = sum(
    entry["status"] == "PASS" for entry in report
)

print("\n" + "=" * 70)
print(f"LIVE QUERY VALIDATION: {passed_queries}/6 PASS")
print("Reports saved:", OUTPUT)
print("=" * 70)

if passed_queries != len(queries):
    raise SystemExit(1)
