
import pytest
import pyarrow.parquet as pq

from decimal import Decimal
from pathlib import Path

from src.transformation.pipeline import run_all_datasets


OUTPUT_DIR = Path("tests/pytest_output")


@pytest.fixture(scope="module")
def reports():

    return run_all_datasets(
        input_dir="tests/fixtures",
        output_root=str(OUTPUT_DIR)
    )


# 1. Verify all five datasets are processed
def test_all_datasets(reports):

    assert len(reports) == 5


# 2. Verify total input records
def test_total_input(reports):

    assert sum(
        r["input_count"] for r in reports.values()
    ) == 34


# 3. Verify total accepted records
def test_total_accepted(reports):

    assert sum(
        r["accepted_count"] for r in reports.values()
    ) == 16


# 4. Verify total rejected records
def test_total_rejected(reports):

    assert sum(
        r["rejected_count"] for r in reports.values()
    ) == 13


# 5. Verify duplicate records
def test_total_duplicates(reports):

    assert sum(
        r["duplicate_count"] for r in reports.values()
    ) == 5


# 6. Verify quarantine count
def test_total_quarantined(reports):

    assert sum(
        r["total_quarantined"] for r in reports.values()
    ) == 18


# 7. Verify reconciliation status
def test_reconciliation(reports):

    for report in reports.values():

        assert report["reconciliation_status"] == "PASSED"
        assert report["reconciliation_difference"] == 0


# 8. Verify orders accepted count
def test_orders_accepted(reports):

    assert reports["orders"]["accepted_count"] == 4


# 9. Verify payments accepted count
def test_payments_accepted(reports):

    assert reports["payments"]["accepted_count"] == 3


# 10. Verify inventory accepted count
def test_inventory_accepted(reports):

    assert reports["inventory_events"]["accepted_count"] == 3


# 11. Verify delivery accepted count
def test_delivery_accepted(reports):

    assert reports["delivery_events"]["accepted_count"] == 3


# 12. Verify customers accepted count
def test_customers_accepted(reports):

    assert reports["customers"]["accepted_count"] == 3


# 13. Verify orders quality score
def test_orders_quality_score(reports):

    assert reports["orders"]["quality_score_percent"] == 40.0


# 14. Verify revenue calculation
def test_net_revenue(reports):

    table = pq.read_table(
        OUTPUT_DIR / "curated" / "orders"
    )

    assert sum(
        table["net_amount"].to_pylist()
    ) == Decimal("2930.00")


# 15. Verify unique order IDs
def test_unique_orders(reports):

    table = pq.read_table(
        OUTPUT_DIR / "curated" / "orders"
    )

    ids = table["order_id"].to_pylist()

    assert len(ids) == len(set(ids))


# 16. Verify customer privacy
def test_customer_privacy(reports):

    table = pq.read_table(
        OUTPUT_DIR / "curated" / "customers"
    )

    assert "email" not in table.column_names

    assert set(table.column_names) == {
        "customer_id",
        "city",
        "customer_segment"
    }


# 17. Verify negative inventory changes are retained
def test_inventory_stock_change(reports):

    table = pq.read_table(
        OUTPUT_DIR / "curated" / "inventory_events"
    )

    assert -5 in table["stock_change"].to_pylist()


# 18. Verify partitioned output
def test_partitioned_output(reports):

    partitions = {
        "orders": "order_date",
        "payments": "payment_date",
        "inventory_events": "event_date",
        "delivery_events": "event_date"
    }

    for dataset, column in partitions.items():

        path = OUTPUT_DIR / "curated" / dataset

        assert any(
            folder.is_dir()
            and folder.name.startswith(f"{column}=")
            for folder in path.iterdir()
        )


# 19. Verify quarantine files and rejection reasons
def test_quarantine_output(reports):

    for source, report in reports.items():

        path = (
            OUTPUT_DIR
            / "quarantine"
            / source
            / report["run_id"]
        )

        table = pq.read_table(path)

        assert table.num_rows == report["total_quarantined"]
        assert "rejection_reason" in table.column_names

        assert all(
            reason
            for reason in table["rejection_reason"].to_pylist()
        )


# 20. Verify quality report generation
def test_quality_reports(reports):

    for source, report in reports.items():

        path = Path(
            f"reports/data_quality/"
            f"{source}_{report['run_id']}.json"
        )

        assert path.exists()
