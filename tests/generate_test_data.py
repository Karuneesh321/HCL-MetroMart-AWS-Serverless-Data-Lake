
import csv
from pathlib import Path

output_path = Path("tests/fixtures/orders_batch.csv")
output_path.parent.mkdir(parents=True, exist_ok=True)

columns = [
    "order_id",
    "customer_id",
    "product_id",
    "channel",
    "order_timestamp",
    "quantity",
    "unit_price",
    "discount",
    "order_status"
]

records = [
    ["ORD001", "C001", "P001", "online", "2026-12-28 10:00:00", 2, 500, 50, "completed"],
    ["ORD002", "C002", "P002", "store", "2026-12-28 11:00:00", 3, 200, 20, "completed"],
    ["ORD003", "C003", "P003", "mobile", "2026-12-28 12:00:00", 1, 1000, 100, "pending"],
    ["ORD004", "C004", "P004", "online", "2026-12-28 13:00:00", 5, 100, 0, "completed"],

    # Duplicate record
    ["ORD001", "C001", "P001", "online", "2026-12-28 10:00:00", 2, 500, 50, "completed"],

    # Missing ID
    ["", "C005", "P005", "store", "2026-12-28 14:00:00", 2, 300, 10, "completed"],

    # Negative quantity
    ["ORD006", "C006", "P006", "online", "2026-12-28 15:00:00", -2, 500, 0, "completed"],

    # Invalid timestamp
    ["ORD007", "C007", "P007", "mobile", "invalid-date", 2, 400, 20, "completed"],

    # Negative price
    ["ORD008", "C008", "P008", "store", "2026-12-28 16:00:00", 1, -500, 0, "completed"],

    # Invalid status
    ["ORD009", "C009", "P009", "online", "2026-12-28 17:00:00", 2, 200, 0, "unknown"]
]

with open(output_path, "w", newline="", encoding="utf-8") as file:
    writer = csv.writer(file)
    writer.writerow(columns)
    writer.writerows(records)

print("Test dataset generated successfully.")
print(f"Total records: {len(records)}")
print(f"File location: {output_path}")
