
import csv
from pathlib import Path

FIXTURE_DIR = Path("tests/fixtures")
FIXTURE_DIR.mkdir(parents=True, exist_ok=True)


def write_csv(filename, headers, rows):

    path = FIXTURE_DIR / filename

    with open(path, "w", newline="", encoding="utf-8") as file:

        writer = csv.writer(file)
        writer.writerow(headers)
        writer.writerows(rows)

    print(f"Created {path}: {len(rows)} records")


# 1. Payments
write_csv(
    "payments_batch.csv",
    [
        "payment_id", "order_id", "payment_timestamp",
        "payment_amount", "payment_status", "payment_method"
    ],
    [
        ["PAY001", "ORD001", "2026-12-28 10:00:00", 950, "SUCCESS", "UPI"],
        ["PAY002", "ORD002", "2026-12-28 11:00:00", 580, "SUCCESS", "CARD"],
        ["PAY003", "ORD003", "2026-12-28 12:00:00", 900, "PENDING", "UPI"],
        ["PAY001", "ORD001", "2026-12-28 10:00:00", 950, "SUCCESS", "UPI"],
        ["PAY004", "ORD004", "2026-12-28 13:00:00", -500, "SUCCESS", "CARD"],
        ["PAY005", "", "2026-12-28 14:00:00", 300, "SUCCESS", "UPI"]
    ]
)


# 2. Inventory events
write_csv(
    "inventory_events.csv",
    [
        "event_id", "product_id", "event_timestamp",
        "location_id", "stock_change", "event_type"
    ],
    [
        ["INV001", "P001", "2026-12-28 09:00:00", "LOC001", 100, "RESTOCK"],
        ["INV002", "P002", "2026-12-28 10:00:00", "LOC001", -5, "SALE"],
        ["INV003", "P003", "2026-12-28 11:00:00", "LOC002", 10, "RETURN"],
        ["INV001", "P001", "2026-12-28 09:00:00", "LOC001", 100, "RESTOCK"],
        ["INV004", "P004", "invalid-date", "LOC001", 20, "RESTOCK"],
        ["INV005", "P005", "2026-12-28 12:00:00", "LOC002", "abc", "SALE"]
    ]
)


# 3. Delivery events
write_csv(
    "delivery_events.csv",
    [
        "event_id", "order_id", "event_timestamp",
        "delivery_status", "location_id"
    ],
    [
        ["DEL001", "ORD001", "2026-12-28 10:00:00", "SHIPPED", "LOC001"],
        ["DEL002", "ORD001", "2026-12-28 12:00:00", "DELIVERED", "LOC002"],
        ["DEL003", "ORD002", "2026-12-28 13:00:00", "IN_TRANSIT", "LOC001"],
        ["DEL001", "ORD001", "2026-12-28 10:00:00", "SHIPPED", "LOC001"],
        ["DEL004", "ORD003", "2026-12-28 14:00:00", "UNKNOWN", "LOC002"],
        ["DEL005", "", "2026-12-28 15:00:00", "PENDING", "LOC001"]
    ]
)


# 4. Customer master
write_csv(
    "customer_master.csv",
    [
        "customer_id", "city",
        "customer_segment", "email"
    ],
    [
        ["C001", "Bengaluru", "Premium", "c001@example.com"],
        ["C002", "Mysuru", "Regular", "c002@example.com"],
        ["C003", "Chennai", "Premium", "c003@example.com"],
        ["C001", "Bengaluru", "Premium", "c001@example.com"],
        ["", "Mumbai", "Regular", "c004@example.com"],
        ["C005", "", "Regular", "c005@example.com"]
    ]
)

print("\nAll additional test datasets generated successfully.")
