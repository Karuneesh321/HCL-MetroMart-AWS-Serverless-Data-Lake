# MetroMart Athena Business Analytics

Contributor: Deekshith R

## Business Queries

| Query | Purpose |
|---|---|
| daily_sales.sql | Daily net sales by channel and city |
| top_products.sql | Top 10 products by revenue and quantity |
| payment_reconciliation.sql | Payment and order reconciliation |
| inventory_analysis.sql | Product and location inventory movements |
| delivery_analysis.sql | Delivery status and ageing |
| data_quality.sql | Source-level and run-level quality and freshness |

## Execution Platform

- AWS Athena
- AWS Glue Data Catalog
- Amazon S3 curated Parquet datasets
- Python Athena query execution engine

## Design Features

- Common Table Expressions
- Window functions
- Aggregations and joins
- Payment reconciliation classifications
- Null-safe calculations
- Deterministic product rankings

## Provisional Integration Assumptions

- Curated tables use the metromart_catalog database.
- Orders contain a calculated net_sales column.
- Successful payments use the SUCCESS status.
- Cancelled and returned orders are excluded from sales.
- Quality reports contain source and run-level metrics.
- Final column names and business rules require team confirmation.

## Validation Status

- SQL file presence: PASS
- Non-empty SQL files: PASS
- Final schema compatibility: PENDING
- Actual Athena business query execution: PENDING
- Business result verification: PENDING

## Evidence

docs/Execution_Evidence/Deekshith/19_Athena_SQL_Query_Implementation.png

## Confirmed Curated Schema Integration

The analytics implementation has been aligned with
the transformation team's confirmed data contract.

- Orders use net_amount DECIMAL(20,2).
- Dashboard output aliases remain unchanged.
- Orders partitioned by order_date.
- Payments partitioned by payment_date.
- Inventory and delivery partitioned by event_date.
- Customers are unpartitioned and exclude email.
- Quality JSON reports are converted to Snappy Parquet.
- Rejected and duplicate record counts are tracked separately.
- Current freshness calculation measures report freshness.
- Source-event freshness requires upstream watermark data.

Glue table definitions:
config/athena_table_definitions.json

Quality report conversion:
src/catalog/prepare_quality_parquet.py

Live registration and business query validation
remain pending delivery and inspection of the
actual curated Parquet datasets.
