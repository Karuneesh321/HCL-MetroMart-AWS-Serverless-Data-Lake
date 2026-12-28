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
