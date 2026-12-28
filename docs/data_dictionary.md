# MetroMart Data Dictionary

The source schemas below are the required fields checked by `src/transformation/schema_validation.py`. Dataset transformations may add derived columns. Unexpected source columns are warned about and removed by schema validation; missing required fields fail validation. Refer to the pipeline configuration for business keys and partition columns.

## Batch sources

| Dataset | Required source fields | Curated business key | Partition |
| --- | --- | --- | --- |
| `orders` | `order_id`, `customer_id`, `product_id`, `channel`, `order_timestamp`, `quantity`, `unit_price`, `discount`, `order_status` | `order_id` | `order_date` |
| `payments` | `payment_id`, `order_id`, `payment_timestamp`, `payment_amount`, `payment_status`, `payment_method` | `payment_id` | `payment_date` |
| `inventory_events` | `event_id`, `product_id`, `event_timestamp`, `location_id`, `stock_change`, `event_type` | `event_id` | `event_date` |
| `delivery_events` | `event_id`, `order_id`, `event_timestamp`, `delivery_status`, `location_id` | `event_id` | `event_date` |
| `customers` | `customer_id`, `city`, `customer_segment`, `email` | `customer_id` | None |

The order transform derives `gross_amount`, `net_amount`, `order_date`, `year`, `month`, and `day`. Payments derive `payment_date`. Inventory and delivery records derive `event_date`. The customer curated transform retains `customer_id`, `city`, and `customer_segment`, and omits `email`.

## Streaming events

The stream input accepts `event_id`, `event_type`, `event_time` and/or the legacy `event_timestamp`, `ingestion_time`, `order_id`, `source`, and `payload_json`, plus internal validation fields. Event timestamps must carry a timezone. When both event-time names are supplied, they must represent the same instant.

The approved curated streaming output fields are:

| Field | Meaning |
| --- | --- |
| `event_id` | Stable event business key |
| `event_type` | Event category |
| `event_timestamp` | Original event time |
| `ingestion_time` | Time the event was first received |
| `order_id` | Related order identifier when supplied |
| `source` | Event source metadata |
| `payload_json` | Event payload in JSON form |
| `event_date` | Date derived from `event_timestamp` |

## Quality report fields

Each JSON quality report records `run_id`, `source`, `timestamp`, input/accepted/rejected/duplicate counts, total quarantined records, quality and rejection percentages, reconciliation difference/status, and a rejection breakdown. `total_quarantined` is rejected rows plus duplicate rows. A report is reconciled when input count equals accepted plus rejected plus duplicate count.

These definitions document the local pipeline contracts; they do not declare Glue/Athena schemas or change catalog definitions.
