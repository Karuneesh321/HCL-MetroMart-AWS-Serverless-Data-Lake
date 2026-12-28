WITH latest_delivery AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY order_id
            ORDER BY event_timestamp DESC, event_id DESC
        ) AS row_num
    FROM metromart_catalog.delivery_events
),
order_summary AS (
    SELECT
        order_id,
        MIN(order_timestamp) AS order_timestamp
    FROM metromart_catalog.orders
    GROUP BY order_id
)
SELECT
    o.order_id,
    o.order_timestamp,
    COALESCE(
        d.delivery_status, 'NO_DELIVERY_EVENT'
    ) AS delivery_status,
    d.event_timestamp AS latest_delivery_event,
    d.location_id,
    DATE_DIFF(
        'hour',
        CAST(o.order_timestamp AS TIMESTAMP),
        COALESCE(
            CAST(d.event_timestamp AS TIMESTAMP),
            CAST(current_timestamp AS TIMESTAMP)
        )
    ) AS hours_since_order_at_latest_event,
    CASE
        WHEN UPPER(d.delivery_status) = 'DELIVERED'
        THEN 0
        ELSE DATE_DIFF(
            'hour',
            CAST(o.order_timestamp AS TIMESTAMP),
            CAST(current_timestamp AS TIMESTAMP)
        )
    END AS open_order_age_hours
FROM order_summary o
LEFT JOIN latest_delivery d
    ON o.order_id = d.order_id
    AND d.row_num = 1
ORDER BY open_order_age_hours DESC;
