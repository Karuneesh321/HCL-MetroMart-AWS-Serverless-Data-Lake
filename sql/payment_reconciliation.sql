WITH order_summary AS (
    SELECT
        order_id,
        SUM(net_amount) AS expected_amount
    FROM metromart_catalog.orders
    WHERE UPPER(order_status) NOT IN ('CANCELLED', 'RETURNED')
    GROUP BY order_id
),
payment_summary AS (
    SELECT
        order_id,
        SUM(
            CASE
                WHEN UPPER(payment_status) = 'SUCCESS'
                THEN payment_amount
                ELSE 0
            END
        ) AS paid_amount,
        COUNT(*) AS payment_count
    FROM metromart_catalog.payments
    GROUP BY order_id
),
reconciliation AS (
    SELECT
        COALESCE(o.order_id, p.order_id) AS order_id,
        COALESCE(o.expected_amount, 0) AS expected_amount,
        COALESCE(p.paid_amount, 0) AS paid_amount,
        ROUND(
            COALESCE(o.expected_amount, 0) -
            COALESCE(p.paid_amount, 0), 2
        ) AS amount_difference,
        CASE
            WHEN o.order_id IS NULL THEN 'UNMATCHED_PAYMENT'
            WHEN p.order_id IS NULL THEN 'UNPAID_ORDER'
            WHEN p.paid_amount = 0
                 AND o.expected_amount > 0 THEN 'UNPAID_ORDER'
            WHEN ABS(o.expected_amount - p.paid_amount) > 0.01
                THEN 'AMOUNT_MISMATCH'
            ELSE 'MATCHED'
        END AS reconciliation_status
    FROM order_summary o
    FULL OUTER JOIN payment_summary p
        ON o.order_id = p.order_id
)
SELECT *
FROM reconciliation
ORDER BY reconciliation_status, order_id;
