WITH product_summary AS (
    SELECT
        product_id,
        SUM(quantity) AS total_quantity,
        ROUND(SUM(net_amount), 2) AS total_net_sales
    FROM metromart_catalog.orders
    WHERE UPPER(order_status) NOT IN ('CANCELLED', 'RETURNED')
    GROUP BY product_id
),
ranked AS (
    SELECT *,
        ROW_NUMBER() OVER (
            ORDER BY total_net_sales DESC, product_id
        ) AS revenue_rank,
        ROW_NUMBER() OVER (
            ORDER BY total_quantity DESC, product_id
        ) AS quantity_rank
    FROM product_summary
)
SELECT *
FROM ranked
WHERE revenue_rank <= 10
   OR quantity_rank <= 10
ORDER BY revenue_rank;
