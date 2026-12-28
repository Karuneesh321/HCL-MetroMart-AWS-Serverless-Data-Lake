SELECT
    CAST(o.order_timestamp AS DATE) AS sales_date,
    o.channel,
    COALESCE(c.city, 'UNKNOWN') AS city,
    COUNT(DISTINCT o.order_id) AS total_orders,
    SUM(o.quantity) AS total_quantity,
    ROUND(SUM(o.net_amount), 2) AS total_net_sales
FROM metromart_catalog.orders o
LEFT JOIN metromart_catalog.customers c
    ON o.customer_id = c.customer_id
WHERE UPPER(o.order_status) NOT IN ('CANCELLED', 'RETURNED')
GROUP BY 1, 2, 3
ORDER BY 1 DESC, 6 DESC;
