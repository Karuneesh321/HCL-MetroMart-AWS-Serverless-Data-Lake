SELECT
    product_id,
    location_id,
    COUNT(*) AS total_events,
    SUM(
        CASE WHEN stock_change > 0
        THEN stock_change ELSE 0 END
    ) AS stock_in,
    SUM(
        CASE WHEN stock_change < 0
        THEN ABS(stock_change) ELSE 0 END
    ) AS stock_out,
    SUM(stock_change) AS net_stock_movement,
    MAX(event_timestamp) AS latest_event
FROM metromart_catalog.inventory_events
GROUP BY product_id, location_id
ORDER BY product_id, location_id;
