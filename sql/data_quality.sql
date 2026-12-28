SELECT
    run_id,
    source_name,
    total_records,
    valid_records,
    rejected_records,
    ROUND(
        100.0 * valid_records /
        NULLIF(total_records, 0), 2
    ) AS quality_percentage,
    latest_event_timestamp,
    DATE_DIFF(
        'minute',
        CAST(latest_event_timestamp AS TIMESTAMP),
        CAST(current_timestamp AS TIMESTAMP)
    ) AS freshness_minutes
FROM metromart_catalog.data_quality
ORDER BY run_id DESC, source_name;
