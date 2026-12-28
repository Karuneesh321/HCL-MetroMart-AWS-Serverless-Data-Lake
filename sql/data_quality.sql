SELECT
    run_id,
    source AS source_name,
    input_count AS total_records,
    accepted_count AS valid_records,
    rejected_count AS rejected_records,
    duplicate_count AS duplicate_records,
    total_quarantined AS quarantined_records,
    ROUND(quality_score_percent, 2)
        AS quality_percentage,
    "timestamp" AS report_timestamp,
    DATE_DIFF(
        'minute',
        TRY(FROM_ISO8601_TIMESTAMP("timestamp")),
        current_timestamp
    ) AS freshness_minutes,
    reconciliation_difference,
    reconciliation_status
FROM metromart_catalog.data_quality
ORDER BY run_id DESC, source_name;
