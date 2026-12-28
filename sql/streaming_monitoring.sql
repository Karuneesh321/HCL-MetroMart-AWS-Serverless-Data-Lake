-- MetroMart streaming operational analytics
-- Event history is separate from business KPI datasets.

SELECT
    COUNT(*) AS total_events,

    COUNT(DISTINCT NULLIF(TRIM(event_id), ''))
        AS unique_events,

    COUNT(NULLIF(TRIM(event_id), ''))
        - COUNT(DISTINCT NULLIF(TRIM(event_id), ''))
        AS duplicate_events,

    COUNT(CASE
        WHEN event_id IS NULL OR TRIM(event_id) = ''
        THEN 1
    END) AS missing_event_ids,

    COUNT(CASE
        WHEN event_timestamp IS NULL
          OR ingestion_time IS NULL
        THEN 1
    END) AS missing_timestamps,

    COUNT(CASE
        WHEN ingestion_time < event_timestamp
        THEN 1
    END) AS negative_latency_events,

    ROUND(AVG(
        CASE
            WHEN ingestion_time >= event_timestamp
            THEN date_diff(
                'millisecond',
                event_timestamp,
                ingestion_time
            ) / 1000.0
        END
    ), 2) AS avg_ingestion_latency_seconds,

    MAX(event_timestamp) AS latest_event_timestamp,

    MAX(ingestion_time) AS latest_ingestion_time,

    date_diff(
        'second',
        MAX(event_timestamp),
        CAST(current_timestamp AT TIME ZONE 'UTC' AS timestamp)
    ) AS event_freshness_seconds

FROM metromart_catalog.stream_events;
