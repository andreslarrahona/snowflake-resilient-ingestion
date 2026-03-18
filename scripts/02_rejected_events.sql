-- Creates a table to store rejected events that fail quality validation
CREATE OR REPLACE TABLE rejected_events (
    payload VARIANT,
    quality_flag VARCHAR(10),
    failure_details VARIANT,
    ingested_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Inserts invalid events from the classified events table for further investigation and auditing
INSERT INTO rejected_events (payload, quality_flag, failure_details)
SELECT data, quality_flag, failure_details
FROM events_classified
WHERE quality_flag = 'INVALID';