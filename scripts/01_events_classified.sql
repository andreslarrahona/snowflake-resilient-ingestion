CREATE OR REPLACE VIEW events_classified AS
WITH parsed_data AS (
    SELECT 
        data,
        MD5(data::string) AS payload_hash, -- Idempotency key
        
        -- Pre-casting: evaluated once per record
        data:id::INT AS event_id,
        data:product_id::INT AS product_id,
        TRY_CAST(data:price::string AS NUMBER(10,2)) AS price_num,
        TRY_CAST(data:quantity::string AS INT) AS quantity_int,
        TRY_TO_TIMESTAMP(data:timestamp::string) AS ts,
        COALESCE(data:user:email::string, data:email::string) AS user_email,
        COALESCE(data:user:id::INT, data:userId::INT) AS user_id,
        
        -- Explicit keys existence check (to differentiate missing key vs. null value)
        data:price IS NULL AS price_key_missing,
        data:timestamp IS NULL AS timestamp_key_missing
    FROM raw_events
),
validations AS (
    SELECT 
        *,
        -- Fatal errors: The record will be REJECTED completely.
        ARRAY_CONSTRUCT_COMPACT(
            IFF(event_id IS NULL, OBJECT_CONSTRUCT('field', 'id', 'type', 'missing_or_invalid', 'raw', data:id), NULL),
            IFF(product_id IS NULL, OBJECT_CONSTRUCT('field', 'product_id', 'type', 'missing_or_invalid', 'raw', data:product_id), NULL),
            IFF(price_key_missing, OBJECT_CONSTRUCT('field', 'price', 'type', 'missing_key', 'raw', NULL), NULL),
            IFF(timestamp_key_missing, OBJECT_CONSTRUCT('field', 'timestamp', 'type', 'missing_key', 'raw', NULL), NULL)
        ) AS fatal_errors,
        
        -- Partial errors: The record will be PROCESSED but with degraded data quality.
        ARRAY_CONSTRUCT_COMPACT(
            IFF(NOT price_key_missing AND price_num IS NULL, OBJECT_CONSTRUCT('field', 'price', 'type', 'invalid_structure', 'raw', data:price), NULL),
            IFF(price_num < 0, OBJECT_CONSTRUCT('field', 'price', 'type', 'out_of_range', 'raw', data:price), NULL),
            IFF(NOT timestamp_key_missing AND ts IS NULL, OBJECT_CONSTRUCT('field', 'timestamp', 'type', 'format_error', 'raw', data:timestamp), NULL),
            IFF(data:quantity IS NOT NULL AND quantity_int IS NULL, OBJECT_CONSTRUCT('field', 'quantity', 'type', 'type_mismatch', 'raw', data:quantity), NULL),
            IFF(quantity_int <= 0, OBJECT_CONSTRUCT('field', 'quantity', 'type', 'out_of_range', 'raw', data:quantity), NULL),
            IFF(user_id IS NULL AND user_email IS NULL, OBJECT_CONSTRUCT('field', 'user_info', 'type', 'missing', 'raw', NULL), NULL)
        ) AS partial_errors
    FROM parsed_data
)
SELECT 
    -- Exposing raw JSON and casted columns
    data, 
    payload_hash, 
    event_id, 
    product_id, 
    price_num, 
    quantity_int, 
    ts, 
    user_email,
    user_id,
    
    CASE 
        WHEN ARRAY_SIZE(fatal_errors) > 0 THEN 'INVALID'
        WHEN ARRAY_SIZE(partial_errors) > 0 THEN 'PARTIAL'
        ELSE 'VALID'
    END AS quality_flag,
    
    IFF(
        ARRAY_SIZE(ARRAY_CAT(fatal_errors, partial_errors)) > 0, 
        ARRAY_CAT(fatal_errors, partial_errors), 
        NULL
    ) AS failure_details
FROM validations;