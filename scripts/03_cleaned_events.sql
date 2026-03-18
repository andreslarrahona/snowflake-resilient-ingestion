CREATE OR REPLACE TABLE cleaned_events AS
SELECT 
    event_id,
    product_id,
    
    -- Controlled degradation: If negative, set to NULL. If valid, pass through.
    CASE 
        WHEN price_num < 0 THEN NULL 
        ELSE price_num 
    END AS price,
    
    -- Explicit semantic separation
    CASE
        WHEN data:quantity IS NULL THEN 1          -- Missing value -> Assume operational default
        WHEN quantity_int <= 0 THEN NULL           -- Present but invalid -> Nullify to prevent bias
        ELSE quantity_int                          -- Valid -> Pass through
    END AS quantity,
    
    user_email,
    user_id,
    ts AS event_timestamp,
    
    quality_flag,
    CURRENT_TIMESTAMP() AS ingested_at
FROM events_classified
WHERE quality_flag IN ('VALID', 'PARTIAL');