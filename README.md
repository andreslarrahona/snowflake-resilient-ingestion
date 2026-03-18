# Data Resiliency in Snowflake: Handling Untrusted JSON

This project explores how Snowflake handles unreliable JSON using only its native capabilities. I worked with a dataset that intentionally breaks common assumptions: inconsistent types, missing identifiers, multiple timestamp formats, and field structures that change between records. The goal was to understand how far core Snowflake features can be pushed before needing external processing layers. The underlying question is how much you can defer schema enforcement without losing control over quality, traceability, and access.

---

### 1. The Problem: Event Ingestion

In modern architectures, telemetry or e-commerce events often arrive in semi-structured formats with mutable schemas. Rigid ingestion pipelines usually face a tradeoff when dealing with untrusted JSON: either a single malformed record aborts the entire batch load, or anomalous records are silently discarded to keep the pipeline running, which destroys data lineage and auditability.

**The Source Data (`events.json`):**
A synthetic dataset of e-commerce events with intentional anomalies: missing IDs, `price` arriving as strings or `"NaN"`, changing date formats, and fluctuating nested structures (`user.id` vs `userId`).

```json
{"id":1,"price":42.5,"timestamp":"2024-03-15T10:30Z","user":{"id":101,"email":"u101@ex.com"},"product_id":15,"quantity":1}
{"id":9,"price":"5.0","timestamp":"not-a-date","user":{"id":108,"email":"u108@ex.com"},"product_id":199,"quantity":4}
{"timestamp":1700000000,"user":{"id":115},"product_id":1,"quantity":1}
```

---

### 2. Implementation

To process this dataset without external orchestrators or Python scripts, the pipeline relies entirely on Snowflake's `VARIANT` capabilities and array functions.

```mermaid
flowchart TB
    A["events.json"] -.->B[("Internal Stage")]

    subgraph Snowflake Architecture
        B -->|COPY INTO| C["raw_events<br>(VARIANT)"]
        C --> D["events_classified<br>(VIEW)"]:::viewNode
        
        D -->|INVALID| E[("rejected_events<br>(TABLE)")]
        D -->|VALID / PARTIAL| F[("cleaned_events<br>(TABLE)")]
        
        F -->G["masked_cleaned_events<br>(SECURE VIEW)"]:::viewNode
    end

    G -->|Role: data_analyst| H["BI / Analytics<br>(Masked)"]
    G -->|Role: raw_admin| I["Admin Auditing<br>(Unmasked)"]
    classDef viewNode stroke:#8f8f8f,stroke-width:2px,stroke-dasharray: 5 5

```


#### A. Raw Ingestion

The file loads into a single `VARIANT` column with no schema enforced at this stage. By explicitly using `ON_ERROR = 'CONTINUE'` in the `COPY INTO` statement, syntax-level JSON errors do not block the load of valid records. Logical validation is deferred to the compute layer.

```sql
COPY INTO raw_events
FROM @my_internal_stage/events.json
FILE_FORMAT = (TYPE = 'JSON')
ON_ERROR = 'CONTINUE';
```

#### B. Quality Classification


A record can fail in more than one way simultaneously: missing identifier, unparseable price, and invalid timestamp at the same time. A standard `CASE WHEN` stops at the first true condition, which means the quarantine table only captures the first failure per record. That makes the quarantine table less useful for debugging. The validation logic in [01_events_classified.sql](https://github.com/andreslarrahona/snowflake-resilient-ingestion/blob/main/scripts/01_events_classified.sql) uses ARRAY_CONSTRUCT_COMPACT instead, which evaluates every rule and aggregates all failures into a single structured object per record.

Records classified as `INVALID` (e.g., missing primary keys) are routed to the [02_rejected_events.sql](https://github.com/andreslarrahona/snowflake-resilient-ingestion/blob/main/scripts/02_rejected_events.sql) quarantine table. By preserving the original payload alongside structured failure reasons, the pipeline provides full context for downstream debugging or automated remediation, rather than just flagging a generic load error.

#### C. Type Coercion

Records classified as `PARTIAL` (e.g., valid ID, but unparseable `price`) are not discarded. Discarding them entirely would undercount user interactions and volume metrics. Instead, unparseable prices are coerced to `NULL` to protect downstream financial averages, while missing quantities are defaulted to operational baselines. 

>FROM [03_cleaned_events.sql](https://github.com/andreslarrahona/snowflake-resilient-ingestion/blob/main/scripts/03_cleaned_events.sql)
```sql
SELECT
    -- ...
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
    -- ...
```

#### D. Access Control

The `user_email` field is sensitive. While Snowflake offers native Masking Policies, they require Enterprise licensing. Given Standard Edition constraints, access control is enforced via a `SECURE VIEW`. The `SECURE` modifier is mandatory here to prevent unauthorized roles from bypassing the mask by inspecting the query execution plan or DDL.

```sql
CREATE OR REPLACE SECURE VIEW masked_cleaned_events AS
SELECT 
    * EXCLUDE (user_email),
    CASE 
        WHEN CURRENT_ROLE() IN ('RAW_ADMIN', 'ACCOUNTADMIN') THEN user_email
        ELSE '***@***.***'
    END AS user_email
FROM ecommerce_events.raw_data.cleaned_events;
```

![Masking Policy](assets/masking.png)

---

### 3. Results

The pipeline outputs a typed, role-aware view. The query below shows how degraded inputs affect the final metrics: partial records contribute to volume but not to revenue averages.

```sql
SELECT 
    quality_flag,
    COUNT(*) AS total_events_processed,
    SUM(IFF(price IS NULL, 1, 0)) AS events_with_degraded_price,
    SUM(quantity) AS total_volume_sold,
    ROUND(AVG(price), 2) AS average_ticket_value
FROM masked_cleaned_events
GROUP BY 1
ORDER BY 2 DESC;
```

| QUALITY_FLAG | TOTAL_EVENTS_PROCESSED | EVENTS_WITH_DEGRADED_PRICE | TOTAL_VOLUME_SOLD | AVERAGE_TICKET_VALUE |
|--------------|------------------------|----------------------------|--------------------|----------------------|
| PARTIAL      | 225                    | 150                        | 650                | 81.42                |
| VALID        | 200                    | 0                          | 550                | 59.84                |


### 4. Trade-offs and Final Thoughts


This pipeline handles the dataset without external tooling. Whether that tradeoff holds at larger scale depends on the source: a JSON with five critical fields is manageable in pure SQL; one with fifty is not.

The natural next step would be shifting contract enforcement to a dedicated layer — **dbt tests**, for example — and keeping the SQL focused on ingestion and coercion. That separation is outside the scope of this project, but it is the direction a production setup would take.

---

### 5. Repository Structure

```text 
├── assets/                           -- Diagrams and screenshots
├── data/          
│   ├── events.json                   -- Synthetic dataset with anomalies
├── scripts/                          -- Core SQL logic
│   ├── 01_events_classified.sql      -- Multi-condition validation view
│   ├── 02_rejected_events.sql        -- Quarantine table inserts
│   ├── 03_cleaned_events.sql         -- Type coercion and defaults
└── README.md
```
