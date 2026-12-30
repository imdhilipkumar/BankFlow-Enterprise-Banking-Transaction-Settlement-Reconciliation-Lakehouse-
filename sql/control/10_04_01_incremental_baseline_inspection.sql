-- ================================================================
-- BANKFLOW - DAY 10
-- STEP 10.4.1 - FINAL INCREMENTAL READINESS VALIDATION
-- ================================================================

-- ================================================================
-- 1. WATERMARK AND SOURCE COMPARISON
-- ================================================================

WITH source_summary AS (

    SELECT
        'customers' AS dataset_name,
        COUNT(*) AS source_records,
        MAX(updated_at) AS source_max_updated_at
    FROM source.customers

    UNION ALL

    SELECT
        'accounts',
        COUNT(*),
        MAX(updated_at)
    FROM source.accounts

    UNION ALL

    SELECT
        'transactions',
        COUNT(*),
        MAX(updated_at)
    FROM source.transactions

),

watermark_summary AS (

    SELECT
        source_table,
        COUNT(*) AS configuration_count,
        MAX(watermark_column) AS watermark_column,
        MAX(last_watermark) AS last_watermark,
        MAX(last_successful_run_at) AS last_successful_run_at

    FROM control.ingestion_watermark

    WHERE source_schema = 'source'
      AND is_active = 1

    GROUP BY source_table

)

SELECT
    s.dataset_name,
    s.source_records,
    w.watermark_column,
    w.last_watermark,
    s.source_max_updated_at,
    w.last_successful_run_at,

    CASE

        WHEN w.source_table IS NULL
            THEN 'MISSING WATERMARK'

        WHEN w.configuration_count <> 1
            THEN 'DUPLICATE CONFIGURATION'

        WHEN w.watermark_column IS NULL
          OR w.watermark_column <> 'updated_at'
            THEN 'CHECK CONFIGURATION'

        WHEN w.last_watermark IS NULL
            THEN 'NULL WATERMARK'

        WHEN w.last_watermark = s.source_max_updated_at
            THEN 'PASS'

        WHEN w.last_watermark < s.source_max_updated_at
            THEN 'PENDING RECORDS'

        WHEN w.last_watermark > s.source_max_updated_at
            THEN 'WATERMARK AHEAD'

        ELSE 'REVIEW'

    END AS validation_status

FROM source_summary s

LEFT JOIN watermark_summary w
    ON s.dataset_name = w.source_table

ORDER BY s.dataset_name;


-- ================================================================
-- 2. CURRENT INCREMENTAL EXTRACTION CANDIDATES
-- ================================================================

SELECT
    'customers' AS dataset_name,
    COUNT(*) AS pending_records

FROM source.customers

WHERE updated_at > (

    SELECT last_watermark

    FROM control.ingestion_watermark

    WHERE source_schema = 'source'
      AND source_table = 'customers'
      AND is_active = 1

)

UNION ALL

SELECT
    'accounts',
    COUNT(*)

FROM source.accounts

WHERE updated_at > (

    SELECT last_watermark

    FROM control.ingestion_watermark

    WHERE source_schema = 'source'
      AND source_table = 'accounts'
      AND is_active = 1

)

UNION ALL

SELECT
    'transactions',
    COUNT(*)

FROM source.transactions

WHERE updated_at > (

    SELECT last_watermark

    FROM control.ingestion_watermark

    WHERE source_schema = 'source'
      AND source_table = 'transactions'
      AND is_active = 1

);


-- ================================================================
-- 3. BUSINESS IDENTIFIER COLLISION VALIDATION
-- ================================================================

SELECT
    'customers' AS dataset_name,
    COUNT(*) AS existing_incremental_ids

FROM source.customers

WHERE customer_id IN (
    'CUST00101',
    'CUST00102'
)

UNION ALL

SELECT
    'accounts',
    COUNT(*)

FROM source.accounts

WHERE account_id IN (
    'ACC00151',
    'ACC00152',
    'ACC00153'
)

UNION ALL

SELECT
    'transactions',
    COUNT(*)

FROM source.transactions

WHERE transaction_id BETWEEN
    'TXN00001001' AND 'TXN00001010';


-- ================================================================
-- 4. FILE INGESTION STATUS SUMMARY
-- ================================================================

SELECT
    dataset_name,
    status,
    COUNT(*) AS file_count

FROM control.file_ingestion_log

GROUP BY
    dataset_name,
    status

ORDER BY dataset_name;