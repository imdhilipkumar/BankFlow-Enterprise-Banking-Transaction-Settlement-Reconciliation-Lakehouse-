-- ================================================================
-- BANKFLOW - DAY 10
-- STEP 10.4.3 - INCREMENTAL SQL PUBLICATION VALIDATION
-- ================================================================

-- ================================================================
-- 1. DATABASE CONNECTION
-- ================================================================

SELECT
    @@SERVERNAME AS server_name,
    DB_NAME() AS database_name,
    SYSUTCDATETIME() AS validation_utc;


-- ================================================================
-- 2. UPDATED SOURCE RECORD COUNTS
-- ================================================================

SELECT
    'customers' AS dataset_name,
    COUNT(*) AS total_records,
    COUNT(DISTINCT customer_id) AS unique_records,
    MAX(customer_id) AS maximum_id,
    MAX(updated_at) AS latest_updated_at

FROM source.customers

UNION ALL

SELECT
    'accounts',
    COUNT(*),
    COUNT(DISTINCT account_id),
    MAX(account_id),
    MAX(updated_at)

FROM source.accounts

UNION ALL

SELECT
    'transactions',
    COUNT(*),
    COUNT(DISTINCT transaction_id),
    MAX(transaction_id),
    MAX(updated_at)

FROM source.transactions;


-- ================================================================
-- 3. CUSTOMER INSERT AND UPDATE VERIFICATION
-- ================================================================

SELECT
    customer_id,
    city,
    kyc_status,
    customer_status,
    created_at,
    updated_at,

    CASE
        WHEN customer_id = 'CUST00004'
            THEN 'UPDATED CUSTOMER'
        ELSE 'NEW CUSTOMER'
    END AS operation_type

FROM source.customers

WHERE customer_id IN (
    'CUST00004',
    'CUST00101',
    'CUST00102'
)

ORDER BY customer_id;


-- ================================================================
-- 4. NEW ACCOUNT AND CUSTOMER RELATIONSHIP
-- ================================================================

SELECT
    a.account_id,
    a.customer_id,
    c.city,
    a.account_type,
    a.currency,
    a.account_status,
    a.opened_at,
    a.updated_at,

    CASE
        WHEN c.customer_id IS NOT NULL
            THEN 'PASS'
        ELSE 'FAIL'
    END AS customer_relationship_status

FROM source.accounts a

LEFT JOIN source.customers c
    ON a.customer_id = c.customer_id

WHERE a.account_id IN (
    'ACC00151',
    'ACC00152',
    'ACC00153'
)

ORDER BY a.account_id;


-- ================================================================
-- 5. INCREMENTAL TRANSACTION VERIFICATION
-- ================================================================

SELECT
    transaction_id,
    source_account_id,
    destination_account_id,
    provider_id,
    payment_channel,
    currency,
    amount_minor,

    CAST(
        amount_minor / 100.0
        AS DECIMAL(18, 2)
    ) AS amount_inr,

    initiated_at,
    updated_at

FROM source.transactions

WHERE transaction_id BETWEEN
    'TXN00001001' AND 'TXN00001010'

ORDER BY transaction_id;


-- ================================================================
-- 6. INCREMENTAL FINANCIAL RECONCILIATION
-- ================================================================

SELECT
    COUNT(*) AS incremental_transactions,

    COUNT(DISTINCT transaction_id)
        AS unique_transactions,

    COUNT(DISTINCT provider_id)
        AS payment_providers,

    COUNT(DISTINCT payment_channel)
        AS payment_channels,

    SUM(amount_minor)
        AS total_amount_minor,

    CAST(
        SUM(amount_minor) / 100.0
        AS DECIMAL(18, 2)
    ) AS total_amount_inr,

    MIN(updated_at)
        AS earliest_incremental_update,

    MAX(updated_at)
        AS latest_incremental_update

FROM source.transactions

WHERE transaction_id BETWEEN
    'TXN00001001' AND 'TXN00001010';


-- ================================================================
-- 7. WATERMARK PRESERVATION VALIDATION
-- ================================================================

WITH expected_watermarks AS (

    SELECT
        'customers' AS dataset_name,
        CAST(
            '2026-11-29T19:54:42.000'
            AS DATETIME2(3)
        ) AS expected_watermark

    UNION ALL

    SELECT
        'accounts',
        CAST(
            '2026-11-30T18:02:44.000'
            AS DATETIME2(3)
        )

    UNION ALL

    SELECT
        'transactions',
        CAST(
            '2026-12-23T15:24:39.754'
            AS DATETIME2(3)
        )

)

SELECT
    e.dataset_name,
    e.expected_watermark,
    w.last_watermark AS actual_watermark,
    w.last_successful_run_at,

    CASE
        WHEN w.last_watermark = e.expected_watermark
         AND w.watermark_column = 'updated_at'
            THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status

FROM expected_watermarks e

LEFT JOIN control.ingestion_watermark w
    ON e.dataset_name = w.source_table
   AND w.source_schema = 'source'
   AND w.is_active = 1

ORDER BY e.dataset_name;


-- ================================================================
-- 8. ADF INCREMENTAL EXTRACTION PREVIEW
-- ================================================================

WITH incremental_candidates AS (

    SELECT
        'customers' AS dataset_name,
        3 AS expected_records,
        COUNT(*) AS eligible_records,
        MIN(updated_at) AS first_update,
        MAX(updated_at) AS last_update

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
        3,
        COUNT(*),
        MIN(updated_at),
        MAX(updated_at)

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
        10,
        COUNT(*),
        MIN(updated_at),
        MAX(updated_at)

    FROM source.transactions

    WHERE updated_at > (

        SELECT last_watermark

        FROM control.ingestion_watermark

        WHERE source_schema = 'source'
          AND source_table = 'transactions'
          AND is_active = 1

    )

)

SELECT
    dataset_name,
    expected_records,
    eligible_records,
    first_update,
    last_update,

    CASE
        WHEN expected_records = eligible_records
            THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status

FROM incremental_candidates

ORDER BY dataset_name;


-- ================================================================
-- 9. FINAL SOURCE PUBLICATION ACCEPTANCE
-- ================================================================

WITH acceptance_checks AS (

    SELECT
        'Customer record count' AS validation_name,
        CAST(102 AS BIGINT) AS expected_value,
        COUNT_BIG(*) AS actual_value

    FROM source.customers

    UNION ALL

    SELECT
        'Account record count',
        153,
        COUNT_BIG(*)

    FROM source.accounts

    UNION ALL

    SELECT
        'Transaction record count',
        1010,
        COUNT_BIG(*)

    FROM source.transactions

    UNION ALL

    SELECT
        'Fee configuration preservation',
        32,
        COUNT_BIG(*)

    FROM source.fee_configurations

    UNION ALL

    SELECT
        'Customer update verification',
        1,
        COUNT_BIG(*)

    FROM source.customers

    WHERE customer_id = 'CUST00004'
      AND city = 'Bengaluru'
      AND updated_at = '2026-12-29T03:30:00.000'

    UNION ALL

    SELECT
        'New customer coverage',
        2,
        COUNT_BIG(*)

    FROM source.customers

    WHERE customer_id IN (
        'CUST00101',
        'CUST00102'
    )

    UNION ALL

    SELECT
        'New account coverage',
        3,
        COUNT_BIG(*)

    FROM source.accounts

    WHERE account_id IN (
        'ACC00151',
        'ACC00152',
        'ACC00153'
    )

    UNION ALL

    SELECT
        'New transaction coverage',
        10,
        COUNT_BIG(*)

    FROM source.transactions

    WHERE transaction_id BETWEEN
        'TXN00001001' AND 'TXN00001010'

    UNION ALL

    SELECT
        'Incremental transaction amount minor',
        1700000,
        SUM(CAST(amount_minor AS BIGINT))

    FROM source.transactions

    WHERE transaction_id BETWEEN
        'TXN00001001' AND 'TXN00001010'

    UNION ALL

    SELECT
        'Duplicate customer prevention',
        0,
        COUNT_BIG(*) - COUNT(DISTINCT customer_id)

    FROM source.customers

    UNION ALL

    SELECT
        'Duplicate account prevention',
        0,
        COUNT_BIG(*) - COUNT(DISTINCT account_id)

    FROM source.accounts

    UNION ALL

    SELECT
        'Duplicate transaction prevention',
        0,
        COUNT_BIG(*) - COUNT(DISTINCT transaction_id)

    FROM source.transactions

    UNION ALL

    SELECT
        'Orphan account prevention',
        0,
        COUNT_BIG(*)

    FROM source.accounts a

    LEFT JOIN source.customers c
        ON a.customer_id = c.customer_id

    WHERE c.customer_id IS NULL

    UNION ALL

    SELECT
        'Incremental account reference integrity',
        0,
        COUNT_BIG(*)

    FROM source.transactions t

    LEFT JOIN source.accounts sa
        ON t.source_account_id = sa.account_id

    LEFT JOIN source.accounts da
        ON t.destination_account_id = da.account_id

    WHERE t.transaction_id BETWEEN
        'TXN00001001' AND 'TXN00001010'

      AND (
          sa.account_id IS NULL
          OR da.account_id IS NULL
      )

)

SELECT
    validation_name,
    expected_value,
    actual_value,

    CASE
        WHEN expected_value = actual_value
            THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status

FROM acceptance_checks;