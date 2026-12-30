-- =====================================================================
-- BANKFLOW
-- DAY 10 - STEP 10.4.5
-- FINAL INCREMENTAL SOURCE PUBLICATION ACCEPTANCE
-- =====================================================================
-- Purpose:
--   1. Verify published Azure SQL source records
--   2. Verify existing ingestion watermarks
--   3. Verify incremental extraction eligibility
--   4. Verify existing file ingestion history
--   5. Confirm readiness for ADF incremental ingestion
--
-- Execution mode: READ ONLY
-- Delivery ID: INCREMENTAL_001
-- =====================================================================


-- =====================================================================
-- 1. DATABASE CONNECTION VALIDATION
-- =====================================================================

SELECT
    @@SERVERNAME AS server_name,
    DB_NAME() AS database_name,
    SUSER_SNAME() AS connected_user,
    SYSUTCDATETIME() AS validation_utc,
    'INCREMENTAL_001' AS delivery_id;


IF DB_NAME() <> 'dk_datahub_db'
BEGIN
    THROW 50001, 'Unexpected database connection.', 1;
END;


-- =====================================================================
-- 2. SOURCE RECORD COUNT RECONCILIATION
-- =====================================================================

WITH source_counts AS
(
    SELECT
        'customers' AS dataset_name,
        100 AS baseline_records,
        2 AS expected_inserts,
        1 AS expected_updates,
        COUNT(*) AS actual_records

    FROM source.customers

    UNION ALL

    SELECT
        'accounts',
        150,
        3,
        0,
        COUNT(*)

    FROM source.accounts

    UNION ALL

    SELECT
        'transactions',
        1000,
        10,
        0,
        COUNT(*)

    FROM source.transactions

    UNION ALL

    SELECT
        'fee_configurations',
        32,
        0,
        0,
        COUNT(*)

    FROM source.fee_configurations
)

SELECT
    dataset_name,
    baseline_records,
    expected_inserts,
    expected_updates,
    baseline_records + expected_inserts AS expected_records,
    actual_records,

    CASE
        WHEN actual_records =
             baseline_records + expected_inserts
        THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status

FROM source_counts

ORDER BY dataset_name;


-- =====================================================================
-- 3. WATERMARK PRESERVATION VALIDATION
-- =====================================================================

WITH expected_watermarks AS
(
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
    MAX(w.last_watermark) AS actual_watermark,
    COUNT(w.source_table) AS control_records,

    CASE
        WHEN COUNT(w.source_table) = 1
         AND MAX(w.last_watermark) = e.expected_watermark
         AND MAX(w.watermark_column) = 'updated_at'
         AND MAX(CAST(w.is_active AS INT)) = 1
        THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status

FROM expected_watermarks AS e

LEFT JOIN control.ingestion_watermark AS w
    ON w.source_schema = 'source'
   AND w.source_table = e.dataset_name

GROUP BY
    e.dataset_name,
    e.expected_watermark

ORDER BY e.dataset_name;


-- =====================================================================
-- 4. INCREMENTAL SQL EXTRACTION ELIGIBILITY
-- =====================================================================

WITH incremental_counts AS
(
    SELECT
        'customers' AS dataset_name,
        3 AS expected_records,
        COUNT(*) AS eligible_records,
        MIN(updated_at) AS first_update,
        MAX(updated_at) AS latest_update

    FROM source.customers

    WHERE updated_at >
    (
        SELECT MAX(last_watermark)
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

    WHERE updated_at >
    (
        SELECT MAX(last_watermark)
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

    WHERE updated_at >
    (
        SELECT MAX(last_watermark)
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
    latest_update,

    CASE
        WHEN expected_records = eligible_records
        THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status

FROM incremental_counts

ORDER BY dataset_name;


-- =====================================================================
-- 5. INCREMENTAL FINANCIAL VALIDATION
-- =====================================================================

SELECT
    COUNT(*) AS transaction_records,

    COUNT(DISTINCT transaction_id)
        AS unique_transactions,

    COUNT(DISTINCT provider_id)
        AS payment_providers,

    COUNT(DISTINCT payment_channel)
        AS payment_channels,

    SUM(CAST(amount_minor AS BIGINT))
        AS total_amount_minor,

    CAST(
        SUM(CAST(amount_minor AS BIGINT)) / 100.0
        AS DECIMAL(18, 2)
    ) AS total_amount_inr,

    CASE
        WHEN COUNT(*) = 10
         AND COUNT(DISTINCT transaction_id) = 10
         AND COUNT(DISTINCT provider_id) = 4
         AND COUNT(DISTINCT payment_channel) = 4
         AND COUNT(amount_minor) = 10
         AND SUM(CAST(amount_minor AS BIGINT)) = 1700000
         AND SUM(
                CASE
                    WHEN currency = 'INR' THEN 1
                    ELSE 0
                END
             ) = 10
        THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status

FROM source.transactions

WHERE transaction_id BETWEEN
      'TXN00001001' AND 'TXN00001010';


-- =====================================================================
-- 6. EXISTING FILE INGESTION HISTORY
-- =====================================================================

SELECT
    file_id,
    dataset_name,
    source_file_path,
    destination_file_path,
    status,
    attempt_count,
    first_seen_at

FROM control.file_ingestion_log

ORDER BY file_id;


-- =====================================================================
-- 7. BASELINE FILE PRESERVATION VALIDATION
-- =====================================================================

WITH expected_files AS
(
    SELECT
        'settlements' AS dataset_name,
        'bankflow/source/csv/settlements.csv'
            AS expected_path

    UNION ALL

    SELECT
        'settlement_batches',
        'bankflow/source/csv/settlement_batches.csv'

    UNION ALL

    SELECT
        'payment_events',
        'bankflow/source/json/payment_events.json'

    UNION ALL

    SELECT
        'transaction_adjustments',
        'bankflow/source/json/transaction_adjustments.json'
)

SELECT
    e.dataset_name,
    e.expected_path,
    COUNT(f.file_id) AS registered_records,
    MAX(f.status) AS processing_status,
    MAX(f.attempt_count) AS attempt_count,

    CASE
        WHEN COUNT(f.file_id) = 1
         AND MAX(f.status) = 'SUCCEEDED'
         AND MAX(f.attempt_count) = 1
        THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status

FROM expected_files AS e

LEFT JOIN control.file_ingestion_log AS f
    ON f.dataset_name = e.dataset_name
   AND f.source_file_path = e.expected_path

GROUP BY
    e.dataset_name,
    e.expected_path

ORDER BY e.dataset_name;


-- =====================================================================
-- 8. INCREMENTAL FILE REGISTRATION READINESS
-- =====================================================================

WITH incremental_files AS
(
    SELECT
        'settlements' AS dataset_name,
        'bankflow/source/csv/INCREMENTAL_001/settlements.csv'
            AS source_file_path

    UNION ALL

    SELECT
        'settlement_batches',
        'bankflow/source/csv/INCREMENTAL_001/settlement_batches.csv'

    UNION ALL

    SELECT
        'payment_events',
        'bankflow/source/json/INCREMENTAL_001/payment_events.json'

    UNION ALL

    SELECT
        'transaction_adjustments',
        'bankflow/source/json/INCREMENTAL_001/transaction_adjustments.json'
)

SELECT
    i.dataset_name,
    i.source_file_path,

    COUNT(f.file_id) AS existing_registrations,

    CASE
        WHEN COUNT(f.file_id) = 0
        THEN 'READY_FOR_REGISTRATION'
        ELSE 'ALREADY_REGISTERED'
    END AS registration_status,

    CASE
        WHEN COUNT(f.file_id) = 0
        THEN 'PASS'
        ELSE 'REVIEW'
    END AS validation_status

FROM incremental_files AS i

LEFT JOIN control.file_ingestion_log AS f
    ON f.source_file_path = i.source_file_path

GROUP BY
    i.dataset_name,
    i.source_file_path

ORDER BY i.dataset_name;


-- =====================================================================
-- 9. FINAL SQL AND INGESTION CONTROL ACCEPTANCE
-- =====================================================================

WITH acceptance_checks AS
(
    SELECT
        'Customer record count' AS validation_name,
        102 AS expected_value,
        COUNT(*) AS actual_value

    FROM source.customers

    UNION ALL

    SELECT
        'Account record count',
        153,
        COUNT(*)

    FROM source.accounts

    UNION ALL

    SELECT
        'Transaction record count',
        1010,
        COUNT(*)

    FROM source.transactions

    UNION ALL

    SELECT
        'Fee configuration preservation',
        32,
        COUNT(*)

    FROM source.fee_configurations

    UNION ALL

    SELECT
        'Existing customer city update',
        1,
        COUNT(*)

    FROM source.customers

    WHERE customer_id = 'CUST00004'
      AND city = 'Bengaluru'
      AND updated_at = '2026-12-29T03:30:00'

    UNION ALL

    SELECT
        'New customer coverage',
        2,
        COUNT(DISTINCT customer_id)

    FROM source.customers

    WHERE customer_id IN
    (
        'CUST00101',
        'CUST00102'
    )

    UNION ALL

    SELECT
        'New account coverage',
        3,
        COUNT(DISTINCT account_id)

    FROM source.accounts

    WHERE account_id IN
    (
        'ACC00151',
        'ACC00152',
        'ACC00153'
    )

    UNION ALL

    SELECT
        'New transaction coverage',
        10,
        COUNT(DISTINCT transaction_id)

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
        'Active watermark coverage',
        3,
        COUNT(*)

    FROM control.ingestion_watermark

    WHERE source_schema = 'source'
      AND source_table IN
          ('customers', 'accounts', 'transactions')
      AND watermark_column = 'updated_at'
      AND is_active = 1

    UNION ALL

    SELECT
        'Original watermark preservation',
        3,
        COUNT(DISTINCT source_table)

    FROM control.ingestion_watermark

    WHERE source_schema = 'source'
      AND is_active = 1
      AND
      (
          (
              source_table = 'customers'
              AND last_watermark =
                  '2026-11-29T19:54:42.000'
          )
          OR
          (
              source_table = 'accounts'
              AND last_watermark =
                  '2026-11-30T18:02:44.000'
          )
          OR
          (
              source_table = 'transactions'
              AND last_watermark =
                  '2026-12-23T15:24:39.754'
          )
      )

    UNION ALL

    SELECT
        'Existing file history count',
        4,
        COUNT(*)

    FROM control.file_ingestion_log

    UNION ALL

    SELECT
        'Successful baseline file count',
        4,
        COUNT(*)

    FROM control.file_ingestion_log

    WHERE status = 'SUCCEEDED'
      AND attempt_count = 1

    UNION ALL

    SELECT
        'Premature incremental registration prevention',
        0,
        COUNT(*)

    FROM control.file_ingestion_log

    WHERE CHARINDEX(
        '/INCREMENTAL_001/',
        source_file_path
    ) > 0

    UNION ALL

    SELECT
        'Unresolved file processing prevention',
        0,
        COUNT(*)

    FROM control.file_ingestion_log

    WHERE status <> 'SUCCEEDED'
       OR status IS NULL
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

FROM acceptance_checks

ORDER BY validation_name;


-- =====================================================================
-- END OF READ-ONLY SOURCE ACCEPTANCE VALIDATION
-- =====================================================================