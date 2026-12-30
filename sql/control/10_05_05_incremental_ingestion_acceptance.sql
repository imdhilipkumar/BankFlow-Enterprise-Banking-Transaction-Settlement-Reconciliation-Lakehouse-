-- =====================================================================
-- BANKFLOW
-- DAY 10 - STEP 10.5.5
-- FINAL INCREMENTAL INGESTION CONTROL VALIDATION
-- =====================================================================
-- Delivery ID : INCREMENTAL_001
-- Ingestion date : 2026-12-30
-- Execution mode : READ ONLY
-- =====================================================================


-- =====================================================================
-- 1. EXECUTION CONFIGURATION
-- =====================================================================

DECLARE @delivery_id VARCHAR(50) = 'INCREMENTAL_001';

DECLARE @ingestion_date DATE = '2026-12-30';

DECLARE @sql_run_id VARCHAR(64) =
    '3129b78f-ba79-4e19-a17b-1e51f710b9e0';


IF DB_NAME() <> 'dk_datahub_db'
BEGIN
    THROW 50001, 'Unexpected database connection.', 1;
END;


SELECT
    @@SERVERNAME AS server_name,
    DB_NAME() AS database_name,
    @delivery_id AS delivery_id,
    @ingestion_date AS ingestion_date,
    @sql_run_id AS sql_pipeline_run_id,
    SYSUTCDATETIME() AS validation_utc;


-- =====================================================================
-- 2. SQL WATERMARK ACCEPTANCE
-- =====================================================================

WITH expected_watermarks AS
(
    SELECT
        'customers' AS dataset_name,
        CAST(
            '2026-12-29T03:35:00.000'
            AS DATETIME2(3)
        ) AS expected_watermark

    UNION ALL

    SELECT
        'accounts',
        CAST(
            '2026-12-29T03:45:00.000'
            AS DATETIME2(3)
        )

    UNION ALL

    SELECT
        'transactions',
        CAST(
            '2026-12-29T04:45:30.000'
            AS DATETIME2(3)
        )
)

SELECT
    e.dataset_name,
    e.expected_watermark,
    w.last_watermark AS actual_watermark,
    w.last_successful_run_id,
    w.last_successful_run_at,
    w.is_active,

    CASE
        WHEN w.last_watermark = e.expected_watermark
         AND w.last_successful_run_id = @sql_run_id
         AND w.last_successful_run_at IS NOT NULL
         AND w.watermark_column = 'updated_at'
         AND w.is_active = 1
        THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status

FROM expected_watermarks AS e

LEFT JOIN control.ingestion_watermark AS w
    ON w.source_schema = 'source'
   AND w.source_table = e.dataset_name

ORDER BY e.dataset_name;


-- =====================================================================
-- 3. REMAINING SQL RECORD VALIDATION
-- =====================================================================

WITH pending_records AS
(
    SELECT
        'customers' AS dataset_name,
        COUNT(*) AS pending_count

    FROM source.customers

    WHERE updated_at >
    (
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

    WHERE updated_at >
    (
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

    WHERE updated_at >
    (
        SELECT last_watermark
        FROM control.ingestion_watermark
        WHERE source_schema = 'source'
          AND source_table = 'transactions'
          AND is_active = 1
    )
)

SELECT
    dataset_name,
    0 AS expected_pending_records,
    pending_count AS actual_pending_records,

    CASE
        WHEN pending_count = 0
        THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status

FROM pending_records

ORDER BY dataset_name;


-- =====================================================================
-- 4. COMPLETE FILE INGESTION HISTORY
-- =====================================================================

SELECT
    file_id,
    dataset_name,

    CASE
        WHEN CHARINDEX(
            CONCAT('/', @delivery_id, '/'),
            source_file_path
        ) > 0
        THEN @delivery_id
        ELSE 'BASELINE_OR_OTHER'
    END AS delivery_type,

    source_file_path,
    destination_file_path,
    status,
    attempt_count,
    pipeline_run_id,
    first_seen_at,
    completed_at,
    error_message

FROM control.file_ingestion_log

ORDER BY file_id;


-- =====================================================================
-- 5. EXPECTED INCREMENTAL FILE VALIDATION
-- =====================================================================

WITH expected_files AS
(
    SELECT
        'settlements' AS dataset_name,
        'csv' AS file_format

    UNION ALL

    SELECT
        'settlement_batches',
        'csv'

    UNION ALL

    SELECT
        'payment_events',
        'json'

    UNION ALL

    SELECT
        'transaction_adjustments',
        'json'
),

expected_paths AS
(
    SELECT
        dataset_name,
        file_format,

        CONCAT(
            'bankflow/source/',
            file_format,
            '/',
            @delivery_id,
            '/',
            dataset_name,
            '.',
            file_format
        ) AS expected_source_path

    FROM expected_files
)

SELECT
    e.dataset_name,
    f.file_id,
    f.status,
    f.attempt_count,
    f.pipeline_run_id,
    f.first_seen_at,
    f.started_at,
    f.completed_at,

    DATEDIFF(
        SECOND,
        f.started_at,
        f.completed_at
    ) AS processing_seconds,

    CASE
        WHEN f.file_id IS NOT NULL
         AND f.dataset_name = e.dataset_name
         AND f.status = 'SUCCEEDED'
         AND f.attempt_count = 1
         AND f.pipeline_run_id IS NOT NULL
         AND CAST(f.first_seen_at AS DATE) = @ingestion_date
         AND f.started_at >= f.first_seen_at
         AND f.completed_at >= f.started_at
         AND f.error_message IS NULL
        THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status

FROM expected_paths AS e

LEFT JOIN control.file_ingestion_log AS f
    ON f.source_file_path = e.expected_source_path

ORDER BY e.dataset_name;


-- =====================================================================
-- 6. RAW DESTINATION PATH VALIDATION
-- =====================================================================

WITH incremental_files AS
(
    SELECT
        file_id,
        dataset_name,
        destination_file_path,
        first_seen_at,

        CASE
            WHEN dataset_name IN
                 ('settlements', 'settlement_batches')
            THEN 'csv'

            WHEN dataset_name IN
                 ('payment_events', 'transaction_adjustments')
            THEN 'json'

        END AS file_format

    FROM control.file_ingestion_log

    WHERE CHARINDEX(
        CONCAT('/', @delivery_id, '/'),
        source_file_path
    ) > 0
),

destination_paths AS
(
    SELECT
        file_id,
        dataset_name,
        destination_file_path,

        CONCAT(
            'bankflow/raw/',
            file_format,
            '/',
            dataset_name,
            '/ingestion_date=',
            CONVERT(CHAR(10), @ingestion_date, 23),
            '/file_id=',
            file_id,
            '/',
            dataset_name,
            '.',
            file_format
        ) AS expected_destination_path

    FROM incremental_files
)

SELECT
    file_id,
    dataset_name,
    expected_destination_path,
    destination_file_path AS actual_destination_path,

    CASE
        WHEN expected_destination_path COLLATE Latin1_General_100_BIN2
           = destination_file_path COLLATE Latin1_General_100_BIN2
        THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status

FROM destination_paths

ORDER BY dataset_name;


-- =====================================================================
-- 7. BASELINE FILE HISTORY PRESERVATION
-- =====================================================================

WITH baseline_files AS
(
    SELECT
        1 AS expected_file_id,
        'settlements' AS dataset_name,
        'bankflow/source/csv/settlements.csv' AS source_path

    UNION ALL

    SELECT
        2,
        'settlement_batches',
        'bankflow/source/csv/settlement_batches.csv'

    UNION ALL

    SELECT
        3,
        'payment_events',
        'bankflow/source/json/payment_events.json'

    UNION ALL

    SELECT
        4,
        'transaction_adjustments',
        'bankflow/source/json/transaction_adjustments.json'
)

SELECT
    b.dataset_name,
    b.expected_file_id,
    f.file_id AS actual_file_id,
    f.status,
    f.attempt_count,
    f.source_file_path,

    CASE
        WHEN f.file_id = b.expected_file_id
         AND f.dataset_name = b.dataset_name
         AND f.status = 'SUCCEEDED'
         AND f.attempt_count = 1
         AND f.source_file_path = b.source_path
        THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status

FROM baseline_files AS b

LEFT JOIN control.file_ingestion_log AS f
    ON f.file_id = b.expected_file_id

ORDER BY b.expected_file_id;


-- =====================================================================
-- 8. FILE INGESTION SUMMARY
-- =====================================================================

SELECT
    CASE
        WHEN CHARINDEX(
            CONCAT('/', @delivery_id, '/'),
            source_file_path
        ) > 0
        THEN @delivery_id
        ELSE 'BASELINE_OR_OTHER'
    END AS delivery_type,

    COUNT(*) AS total_files,

    COUNT(DISTINCT dataset_name)
        AS unique_datasets,

    COUNT(DISTINCT source_file_path)
        AS unique_source_paths,

    COUNT(DISTINCT pipeline_run_id)
        AS pipeline_runs,

    SUM(
        CASE
            WHEN status = 'SUCCEEDED' THEN 1
            ELSE 0
        END
    ) AS successful_files,

    SUM(
        CASE
            WHEN status = 'FAILED' THEN 1
            ELSE 0
        END
    ) AS failed_files,

    SUM(
        CASE
            WHEN status IN ('PENDING', 'IN_PROGRESS')
            THEN 1
            ELSE 0
        END
    ) AS incomplete_files

FROM control.file_ingestion_log

GROUP BY
    CASE
        WHEN CHARINDEX(
            CONCAT('/', @delivery_id, '/'),
            source_file_path
        ) > 0
        THEN @delivery_id
        ELSE 'BASELINE_OR_OTHER'
    END;


-- =====================================================================
-- 9. CONSOLIDATED INGESTION CONTROL CHECKS
-- =====================================================================

WITH validation_checks AS
(
    SELECT
        'Active SQL watermarks' AS validation_name,
        3 AS expected_value,
        COUNT(*) AS actual_value

    FROM control.ingestion_watermark

    WHERE source_schema = 'source'
      AND source_table IN
          ('customers', 'accounts', 'transactions')
      AND is_active = 1

    UNION ALL

    SELECT
        'SQL pipeline run ID preservation',
        3,
        COUNT(DISTINCT source_table)

    FROM control.ingestion_watermark

    WHERE source_schema = 'source'
      AND source_table IN
          ('customers', 'accounts', 'transactions')
      AND last_successful_run_id = @sql_run_id

    UNION ALL

    SELECT
        'Total registered files',
        8,
        COUNT(*)

    FROM control.file_ingestion_log

    UNION ALL

    SELECT
        'Successful file processing',
        8,
        COUNT(*)

    FROM control.file_ingestion_log

    WHERE status = 'SUCCEEDED'

    UNION ALL

    SELECT
        'Baseline file preservation',
        4,
        COUNT(*)

    FROM control.file_ingestion_log

    WHERE file_id IN (1, 2, 3, 4)
      AND status = 'SUCCEEDED'
      AND attempt_count = 1

    UNION ALL

    SELECT
        'Incremental file registration',
        4,
        COUNT(*)

    FROM control.file_ingestion_log

    WHERE CHARINDEX(
        CONCAT('/', @delivery_id, '/'),
        source_file_path
    ) > 0

    UNION ALL

    SELECT
        'Incremental dataset coverage',
        4,
        COUNT(DISTINCT dataset_name)

    FROM control.file_ingestion_log

    WHERE CHARINDEX(
        CONCAT('/', @delivery_id, '/'),
        source_file_path
    ) > 0

    UNION ALL

    SELECT
        'Incremental file success',
        4,
        COUNT(*)

    FROM control.file_ingestion_log

    WHERE CHARINDEX(
        CONCAT('/', @delivery_id, '/'),
        source_file_path
    ) > 0
      AND status = 'SUCCEEDED'

    UNION ALL

    SELECT
        'Incremental file pipeline run count',
        1,
        COUNT(DISTINCT pipeline_run_id)

    FROM control.file_ingestion_log

    WHERE CHARINDEX(
        CONCAT('/', @delivery_id, '/'),
        source_file_path
    ) > 0

    UNION ALL

    SELECT
        'Incremental first attempt success',
        4,
        COUNT(*)

    FROM control.file_ingestion_log

    WHERE CHARINDEX(
        CONCAT('/', @delivery_id, '/'),
        source_file_path
    ) > 0
      AND status = 'SUCCEEDED'
      AND attempt_count = 1

    UNION ALL

    SELECT
        'Failed file prevention',
        0,
        COUNT(*)

    FROM control.file_ingestion_log

    WHERE status = 'FAILED'

    UNION ALL

    SELECT
        'Incomplete processing prevention',
        0,
        COUNT(*)

    FROM control.file_ingestion_log

    WHERE status IN ('PENDING', 'IN_PROGRESS')

    UNION ALL

    SELECT
        'Duplicate source path prevention',
        0,
        COUNT(*) - COUNT(DISTINCT source_file_path)

    FROM control.file_ingestion_log

    UNION ALL

    SELECT
        'Duplicate destination path prevention',
        0,
        COUNT(*) - COUNT(DISTINCT destination_file_path)

    FROM control.file_ingestion_log

    UNION ALL

    SELECT
        'Successful execution error prevention',
        0,
        COUNT(*)

    FROM control.file_ingestion_log

    WHERE status = 'SUCCEEDED'
      AND error_message IS NOT NULL

    UNION ALL

    SELECT
        'Unexpected Raw delivery directory prevention',
        0,
        COUNT(*)

    FROM control.file_ingestion_log

    WHERE CHARINDEX(
        CONCAT('/', @delivery_id, '/'),
        destination_file_path
    ) > 0
),

validation_results AS
(
    SELECT
        validation_name,
        expected_value,
        actual_value,

        CASE
            WHEN expected_value = actual_value
            THEN 'PASS'
            ELSE 'FAIL'
        END AS validation_status

    FROM validation_checks
)

SELECT
    validation_name,
    expected_value,
    actual_value,
    validation_status,

    COUNT(*) OVER () AS total_checks,

    SUM(
        CASE
            WHEN validation_status = 'PASS' THEN 1
            ELSE 0
        END
    ) OVER () AS passed_checks,

    SUM(
        CASE
            WHEN validation_status = 'FAIL' THEN 1
            ELSE 0
        END
    ) OVER () AS failed_checks

FROM validation_results

ORDER BY validation_name;


-- =====================================================================
-- END OF INCREMENTAL INGESTION CONTROL VALIDATION
-- =====================================================================