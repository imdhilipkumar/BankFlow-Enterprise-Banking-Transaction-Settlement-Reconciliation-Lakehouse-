-- ============================================================
-- BANKFLOW
-- DAY 10.7.6.3
-- POST-REPLAY SQL CONTROL VALIDATION
-- READ-ONLY VALIDATION
-- ============================================================

SET NOCOUNT ON;

IF DB_NAME() <> 'dk_datahub_db'
    THROW 51000, 'Incorrect database selected.', 1;

-- ============================================================
-- 1. PIPELINE RUN CONFIGURATION
-- ============================================================

DECLARE @OriginalSqlRunId VARCHAR(64) =
    '3129b78f-ba79-4e19-a17b-1e51f710b9e0';

DECLARE @OriginalFileRunId VARCHAR(64) =
    '18afd843-c263-491b-a0ab-577445b99c19';

DECLARE @ReplaySqlRunId VARCHAR(64) =
    '116c9b84-e77a-4eb0-b6b3-541833901646';

DECLARE @ReplayFileRunId VARCHAR(64) =
    '9089b075-a4a6-4deb-80cc-f9536601b2fa';

SELECT
    @@SERVERNAME AS server_name,
    DB_NAME() AS database_name,
    'INCREMENTAL_001' AS delivery_id,
    @OriginalSqlRunId AS original_sql_run_id,
    @OriginalFileRunId AS original_file_run_id,
    @ReplaySqlRunId AS replay_sql_run_id,
    @ReplayFileRunId AS replay_file_run_id,
    SYSUTCDATETIME() AS validation_utc;

-- ============================================================
-- 2. WATERMARK INSPECTION
-- ============================================================

SELECT
    source_schema,
    source_table,
    watermark_column,
    last_watermark,
    last_successful_run_id,
    last_successful_run_at,
    is_active
FROM control.ingestion_watermark
WHERE source_schema = 'source'
ORDER BY source_table;

-- ============================================================
-- 3. FILE INGESTION HISTORY
-- ============================================================

SELECT
    file_id,
    dataset_name,
    status,
    attempt_count,
    pipeline_run_id,
    started_at,
    completed_at,
    source_file_path,
    destination_file_path
FROM control.file_ingestion_log
ORDER BY file_id;

-- ============================================================
-- 4. EXPECTED WATERMARKS AND FILE HISTORY
-- ============================================================

;WITH expected_watermarks AS
(
    SELECT *
    FROM
    (
        VALUES
        (
            'customers',
            CAST('2026-12-29T03:35:00.000' AS DATETIME2(3)),
            CAST('2026-12-30T11:45:20.151' AS DATETIME2(3))
        ),
        (
            'accounts',
            CAST('2026-12-29T03:45:00.000' AS DATETIME2(3)),
            CAST('2026-12-30T11:46:03.748' AS DATETIME2(3))
        ),
        (
            'transactions',
            CAST('2026-12-29T04:45:30.000' AS DATETIME2(3)),
            CAST('2026-12-30T11:47:05.719' AS DATETIME2(3))
        )
    ) AS t(dataset_name, expected_watermark, expected_run_at)
),

expected_files AS
(
    SELECT *
    FROM
    (
        VALUES
        (1, 'settlements', 'csv', '2026-12-23T14:33:09.295'),
        (2, 'settlement_batches', 'csv', '2026-12-23T14:34:04.210'),
        (3, 'payment_events', 'json', '2026-12-23T14:35:10.287'),
        (4, 'transaction_adjustments', 'json', '2026-12-23T14:36:02.984'),
        (5, 'settlements', 'csv', '2026-12-30T11:55:56.191'),
        (6, 'settlement_batches', 'csv', '2026-12-30T11:56:47.008'),
        (7, 'payment_events', 'json', '2026-12-30T11:58:21.904'),
        (8, 'transaction_adjustments', 'json', '2026-12-30T11:58:58.034')
    ) AS t(file_id, dataset_name, file_format, completed_at)
),

source_maximums AS
(
    SELECT 'customers' AS dataset_name,
           MAX(updated_at) AS maximum_updated_at
    FROM source.customers

    UNION ALL

    SELECT 'accounts', MAX(updated_at)
    FROM source.accounts

    UNION ALL

    SELECT 'transactions', MAX(updated_at)
    FROM source.transactions
),

-- ============================================================
-- 5. CONSOLIDATED VALIDATION CHECKS
-- ============================================================

validation_checks AS
(
    -- Check 1
    SELECT
        'Customer count' AS validation_name,
        102 AS expected_value,
        COUNT_BIG(*) AS actual_value
    FROM source.customers

    UNION ALL

    -- Check 2
    SELECT 'Account count', 153, COUNT_BIG(*)
    FROM source.accounts

    UNION ALL

    -- Check 3
    SELECT 'Transaction count', 1010, COUNT_BIG(*)
    FROM source.transactions

    UNION ALL

    -- Check 4
    SELECT 'Fee configuration count', 32, COUNT_BIG(*)
    FROM source.fee_configurations

    UNION ALL

    -- Check 5
    SELECT 'Source maximum timestamp preservation',
           3, COUNT_BIG(*)
    FROM source_maximums s
    INNER JOIN expected_watermarks e
        ON s.dataset_name = e.dataset_name
       AND s.maximum_updated_at = e.expected_watermark

    UNION ALL

    -- Check 6
    SELECT 'Active SQL watermarks', 3, COUNT_BIG(*)
    FROM control.ingestion_watermark
    WHERE source_schema = 'source'
      AND is_active = 1

    UNION ALL

    -- Check 7
    SELECT 'Original SQL watermark and run preservation',
           3, COUNT_BIG(DISTINCT e.dataset_name)
    FROM expected_watermarks e
    INNER JOIN control.ingestion_watermark w
        ON e.dataset_name = w.source_table
    WHERE w.source_schema = 'source'
      AND w.watermark_column = 'updated_at'
      AND w.is_active = 1
      AND w.last_watermark = e.expected_watermark
      AND w.last_successful_run_id = @OriginalSqlRunId
      AND w.last_successful_run_at = e.expected_run_at

    UNION ALL

    -- Check 8
    SELECT 'Replay SQL watermark update prevention',
           0, COUNT_BIG(*)
    FROM control.ingestion_watermark
    WHERE last_successful_run_id IN
        (@ReplaySqlRunId, @ReplayFileRunId)

    UNION ALL

    -- Check 9
    SELECT 'Total registered files', 8, COUNT_BIG(*)
    FROM control.file_ingestion_log

    UNION ALL

    -- Check 10
    SELECT 'Successful file preservation', 8, COUNT_BIG(*)
    FROM control.file_ingestion_log
    WHERE status = 'SUCCEEDED'

    UNION ALL

    -- Check 11
    SELECT 'Single processing attempt preservation',
           8, COUNT_BIG(*)
    FROM control.file_ingestion_log
    WHERE attempt_count = 1

    UNION ALL

    -- Check 12
    SELECT 'Unique source file paths',
           8, COUNT_BIG(DISTINCT source_file_path)
    FROM control.file_ingestion_log

    UNION ALL

    -- Check 13
    SELECT 'Unique destination file paths',
           8, COUNT_BIG(DISTINCT destination_file_path)
    FROM control.file_ingestion_log

    UNION ALL

    -- Check 14
    SELECT 'Replay file history update prevention',
           0, COUNT_BIG(*)
    FROM control.file_ingestion_log
    WHERE pipeline_run_id IN
        (@ReplaySqlRunId, @ReplayFileRunId)

    UNION ALL

    -- Check 15
    SELECT 'Original file ID and run preservation',
           8, COUNT_BIG(DISTINCT e.file_id)
    FROM expected_files e
    INNER JOIN control.file_ingestion_log f
        ON e.file_id = f.file_id
       AND e.dataset_name = f.dataset_name
    WHERE f.pipeline_run_id =
        CASE
            WHEN e.file_id <= 4
                THEN 'fc806365-0553-4cae-8e12-1c04c5f6a7d7'
            ELSE @OriginalFileRunId
        END

    UNION ALL

    -- Check 16
    SELECT 'Original completion timestamp preservation',
           8, COUNT_BIG(DISTINCT e.file_id)
    FROM expected_files e
    INNER JOIN control.file_ingestion_log f
        ON e.file_id = f.file_id
    WHERE f.completed_at =
        CAST(e.completed_at AS DATETIME2(3))

    UNION ALL

    -- Check 17
    SELECT 'Original source path preservation',
           8, COUNT_BIG(DISTINCT e.file_id)
    FROM expected_files e
    INNER JOIN control.file_ingestion_log f
        ON e.file_id = f.file_id
    WHERE f.source_file_path COLLATE Latin1_General_100_BIN2 =
        CONCAT(
            'bankflow/source/',
            e.file_format,
            '/',
            CASE
                WHEN e.file_id > 4 THEN 'INCREMENTAL_001/'
                ELSE ''
            END,
            e.dataset_name,
            '.',
            e.file_format
        )

    UNION ALL

    -- Check 18
    SELECT 'Original destination path preservation',
           8, COUNT_BIG(DISTINCT e.file_id)
    FROM expected_files e
    INNER JOIN control.file_ingestion_log f
        ON e.file_id = f.file_id
    WHERE f.destination_file_path COLLATE Latin1_General_100_BIN2 =
        CONCAT(
            'bankflow/raw/',
            e.file_format,
            '/',
            e.dataset_name,
            '/ingestion_date=',
            CASE
                WHEN e.file_id <= 4 THEN '2026-12-23'
                ELSE '2026-12-30'
            END,
            '/file_id=',
            e.file_id,
            '/',
            e.dataset_name,
            '.',
            e.file_format
        )
),

-- ============================================================
-- 6. VALIDATION STATUS
-- ============================================================

validation_results AS
(
    SELECT
        validation_name,
        expected_value,
        actual_value,
        actual_value - expected_value AS difference,
        CASE
            WHEN expected_value = actual_value THEN 'PASS'
            ELSE 'FAIL'
        END AS validation_status
    FROM validation_checks
)

-- ============================================================
-- 7. FINAL VALIDATION SUMMARY
-- ============================================================

SELECT
    validation_name,
    expected_value,
    actual_value,
    difference,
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

ORDER BY
    CASE
        WHEN validation_status = 'FAIL' THEN 0
        ELSE 1
    END,
    validation_name;