/* ============================================================================
   BANKFLOW
   DAY 10.7.1 — PRE-REPLAY CONTROL VALIDATION

   Delivery        : INCREMENTAL_001
   Business date   : 2026-12-29
   Ingestion date  : 2026-12-30

   Objective
   Capture the control state before replaying the incremental ADF pipelines.

   Execution mode
   Read-only validation.
============================================================================ */

SET NOCOUNT ON;

DECLARE @delivery_id VARCHAR(50) = 'INCREMENTAL_001';

DECLARE @sql_run_id UNIQUEIDENTIFIER =
    '3129b78f-ba79-4e19-a17b-1e51f710b9e0';

DECLARE @file_run_id UNIQUEIDENTIFIER =
    '18afd843-c263-491b-a0ab-577445b99c19';

DECLARE @validation_utc DATETIME2(7) =
    SYSUTCDATETIME();


/* ============================================================================
   1. CONNECTION AND EXECUTION CONTEXT
============================================================================ */

SELECT
    @@SERVERNAME AS server_name,
    DB_NAME() AS database_name,
    SUSER_SNAME() AS connected_user,
    @delivery_id AS delivery_id,
    @sql_run_id AS original_sql_run_id,
    @file_run_id AS original_file_run_id,
    @validation_utc AS validation_utc,
    'PRE_REPLAY' AS validation_phase;


/* ============================================================================
   2. SOURCE RECORD COUNT VALIDATION
============================================================================ */

WITH source_counts AS
(
    SELECT
        'customers' AS dataset_name,
        102 AS expected_records,
        COUNT_BIG(*) AS actual_records
    FROM source.customers

    UNION ALL

    SELECT
        'accounts',
        153,
        COUNT_BIG(*)
    FROM source.accounts

    UNION ALL

    SELECT
        'transactions',
        1010,
        COUNT_BIG(*)
    FROM source.transactions

    UNION ALL

    SELECT
        'fee_configurations',
        32,
        COUNT_BIG(*)
    FROM source.fee_configurations
)

SELECT
    dataset_name,
    expected_records,
    actual_records,
    actual_records - expected_records AS record_difference,

    CASE
        WHEN actual_records = expected_records
        THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status

FROM source_counts

ORDER BY dataset_name;


/* ============================================================================
   3. CAPTURE CURRENT SQL WATERMARKS
============================================================================ */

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


/* ============================================================================
   4. VERIFY EXPECTED WATERMARKS AND ORIGINAL PIPELINE RUN
============================================================================ */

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
),

actual_watermarks AS
(
    SELECT
        source_table,
        COUNT(*) AS control_records,
        MAX(last_watermark) AS actual_watermark,
        MAX(last_successful_run_at) AS last_successful_run_at,

        SUM(
            CASE
                WHEN is_active = 1
                AND watermark_column = 'updated_at'
                AND last_successful_run_id = @sql_run_id
                THEN 1
                ELSE 0
            END
        ) AS valid_control_records

    FROM control.ingestion_watermark

    WHERE source_schema = 'source'

    GROUP BY source_table
)

SELECT
    e.dataset_name,
    e.expected_watermark,
    a.actual_watermark,
    a.last_successful_run_at,
    COALESCE(a.control_records, 0) AS control_records,

    CASE
        WHEN a.actual_watermark = e.expected_watermark
        AND a.control_records = 1
        AND a.valid_control_records = 1
        AND a.last_successful_run_at IS NOT NULL
        THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status

FROM expected_watermarks AS e

LEFT JOIN actual_watermarks AS a
    ON e.dataset_name = a.source_table

ORDER BY e.dataset_name;


/* ============================================================================
   5. CHECK PENDING SQL RECORDS
============================================================================ */

WITH active_watermarks AS
(
    SELECT
        source_table,
        MAX(last_watermark) AS last_watermark,
        COUNT(*) AS watermark_count

    FROM control.ingestion_watermark

    WHERE source_schema = 'source'
      AND is_active = 1

    GROUP BY source_table
),

pending_records AS
(
    SELECT
        'customers' AS dataset_name,
        COUNT_BIG(*) AS actual_pending_records

    FROM source.customers AS s

    INNER JOIN active_watermarks AS w
        ON w.source_table = 'customers'

    WHERE s.updated_at > w.last_watermark

    UNION ALL

    SELECT
        'accounts',
        COUNT_BIG(*)

    FROM source.accounts AS s

    INNER JOIN active_watermarks AS w
        ON w.source_table = 'accounts'

    WHERE s.updated_at > w.last_watermark

    UNION ALL

    SELECT
        'transactions',
        COUNT_BIG(*)

    FROM source.transactions AS s

    INNER JOIN active_watermarks AS w
        ON w.source_table = 'transactions'

    WHERE s.updated_at > w.last_watermark
)

SELECT
    p.dataset_name,
    w.last_watermark,
    0 AS expected_pending_records,
    p.actual_pending_records,

    CASE
        WHEN p.actual_pending_records = 0
        AND w.watermark_count = 1
        AND w.last_watermark IS NOT NULL
        THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status

FROM pending_records AS p

LEFT JOIN active_watermarks AS w
    ON p.dataset_name = w.source_table

ORDER BY p.dataset_name;


/* ============================================================================
   6. CAPTURE COMPLETE FILE INGESTION HISTORY
============================================================================ */

SELECT
    file_id,
    dataset_name,

    CASE
        WHEN CHARINDEX(
            '/INCREMENTAL_001/',
            source_file_path
        ) > 0
        THEN 'INCREMENTAL_001'
        ELSE 'BASELINE_OR_OTHER'
    END AS delivery_type,

    source_file_path,
    destination_file_path,
    status,
    attempt_count,
    pipeline_run_id,
    first_seen_at,
    started_at,
    completed_at

FROM control.file_ingestion_log

ORDER BY file_id;


/* ============================================================================
   7. VERIFY ALL EXPECTED FILE REGISTRATIONS
============================================================================ */

WITH expected_files AS
(
    SELECT *
    FROM
    (
        VALUES

        (
            1,
            'settlements',
            'bankflow/source/csv/settlements.csv'
        ),

        (
            2,
            'settlement_batches',
            'bankflow/source/csv/settlement_batches.csv'
        ),

        (
            3,
            'payment_events',
            'bankflow/source/json/payment_events.json'
        ),

        (
            4,
            'transaction_adjustments',
            'bankflow/source/json/transaction_adjustments.json'
        ),

        (
            5,
            'settlements',
            'bankflow/source/csv/INCREMENTAL_001/settlements.csv'
        ),

        (
            6,
            'settlement_batches',
            'bankflow/source/csv/INCREMENTAL_001/settlement_batches.csv'
        ),

        (
            7,
            'payment_events',
            'bankflow/source/json/INCREMENTAL_001/payment_events.json'
        ),

        (
            8,
            'transaction_adjustments',
            'bankflow/source/json/INCREMENTAL_001/transaction_adjustments.json'
        )

    ) AS f(
        expected_file_id,
        dataset_name,
        expected_source_path
    )
)

SELECT
    e.expected_file_id,
    a.file_id AS actual_file_id,
    e.dataset_name,
    a.status,
    a.attempt_count,
    a.pipeline_run_id,
    a.completed_at,

    CASE
        WHEN a.file_id = e.expected_file_id
        AND a.dataset_name = e.dataset_name
        AND a.source_file_path = e.expected_source_path
        AND a.status = 'SUCCEEDED'
        AND a.attempt_count = 1
        AND a.destination_file_path IS NOT NULL
        AND a.completed_at IS NOT NULL
        AND
        (
            e.expected_file_id <= 4
            OR a.pipeline_run_id = @file_run_id
        )
        THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status

FROM expected_files AS e

LEFT JOIN control.file_ingestion_log AS a
    ON e.expected_file_id = a.file_id

ORDER BY e.expected_file_id;


/* ============================================================================
   8. FILE INGESTION CONTROL SUMMARY
============================================================================ */

SELECT
    COUNT(*) AS total_registered_files,

    COUNT(DISTINCT dataset_name)
        AS unique_datasets,

    COUNT(DISTINCT source_file_path)
        AS unique_source_paths,

    COUNT(DISTINCT destination_file_path)
        AS unique_destination_paths,

    COUNT(DISTINCT pipeline_run_id)
        AS unique_file_pipeline_runs,

    SUM(
        CASE
            WHEN status = 'SUCCEEDED'
            THEN 1 ELSE 0
        END
    ) AS successful_files,

    SUM(
        CASE
            WHEN status = 'FAILED'
            THEN 1 ELSE 0
        END
    ) AS failed_files,

    SUM(
        CASE
            WHEN status IS NULL
            OR status NOT IN ('SUCCEEDED', 'FAILED')
            THEN 1 ELSE 0
        END
    ) AS incomplete_files,

    SUM(
        CASE
            WHEN attempt_count > 1
            THEN 1 ELSE 0
        END
    ) AS retried_files,

    SUM(attempt_count)
        AS total_processing_attempts

FROM control.file_ingestion_log;


/* ============================================================================
   9. DUPLICATE SOURCE PATH INSPECTION
============================================================================ */

SELECT
    source_file_path,
    COUNT(*) AS registration_count

FROM control.file_ingestion_log

GROUP BY source_file_path

HAVING COUNT(*) > 1;


/* ============================================================================
   10. DUPLICATE DESTINATION PATH INSPECTION
============================================================================ */

SELECT
    destination_file_path,
    COUNT(*) AS destination_count

FROM control.file_ingestion_log

GROUP BY destination_file_path

HAVING COUNT(*) > 1;


/* ============================================================================
   11. PRE-REPLAY CONTROL ACCEPTANCE SUMMARY
============================================================================ */

WITH validation_metrics AS
(
    SELECT
        'Customer count' AS validation_name,
        102 AS expected_value,
        COUNT_BIG(*) AS actual_value
    FROM source.customers

    UNION ALL

    SELECT
        'Account count',
        153,
        COUNT_BIG(*)
    FROM source.accounts

    UNION ALL

    SELECT
        'Transaction count',
        1010,
        COUNT_BIG(*)
    FROM source.transactions

    UNION ALL

    SELECT
        'Fee configuration count',
        32,
        COUNT_BIG(*)
    FROM source.fee_configurations

    UNION ALL

    SELECT
        'Active SQL watermarks',
        3,
        COUNT_BIG(*)
    FROM control.ingestion_watermark
    WHERE source_schema = 'source'
      AND is_active = 1

    UNION ALL

    SELECT
        'Original SQL pipeline run preservation',
        3,
        COUNT_BIG(*)
    FROM control.ingestion_watermark
    WHERE source_schema = 'source'
      AND is_active = 1
      AND last_successful_run_id = @sql_run_id

    UNION ALL

    SELECT
        'Total file registrations',
        8,
        COUNT_BIG(*)
    FROM control.file_ingestion_log

    UNION ALL

    SELECT
        'Successful file processing',
        8,
        COUNT_BIG(*)
    FROM control.file_ingestion_log
    WHERE status = 'SUCCEEDED'

    UNION ALL

    SELECT
        'Single processing attempt',
        8,
        COUNT_BIG(*)
    FROM control.file_ingestion_log
    WHERE attempt_count = 1

    UNION ALL

    SELECT
        'Unique source file paths',
        8,
        COUNT(DISTINCT source_file_path)
    FROM control.file_ingestion_log

    UNION ALL

    SELECT
        'Unique destination file paths',
        8,
        COUNT(DISTINCT destination_file_path)
    FROM control.file_ingestion_log

    UNION ALL

    SELECT
        'Original Incremental file run preservation',
        4,
        COUNT_BIG(*)
    FROM control.file_ingestion_log
    WHERE pipeline_run_id = @file_run_id
      AND CHARINDEX(
          '/INCREMENTAL_001/',
          source_file_path
      ) > 0

    UNION ALL

    SELECT
        'Failed file prevention',
        0,
        COUNT_BIG(*)
    FROM control.file_ingestion_log
    WHERE status = 'FAILED'

    UNION ALL

    SELECT
        'Incomplete file prevention',
        0,
        COUNT_BIG(*)
    FROM control.file_ingestion_log
    WHERE status IS NULL
       OR status NOT IN ('SUCCEEDED', 'FAILED')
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

    FROM validation_metrics
)

SELECT
    validation_name,
    expected_value,
    actual_value,
    validation_status,

    COUNT(*) OVER () AS total_checks,

    SUM(
        CASE
            WHEN validation_status = 'PASS'
            THEN 1 ELSE 0
        END
    ) OVER () AS passed_checks,

    SUM(
        CASE
            WHEN validation_status = 'FAIL'
            THEN 1 ELSE 0
        END
    ) OVER () AS failed_checks

FROM validation_results

ORDER BY validation_name;