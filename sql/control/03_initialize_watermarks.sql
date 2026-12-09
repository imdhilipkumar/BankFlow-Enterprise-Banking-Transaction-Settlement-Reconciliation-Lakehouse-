-- Project: BankFlow
-- Purpose: Initialize incremental ingestion watermarks

INSERT INTO control.ingestion_watermark
(
    source_schema,
    source_table,
    watermark_column,
    last_watermark
)
SELECT
    'source',
    src.source_table,
    'updated_at',
    CAST('1900-01-01T00:00:00.000' AS DATETIME2(3))
FROM
(
    VALUES
        ('customers'),
        ('accounts'),
        ('transactions')
) AS src(source_table)
WHERE NOT EXISTS
(
    SELECT 1
    FROM control.ingestion_watermark AS wm
    WHERE wm.source_schema = 'source'
      AND wm.source_table = src.source_table
);

PRINT 'Watermark initialization completed.';