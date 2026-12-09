-- Project: BankFlow
-- Purpose: Create incremental ingestion watermark control table

IF OBJECT_ID('control.ingestion_watermark', 'U') IS NULL
BEGIN

    CREATE TABLE control.ingestion_watermark
    (
        source_schema VARCHAR(128) NOT NULL,
        source_table VARCHAR(128) NOT NULL,
        watermark_column VARCHAR(128) NOT NULL,

        last_watermark DATETIME2(3) NOT NULL,

        last_successful_run_id VARCHAR(100) NULL,
        last_successful_run_at DATETIME2(3) NULL,

        is_active BIT NOT NULL
            DEFAULT (1),

        created_at DATETIME2(3) NOT NULL
            DEFAULT SYSUTCDATETIME(),

        updated_at DATETIME2(3) NOT NULL
            DEFAULT SYSUTCDATETIME(),

        CONSTRAINT PK_ingestion_watermark
            PRIMARY KEY (source_schema, source_table)
    );

    PRINT 'Ingestion watermark table created successfully.';

END
ELSE
BEGIN

    PRINT 'Ingestion watermark table already exists.';

END;