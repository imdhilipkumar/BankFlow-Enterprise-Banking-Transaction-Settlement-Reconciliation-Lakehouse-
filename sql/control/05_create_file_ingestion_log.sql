-- BankFlow - File ingestion control table

CREATE TABLE control.file_ingestion_log
(
    file_id BIGINT IDENTITY(1,1) PRIMARY KEY,

    dataset_name VARCHAR(100) NOT NULL,
    source_file_path NVARCHAR(700)
        COLLATE Latin1_General_100_BIN2 NOT NULL UNIQUE,
    destination_file_path NVARCHAR(700) NULL,

    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',

    attempt_count INT NOT NULL DEFAULT 0,

    pipeline_run_id VARCHAR(64) NULL,

    first_seen_at DATETIME2(3) NOT NULL
        DEFAULT SYSUTCDATETIME(),

    started_at DATETIME2(3) NULL,
    completed_at DATETIME2(3) NULL,

    error_message NVARCHAR(4000) NULL,

    updated_at DATETIME2(3) NOT NULL
        DEFAULT SYSUTCDATETIME(),

    CONSTRAINT CK_file_ingestion_status
        CHECK (
            status IN (
                'PENDING',
                'IN_PROGRESS',
                'SUCCEEDED',
                'FAILED'
            )
        ),

    CONSTRAINT CK_file_ingestion_attempt_count
        CHECK (attempt_count >= 0)
);