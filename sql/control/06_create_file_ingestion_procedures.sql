CREATE   PROCEDURE control.usp_register_file
    @dataset_name VARCHAR(100),
    @source_file_path NVARCHAR(700)
AS
BEGIN
    SET NOCOUNT ON;

    INSERT INTO control.file_ingestion_log (
        dataset_name,
        source_file_path,
        status
    )
    SELECT
        @dataset_name,
        @source_file_path,
        'PENDING'
    WHERE NOT EXISTS (
        SELECT 1
        FROM control.file_ingestion_log
            WITH (UPDLOCK, HOLDLOCK)
        WHERE source_file_path = @source_file_path
    );

    SELECT
        file_id,
        dataset_name,
        source_file_path,
        status,
        attempt_count,
        CONVERT(CHAR(10), first_seen_at, 23)
            AS ingestion_date
    FROM control.file_ingestion_log
    WHERE source_file_path = @source_file_path;
END;

GO

CREATE   PROCEDURE control.usp_start_file_processing
    @source_file_path NVARCHAR(700),
    @pipeline_run_id VARCHAR(64)
AS
BEGIN
    SET NOCOUNT ON;

    UPDATE control.file_ingestion_log
    SET
        status = 'IN_PROGRESS',
        attempt_count = attempt_count + 1,
        pipeline_run_id = @pipeline_run_id,
        started_at = SYSUTCDATETIME(),
        completed_at = NULL,
        error_message = NULL,
        updated_at = SYSUTCDATETIME()
    WHERE source_file_path = @source_file_path
        AND status IN ('PENDING', 'FAILED');

    SELECT @@ROWCOUNT AS should_process;
END;

GO

CREATE   PROCEDURE control.usp_finish_file_processing
    @source_file_path NVARCHAR(700),
    @pipeline_run_id VARCHAR(64),
    @final_status VARCHAR(20),
    @destination_file_path NVARCHAR(700) = NULL,
    @error_message NVARCHAR(4000) = NULL
AS
BEGIN
    SET NOCOUNT ON;

    IF @final_status IS NULL
        OR @final_status NOT IN ('SUCCEEDED', 'FAILED')
        THROW 50010, 'Invalid final status.', 1;

    IF @final_status = 'SUCCEEDED'
        AND @destination_file_path IS NULL
        THROW 50011, 'Destination path is required.', 1;

    UPDATE control.file_ingestion_log
    SET
        status = @final_status,
        destination_file_path =
            CASE WHEN @final_status = 'SUCCEEDED'
                THEN @destination_file_path
                ELSE NULL
            END,
        error_message =
            CASE WHEN @final_status = 'FAILED'
                THEN @error_message
                ELSE NULL
            END,
        completed_at = SYSUTCDATETIME(),
        updated_at = SYSUTCDATETIME()
    WHERE source_file_path = @source_file_path
        AND pipeline_run_id = @pipeline_run_id
        AND status = 'IN_PROGRESS';

    IF @@ROWCOUNT = 0
    BEGIN
        IF NOT EXISTS (
            SELECT 1
            FROM control.file_ingestion_log
            WHERE source_file_path = @source_file_path
                AND pipeline_run_id = @pipeline_run_id
                AND status = @final_status
                AND (
                    @final_status = 'FAILED'
                    OR destination_file_path = @destination_file_path
                )
        )
            THROW 50012, 'File status or run ID conflict.', 1;
    END;
END;

GO
