-- BankFlow: Safe watermark advancement
-- Execute only after successful data ingestion.

CREATE OR ALTER PROCEDURE control.usp_update_watermark
    @source_schema VARCHAR(128),
    @source_table VARCHAR(128),
    @lower_watermark DATETIME2(3),
    @upper_watermark DATETIME2(3),
    @pipeline_run_id VARCHAR(100)
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    -- 1. Validate input parameters
    IF @source_schema IS NULL
       OR @source_table IS NULL
       OR @lower_watermark IS NULL
       OR @upper_watermark IS NULL
       OR @pipeline_run_id IS NULL
       OR LEN(TRIM(@pipeline_run_id)) = 0
    BEGIN
        THROW 50001, 'Required parameters are missing.', 1;
    END;

    -- 2. Prevent backward or unchanged watermark
    IF @upper_watermark <= @lower_watermark
    BEGIN
        THROW 50002, 'Upper watermark must exceed lower watermark.', 1;
    END;

    BEGIN TRY
        BEGIN TRANSACTION;

        -- 3. Handle retry of an already committed update
        IF EXISTS (
            SELECT 1
            FROM control.ingestion_watermark
                WITH (UPDLOCK, HOLDLOCK)
            WHERE source_schema = @source_schema
              AND source_table = @source_table
              AND last_watermark = @upper_watermark
              AND last_successful_run_id = @pipeline_run_id
              AND is_active = 1
        )
        BEGIN
            COMMIT TRANSACTION;
            RETURN;
        END;

        -- 4. Atomically advance the watermark
        UPDATE control.ingestion_watermark
        SET
            last_watermark = @upper_watermark,
            last_successful_run_id = @pipeline_run_id,
            last_successful_run_at = SYSUTCDATETIME(),
            updated_at = SYSUTCDATETIME()
        WHERE source_schema = @source_schema
          AND source_table = @source_table
          AND last_watermark = @lower_watermark
          AND is_active = 1;

        -- 5. Reject missing or conflicting records
        IF @@ROWCOUNT <> 1
        BEGIN
            THROW 50003, 'Watermark update conflict or inactive source.', 1;
        END;

        COMMIT TRANSACTION;

    END TRY
    BEGIN CATCH

        IF XACT_STATE() <> 0
            ROLLBACK TRANSACTION;

        THROW;

    END CATCH;
END;
GO