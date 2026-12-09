-- Project: BankFlow
-- Purpose: Create schema for pipeline control metadata

IF NOT EXISTS (
    SELECT 1
    FROM sys.schemas
    WHERE name = 'control'
)
BEGIN
    EXEC('CREATE SCHEMA control AUTHORIZATION dbo;');
    PRINT 'Control schema created successfully.';
END
ELSE
BEGIN
    PRINT 'Control schema already exists.';
END;