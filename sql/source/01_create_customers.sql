
-- ============================================================
-- Project: BankFlow
-- Script: 01_create_customers.sql
-- Purpose: Create customer master source table
-- Database Engine: Azure SQL Database (T-SQL)
-- ============================================================

IF OBJECT_ID(N'source.customers', N'U') IS NULL
BEGIN
    CREATE TABLE [source].[customers]
    (
        customer_id VARCHAR(20) NOT NULL,
        name NVARCHAR(100) NOT NULL,
        city NVARCHAR(100) NOT NULL,
        kyc_status VARCHAR(10) NOT NULL,
        customer_status VARCHAR(10) NOT NULL,
        created_at DATETIME2(3) NOT NULL,
        updated_at DATETIME2(3) NOT NULL,

        CONSTRAINT PK_customers
            PRIMARY KEY (customer_id),

        CONSTRAINT CK_customers_kyc_status
            CHECK (kyc_status IN (
                'VERIFIED', 'PENDING', 'REJECTED'
            )),

        CONSTRAINT CK_customers_customer_status
            CHECK (customer_status IN (
                'ACTIVE', 'INACTIVE', 'BLOCKED'
            )),

        CONSTRAINT CK_customers_timestamp
            CHECK (updated_at >= created_at),

        CONSTRAINT CK_customers_required_text
            CHECK (
                LEN(TRIM(customer_id)) > 0
                AND LEN(TRIM(name)) > 0
                AND LEN(TRIM(city)) > 0
            )
    );
END;
GO

-- Index for incremental data extraction
IF NOT EXISTS (
    SELECT 1
    FROM sys.indexes
    WHERE name = N'IX_customers_updated_at'
      AND object_id = OBJECT_ID(N'source.customers')
)
BEGIN
    CREATE NONCLUSTERED INDEX IX_customers_updated_at
    ON [source].[customers] (updated_at, customer_id);
END;
GO
