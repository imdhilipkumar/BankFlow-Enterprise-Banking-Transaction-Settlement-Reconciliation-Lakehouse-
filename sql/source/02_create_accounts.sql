
-- ============================================================
-- Project: BankFlow
-- Script: 02_create_accounts.sql
-- Purpose: Create bank account master source table
-- Database Engine: Azure SQL Database (T-SQL)
-- ============================================================

IF OBJECT_ID(N'source.accounts', N'U') IS NULL
BEGIN
    CREATE TABLE [source].[accounts]
    (
        account_id VARCHAR(20) NOT NULL,
        customer_id VARCHAR(20) NOT NULL,
        account_type VARCHAR(20) NOT NULL,
        currency CHAR(3) NOT NULL,
        account_status VARCHAR(10) NOT NULL,
        opened_at DATETIME2(3) NOT NULL,
        updated_at DATETIME2(3) NOT NULL,

        CONSTRAINT PK_accounts
            PRIMARY KEY (account_id),

        CONSTRAINT FK_accounts_customers
            FOREIGN KEY (customer_id)
            REFERENCES [source].[customers] (customer_id),

        CONSTRAINT CK_accounts_account_type
            CHECK (account_type IN (
                'SAVINGS', 'CURRENT', 'CREDIT_CARD'
            )),

        CONSTRAINT CK_accounts_currency
            CHECK (currency = 'INR'),

        CONSTRAINT CK_accounts_account_status
            CHECK (account_status IN (
                'ACTIVE', 'INACTIVE', 'BLOCKED', 'CLOSED'
            )),

        CONSTRAINT CK_accounts_timestamp
            CHECK (updated_at >= opened_at),

        CONSTRAINT CK_accounts_required_text
            CHECK (
                LEN(TRIM(account_id)) > 0
                AND LEN(TRIM(customer_id)) > 0
            )
    );
END;
GO

-- Index for customer-account joins
IF NOT EXISTS (
    SELECT 1
    FROM sys.indexes
    WHERE name = N'IX_accounts_customer_id'
      AND object_id = OBJECT_ID(N'source.accounts')
)
BEGIN
    CREATE NONCLUSTERED INDEX IX_accounts_customer_id
    ON [source].[accounts] (customer_id);
END;
GO

-- Index for incremental data extraction
IF NOT EXISTS (
    SELECT 1
    FROM sys.indexes
    WHERE name = N'IX_accounts_updated_at'
      AND object_id = OBJECT_ID(N'source.accounts')
)
BEGIN
    CREATE NONCLUSTERED INDEX IX_accounts_updated_at
    ON [source].[accounts] (updated_at, account_id);
END;
GO
