
-- ============================================================
-- Project: BankFlow
-- Script: 03_create_transactions.sql
-- Purpose: Create banking transaction source table
-- Database Engine: Azure SQL Database (T-SQL)
-- ============================================================

IF OBJECT_ID(N'source.transactions', N'U') IS NULL
BEGIN
    CREATE TABLE [source].[transactions]
    (
        transaction_id VARCHAR(30) NOT NULL,
        source_account_id VARCHAR(20) NOT NULL,
        destination_account_id VARCHAR(20) NOT NULL,
        provider_id VARCHAR(20) NOT NULL,
        provider_payment_ref VARCHAR(50) NOT NULL,
        amount_minor BIGINT NOT NULL,
        currency CHAR(3) NOT NULL,
        payment_channel VARCHAR(20) NOT NULL,
        initiated_at DATETIME2(3) NOT NULL,
        source_system VARCHAR(30) NOT NULL,
        updated_at DATETIME2(3) NOT NULL,

        CONSTRAINT PK_transactions
            PRIMARY KEY (transaction_id),

        CONSTRAINT FK_transactions_source_account
            FOREIGN KEY (source_account_id)
            REFERENCES [source].[accounts] (account_id),

        CONSTRAINT FK_transactions_destination_account
            FOREIGN KEY (destination_account_id)
            REFERENCES [source].[accounts] (account_id),

        CONSTRAINT UQ_transactions_provider_payment
            UNIQUE (provider_id, provider_payment_ref),

        CONSTRAINT CK_transactions_amount
            CHECK (amount_minor > 0),

        CONSTRAINT CK_transactions_currency
            CHECK (currency = 'INR'),

        CONSTRAINT CK_transactions_payment_channel
            CHECK (payment_channel IN (
                'UPI', 'CARD', 'NET_BANKING', 'WALLET'
            )),

        CONSTRAINT CK_transactions_source_system
            CHECK (source_system IN (
                'MOBILE_BANKING',
                'INTERNET_BANKING',
                'MERCHANT_GATEWAY'
            )),

        CONSTRAINT CK_transactions_timestamp
            CHECK (updated_at >= initiated_at),

        CONSTRAINT CK_transactions_required_text
            CHECK (
                LEN(TRIM(transaction_id)) > 0
                AND LEN(TRIM(provider_id)) > 0
                AND LEN(TRIM(provider_payment_ref)) > 0
            )
    );
END;
GO

-- Index for sender account joins
IF NOT EXISTS (
    SELECT 1
    FROM sys.indexes
    WHERE name = N'IX_transactions_source_account'
      AND object_id = OBJECT_ID(N'source.transactions')
)
BEGIN
    CREATE NONCLUSTERED INDEX IX_transactions_source_account
    ON [source].[transactions] (source_account_id);
END;
GO

-- Index for receiver account joins
IF NOT EXISTS (
    SELECT 1
    FROM sys.indexes
    WHERE name = N'IX_transactions_destination_account'
      AND object_id = OBJECT_ID(N'source.transactions')
)
BEGIN
    CREATE NONCLUSTERED INDEX IX_transactions_destination_account
    ON [source].[transactions] (destination_account_id);
END;
GO

-- Index for incremental data extraction
IF NOT EXISTS (
    SELECT 1
    FROM sys.indexes
    WHERE name = N'IX_transactions_updated_at'
      AND object_id = OBJECT_ID(N'source.transactions')
)
BEGIN
    CREATE NONCLUSTERED INDEX IX_transactions_updated_at
    ON [source].[transactions] (updated_at, transaction_id);
END;
GO
