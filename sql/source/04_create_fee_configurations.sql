
-- ============================================================
-- Project: BankFlow
-- Script: 04_create_fee_configurations.sql
-- Purpose: Create historical payment provider fee rules
-- Database Engine: Azure SQL Database (T-SQL)
-- ============================================================

IF OBJECT_ID(N'source.fee_configurations', N'U') IS NULL
BEGIN
    CREATE TABLE [source].[fee_configurations]
    (
        fee_config_id VARCHAR(30) NOT NULL,
        provider_id VARCHAR(20) NOT NULL,
        channel VARCHAR(20) NOT NULL,
        currency CHAR(3) NOT NULL,
        fee_type VARCHAR(20) NOT NULL,
        rate_bps INT NOT NULL,
        fixed_fee_minor BIGINT NOT NULL,
        min_fee_minor BIGINT NULL,
        max_fee_minor BIGINT NULL,
        effective_from DATETIME2(3) NOT NULL,
        effective_to DATETIME2(3) NULL,

        CONSTRAINT PK_fee_configurations
            PRIMARY KEY (fee_config_id),

        CONSTRAINT UQ_fee_configurations_version
            UNIQUE (
                provider_id,
                channel,
                currency,
                effective_from
            ),

        CONSTRAINT CK_fee_configurations_channel
            CHECK (channel IN (
                'UPI', 'CARD', 'NET_BANKING', 'WALLET'
            )),

        CONSTRAINT CK_fee_configurations_currency
            CHECK (currency = 'INR'),

        CONSTRAINT CK_fee_configurations_fee_type
            CHECK (fee_type IN (
                'PERCENTAGE', 'FIXED', 'COMBINED'
            )),

        CONSTRAINT CK_fee_configurations_rate
            CHECK (rate_bps BETWEEN 0 AND 10000),

        CONSTRAINT CK_fee_configurations_fixed_fee
            CHECK (fixed_fee_minor >= 0),

        CONSTRAINT CK_fee_configurations_min_fee
            CHECK (
                min_fee_minor IS NULL
                OR min_fee_minor >= 0
            ),

        CONSTRAINT CK_fee_configurations_max_fee
            CHECK (
                max_fee_minor IS NULL
                OR max_fee_minor >= 0
            ),

        CONSTRAINT CK_fee_configurations_fee_limits
            CHECK (
                min_fee_minor IS NULL
                OR max_fee_minor IS NULL
                OR min_fee_minor <= max_fee_minor
            ),

        CONSTRAINT CK_fee_configurations_fee_components
            CHECK (
                (fee_type = 'PERCENTAGE'
                    AND fixed_fee_minor = 0)
                OR
                (fee_type = 'FIXED'
                    AND rate_bps = 0)
                OR
                (fee_type = 'COMBINED')
            ),

        CONSTRAINT CK_fee_configurations_effective_period
            CHECK (
                effective_to IS NULL
                OR effective_to > effective_from
            ),

        CONSTRAINT CK_fee_configurations_required_text
            CHECK (
                LEN(TRIM(fee_config_id)) > 0
                AND LEN(TRIM(provider_id)) > 0
            )
    );
END;
GO

-- Allow only one open-ended fee rule per
-- provider, channel and currency
IF NOT EXISTS (
    SELECT 1
    FROM sys.indexes
    WHERE name = N'UX_fee_configurations_current'
      AND object_id = OBJECT_ID(
          N'source.fee_configurations'
      )
)
BEGIN
    CREATE UNIQUE NONCLUSTERED INDEX
        UX_fee_configurations_current
    ON [source].[fee_configurations]
    (
        provider_id,
        channel,
        currency
    )
    WHERE effective_to IS NULL;
END;
GO
