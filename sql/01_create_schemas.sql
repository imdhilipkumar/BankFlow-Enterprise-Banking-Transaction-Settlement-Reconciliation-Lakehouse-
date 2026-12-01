
-- ============================================================
-- Project: BankFlow
-- Script: 01_create_schemas.sql
-- Purpose: Initialize source and serving database schemas
-- Database Engine: Azure SQL Database (T-SQL)
-- ============================================================

-- Create the source schema if it does not exist
IF SCHEMA_ID(N'source') IS NULL
BEGIN
    EXEC(N'CREATE SCHEMA [source] AUTHORIZATION [dbo];');
END;
GO

-- Create the serving schema if it does not exist
IF SCHEMA_ID(N'serving') IS NULL
BEGIN
    EXEC(N'CREATE SCHEMA [serving] AUTHORIZATION [dbo];');
END;
GO

-- Verify the created schemas
SELECT
    schema_id,
    name AS schema_name
FROM sys.schemas
WHERE name IN (N'source', N'serving');
GO
