# BankFlow - Bronze Layer Ingestion

## 1. Overview

The Bronze layer ingests source datasets from Azure Data Lake
Storage Gen2 into external Delta tables using Azure Databricks
and PySpark.

The implementation preserves source records and adds ingestion
metadata to support traceability, auditing and downstream processing.

## 2. Technology Stack

- Azure Data Factory
- Azure Data Lake Storage Gen2
- Azure Databricks
- Apache Spark
- PySpark
- Delta Lake
- Unity Catalog
- Azure Managed Identity

## 3. Data Flow

1. Azure Data Factory extracts source data.
2. Source files land in the ADLS Raw layer.
3. Databricks reads Parquet, CSV and JSON files.
4. Source structure and ingestion metadata are validated.
5. Bronze metadata columns are added.
6. Unprocessed source files are identified.
7. Records are persisted as external Delta tables.
8. Stored records are reconciled against Raw records.

## 4. Source Datasets

| Dataset | Format | Raw Records | Bronze Records |
|---|---|---:|---:|
| customers | Parquet | 100 | 100 |
| accounts | Parquet | 150 | 150 |
| transactions | Parquet | 1005 | 1005 |
| fee_configurations | Parquet | 32 | 32 |
| settlements | CSV | 896 | 896 |
| settlement_batches | CSV | 648 | 648 |
| payment_events | JSON | 3000 | 3000 |
| transaction_adjustments | JSON | 50 | 50 |
| payment_providers | JSON | 4 | 4 |
| **Total** | | **5885** | **5885** |

Ingestion date for the validated dataset: 2026-12-23.

## 5. Bronze Metadata

Each dataset is enriched with six technical metadata columns.

| Column | Purpose |
|---|---|
| _source_file_path | Original source file location |
| _source_system | Originating source system |
| _source_format | Original file format |
| _dataset_name | Logical dataset name |
| _bronze_batch_id | Unique Bronze ingestion batch identifier |
| _bronze_processed_at | Bronze processing timestamp |

Existing ingestion_date, run_id and file_id partition columns
are preserved where applicable.

## 6. Delta Lake Implementation

Each dataset is persisted as an independent external Delta table
registered in Unity Catalog.

Storage structure:

- bronze/customers/
- bronze/accounts/
- bronze/transactions/
- bronze/fee_configurations/
- bronze/settlements/
- bronze/settlement_batches/
- bronze/payment_events/
- bronze/transaction_adjustments/
- bronze/payment_providers/

Delta Lake provides transactional consistency, schema enforcement,
table versioning and transaction history.

Each table maintains its own Delta transaction log.

## 7. Idempotent Ingestion

File-level idempotency prevents previously processed source files
from being ingested again during repeated executions.

The implementation uses the following logic.

1. Check whether the target Delta table exists.
2. Create the table during initial ingestion.
3. Retrieve previously processed source file paths.
4. Perform a left anti join using _source_file_path.
5. Append records belonging to unseen source files.
6. Skip the write when no new source files are available.

This implementation assumes immutable source file paths and
a single ingestion writer.

Business-key deduplication is handled separately in the Silver layer.

## 8. Initial Ingestion Results

The transactions table was created independently first.

| Metric | Result |
|---|---:|
| Initial transaction records | 1005 |
| Remaining tables created | 8 |
| Additional records inserted | 4880 |
| Total Bronze tables | 9 |
| Total persisted records | 5885 |

## 9. Idempotency Test Results

The notebook was executed again against the same source files.

| Metric | Result |
|---|---:|
| Total datasets | 9 |
| Incoming records | 5885 |
| Inserted records | 0 |
| Skipped records | 5885 |
| Tables created | 0 |
| Tables appended | 0 |
| Tables skipped | 9 |
| Final stored records | 5885 |

All nine Delta tables remained at version 0.

Result: PASSED

Repeated execution against identical source files produced
no additional Bronze records.

## 10. Validation Results

| Validation | Result |
|---|---|
| Raw dataset validation | PASS |
| Metadata completeness | PASS |
| Record count reconciliation | PASS |
| Delta format validation | PASS |
| Storage location validation | PASS |
| Duplicate ingestion prevention | PASS |
| Unchanged Delta versions on rerun | PASS |

All nine datasets passed the implemented validation checks.

## 11. Transaction History Preservation

The transactions dataset contains 1005 records representing
1000 distinct transaction IDs.

Five additional records were introduced through an incremental
update test.

The Bronze layer preserves these historical records to support
source traceability and downstream latest-record selection.

## 12. Security and Authentication

- Managed Identity authentication
- Unity Catalog storage credentials
- External location configuration
- Azure role-based access control

## 13. Current Limitations and Planned Enhancements

- Parameterize the ingestion date.
- Externalize environment-specific configurations.
- Test incremental ingestion with newly arriving files.
- Replace fixed test assertions before scheduled execution.
- Implement persistent ingestion audit logging.
- Integrate Databricks execution with ADF orchestration.
- Implement Silver data quality and quarantine processing.

## 14. Implementation Reference

[Bronze ingestion notebook](../notebooks/01_bronze/01_bronze_ingestion.py)