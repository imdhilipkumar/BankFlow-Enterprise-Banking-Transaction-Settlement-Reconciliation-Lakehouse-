# BankFlow - Incremental Ingestion and Idempotency

## 1. Overview

BankFlow implements reliable incremental ingestion from Azure SQL
Database and CSV/JSON source files into ADLS Gen2 using Azure Data
Factory.

The ingestion framework supports:

- Watermark-based incremental loading
- Metadata-driven orchestration
- File-level idempotency
- Failure tracking and retry recovery
- Deterministic file destination paths
- Automated testing and continuous integration

## 2. Azure Data Factory Pipelines

| Pipeline                  | Responsibility                    |
| ------------------------- | --------------------------------- |
| pl_ingest_sql_incremental | Incremental SQL ingestion         |
| pl_ingest_files           | Idempotent CSV and JSON ingestion |

## 3. Watermark-Based Incremental Ingestion

The SQL incremental pipeline processes three source tables:

- customers
- accounts
- transactions

The control.ingestion_watermark table maintains the last
successfully processed timestamp for each source table.

For each execution, records are selected using:

    updated_at > lower_watermark
    AND updated_at <= upper_watermark

The upper watermark is captured before ingestion begins.

The stored watermark advances only after successful data copying.
If ingestion fails, the previous watermark is retained.

### Watermark Validation Results

| Test                                  | Result |
| ------------------------------------- | ------ |
| Initial load of 1,250 records         | Passed |
| Rerun without source changes          | Passed |
| Incremental load of 5 changed records | Passed |
| Watermark preservation during failure | Passed |
| Failure recovery                      | Passed |
| Timestamp precision verification      | Passed |

## 4. File-Level Idempotency

The control.file_ingestion_log table tracks source files,
processing status, attempts, destination paths and error messages.

### File Processing Statuses

| Status      | Description                       |
| ----------- | --------------------------------- |
| PENDING     | File registered but not processed |
| IN_PROGRESS | File processing started           |
| SUCCEEDED   | File successfully ingested        |
| FAILED      | File processing failed            |

### Stored Procedures

- control.usp_register_file
- control.usp_start_file_processing
- control.usp_finish_file_processing

A unique source file path identifies each file.

Previously successful files are skipped. Pending or failed files
are eligible for processing.

Newly registered files use a stable destination based on the
first registration date and file ID.

### Raw File Path Structure

    raw/{format}/{dataset}/
        ingestion_date={date}/
        file_id={file_id}/{filename}

## 5. Failure Recovery Test

A dedicated synthetic CSV test file was used to verify recovery.

| Attempt | Status    | Outcome                                 |
| ------- | --------- | --------------------------------------- |
| 1       | FAILED    | Missing ingestion_date output property  |
| 2       | FAILED    | Source file unavailable                 |
| 3       | SUCCEEDED | File uploaded and successfully ingested |
| Rerun   | SKIPPED   | Previously processed file               |

The final tracking record retained file_id 8 and attempt_count 3.
The successful rerun did not execute the copy activity.

## 6. Design Assumptions and Limitations

- Source file paths are assumed to be immutable.
- Modified files should arrive with new unique source paths.
- Existing historical raw files retain their original paths.
- Interrupted IN_PROGRESS records require operational review
  and controlled recovery.
- File-level idempotency does not replace record-level
  deduplication downstream.

## 7. Automated Testing and Continuous Integration

GitHub Actions executes:

1. Python dependency installation
2. Ruff code quality checks
3. Pytest automated tests
4. Synthetic baseline data generation
5. Exception dataset generation
6. Master data quality validation

### Verification Results

| Metric                         | Result     |
| ------------------------------ | ---------- |
| Automated tests                | 19 passed  |
| Ruff issues                    | 0          |
| Baseline datasets              | 9          |
| Baseline records validated     | 5,890      |
| Exception scenarios validated  | 130        |
| Master data quality validators | 4/4 passed |
| GitHub Actions CI              | Passed     |

The CI workflow runs independently of Azure credentials.
Azure pipeline integration tests are verified separately.

## 8. Technology Stack

- Azure Data Factory
- Azure SQL Database
- Azure Data Lake Storage Gen2
- SQL
- Python 3.12
- Pytest
- Ruff
- GitHub Actions
