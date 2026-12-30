# BankFlow — Ingestion Replay and Idempotency Validation

> Controlled replay validation for incremental Azure SQL and file-based ingestion pipelines.

![Validation](https://img.shields.io/badge/Validation-Passed-brightgreen)
![Idempotency](https://img.shields.io/badge/Ingestion%20Idempotency-Verified-brightgreen)
![Checks](https://img.shields.io/badge/Automated%20Checks-64%2F64-blue)

## 1. Overview

BankFlow implements incremental ingestion using Azure Data Factory,
Azure SQL Database and Azure Data Lake Storage Gen2.

This validation evaluates whether replaying an already processed
incremental delivery introduces duplicate data, modifies existing Raw
files or changes successful ingestion control records.

The controlled replay was performed using the same source data,
delivery directories and pipeline parameters as the original
incremental ingestion.

Both ingestion pipelines completed successfully without executing
additional Copy activities.

## 2. Validation Summary

| Property                           | Value             |
| ---------------------------------- | ----------------- |
| Project                            | BankFlow          |
| Delivery ID                        | `INCREMENTAL_001` |
| Business date                      | 2026-12-29        |
| Original ingestion date            | 2026-12-30        |
| Baseline ingestion date            | 2026-12-23        |
| Replay execution date              | 2026-12-30        |
| Incremental datasets               | 7                 |
| Incremental business records       | 49                |
| Automated replay validation checks | 64                |
| Passed checks                      | 64                |
| Failed checks                      | 0                 |
| Pass percentage                    | 100%              |
| Final acceptance                   | **PASSED**        |

## 3. Validation Objectives

The controlled replay evaluates the following engineering requirements.

- Prevent duplicate ingestion of previously processed SQL records.
- Prevent duplicate registration of successfully processed files.
- Preserve existing SQL watermarks.
- Preserve original successful ingestion run identifiers.
- Preserve original file processing timestamps.
- Prevent unnecessary file processing attempts.
- Prevent additional Raw file creation.
- Detect modifications to existing Raw files.
- Verify ingestion control table consistency.
- Maintain traceable execution evidence.

## 4. Technology Stack

| Component          | Responsibility                                   |
| ------------------ | ------------------------------------------------ |
| Azure Data Factory | Pipeline orchestration and conditional ingestion |
| Azure SQL Database | Source data and ingestion control tables         |
| ADLS Gen2          | Raw data storage                                 |
| Azure Databricks   | Incremental Raw dataset validation               |
| PySpark            | Schema and business rule validation              |
| Azure CLI          | Storage metadata retrieval                       |
| PowerShell         | Inventory capture and metadata comparison        |
| Git and GitHub     | Source control and validation documentation      |

## 5. Incremental Delivery Coverage

The incremental delivery contained seven datasets across three
physical file formats.

| Dataset                 | Source format | Records | File size (bytes) |
| ----------------------- | ------------- | ------: | ----------------: |
| customers               | Parquet       |       3 |             1,535 |
| accounts                | Parquet       |       3 |             1,548 |
| transactions            | Parquet       |      10 |             2,819 |
| settlements             | CSV           |       1 |               343 |
| settlement_batches      | CSV           |       1 |               293 |
| payment_events          | JSON          |      30 |             7,911 |
| transaction_adjustments | JSON          |       1 |               303 |
| **Total**               |               |  **49** |        **14,752** |

### Financial control totals

| Financial metric                    | Amount (INR) |
| ----------------------------------- | -----------: |
| Total incremental transaction value |    17,000.00 |
| Successful payment value            |    15,600.00 |
| Failed payment value                |     1,400.00 |
| Historical gross settlement         |     5,314.70 |
| Historical settlement fee           |       106.29 |
| Historical net settlement           |     5,208.41 |
| Completed historical refund         |       335.69 |

The original incremental Raw delivery passed 220 validation checks
before the controlled replay.

### Original delivery evidence

- [Incremental dataset reconciliation](evidence/day_10/10_06_01_incremental_raw_dataset_reconciliation.png)
- [Incremental Raw validation results](evidence/day_10/10_06_02_incremental_raw_validation_220_checks.png)

## 6. Idempotency Design

BankFlow implements separate replay protection mechanisms for
SQL-based and file-based ingestion.

### 6.1 SQL Watermark-Based Ingestion

Pipeline: `pl_ingest_sql_incremental`

Control table: `control.ingestion_watermark`

The SQL ingestion pipeline retrieves the previously successful
watermark and the maximum available source update timestamp for
each configured source table.

Data extraction is performed only when the upper watermark is
greater than the lower watermark.

The extraction window follows the condition below.

```sql
WHERE updated_at > @lower_watermark
  AND updated_at <= @upper_watermark
```

The lower boundary is exclusive and the upper boundary is inclusive.

The watermark update procedure executes only after successful
completion of the Copy activity.

```mermaid
flowchart TD
    A[Start SQL Ingestion] --> B[Read Lower Watermark]
    B --> C[Read Upper Watermark]
    C --> D{Upper greater than Lower?}
    D -->|Yes| E[Copy Incremental Records]
    D -->|No| F[Skip Data Extraction]
    E -->|Succeeded| G[Update Watermark]
    E -->|Failed| H[Preserve Existing Watermark]
    F --> I[Complete Table Evaluation]
    G --> I

    style F fill:#166534,color:#ffffff
    style G fill:#166534,color:#ffffff
    style H fill:#991b1b,color:#ffffff
```

When no newer source records are available, the pipeline skips
both data extraction and watermark modification.

### 6.2 File-Based Ingestion

Pipeline: `pl_ingest_files`

Control table: `control.file_ingestion_log`

File ingestion uses the complete source file path as the file
registration identity.

The following stored procedures manage the file processing lifecycle.

| Stored procedure                     | Responsibility                                       |
| ------------------------------------ | ---------------------------------------------------- |
| `control.usp_register_file`          | Register new files and return existing registrations |
| `control.usp_start_file_processing`  | Determine processing eligibility                     |
| `control.usp_finish_file_processing` | Record successful or failed completion               |

The registration procedure checks for existing source paths before
creating a new registration.

The processing procedure restricts eligibility to files with the
following statuses.

```sql
WHERE source_file_path = @source_file_path
  AND status IN ('PENDING', 'FAILED')
```

The procedure returns the number of affected records using
`@@ROWCOUNT` as `should_process`.

| Existing status | Expected should_process | Action  |
| --------------- | ----------------------: | ------- |
| PENDING         |                       1 | Process |
| FAILED          |                       1 | Retry   |
| IN_PROGRESS     |                       0 | Skip    |
| SUCCEEDED       |                       0 | Skip    |

Azure Data Factory evaluates the returned processing eligibility
before executing the Copy activity.

```mermaid
flowchart TD
    A[Receive Source File] --> B[Register File]
    B --> C{Existing Registration?}
    C -->|Yes| D[Return Existing File ID]
    C -->|No| E[Create Registration]
    D --> F[Check Processing Eligibility]
    E --> F
    F --> G{Should Process?}
    G -->|Yes| H[Copy File to Raw]
    G -->|No| I[Skip Processing]
    H -->|Succeeded| J[Mark SUCCEEDED]
    H -->|Failed| K[Mark FAILED]
    I --> L[Complete File Evaluation]
    J --> L

    style I fill:#166534,color:#ffffff
    style J fill:#166534,color:#ffffff
    style K fill:#991b1b,color:#ffffff
```

Successfully processed files retain their existing registration,
processing attempt count and completion metadata during replay.

## 7. Controlled Replay Methodology

The replay was performed after the original incremental ingestion
and Raw business validation completed successfully.

The source data and delivery directories remained unchanged during
the controlled test.

| Sequence | Validation activity                         | Result |
| -------: | ------------------------------------------- | ------ |
|        1 | Capture pre-replay SQL control state        | PASS   |
|        2 | Capture pre-replay Raw storage inventory    | PASS   |
|        3 | Inspect pipeline and stored procedure logic | PASS   |
|        4 | Replay SQL incremental ingestion            | PASS   |
|        5 | Replay file-based ingestion                 | PASS   |
|        6 | Capture post-replay Raw storage inventory   | PASS   |
|        7 | Compare physical file metadata              | PASS   |
|        8 | Validate post-replay SQL control state      | PASS   |
|        9 | Evaluate final acceptance criteria          | PASS   |

## 8. Pipeline Execution History

### 8.1 Pipeline Run Identifiers

| Pipeline                    | Execution | Pipeline run ID                        |
| --------------------------- | --------- | -------------------------------------- |
| `pl_ingest_sql_incremental` | Original  | `3129b78f-ba79-4e19-a17b-1e51f710b9e0` |
| `pl_ingest_sql_incremental` | Replay    | `116c9b84-e77a-4eb0-b6b3-541833901646` |
| `pl_ingest_files`           | Original  | `18afd843-c263-491b-a0ab-577445b99c19` |
| `pl_ingest_files`           | Replay    | `9089b075-a4a6-4deb-80cc-f9536601b2fa` |

Each replay generated a new Azure Data Factory pipeline run ID.

The original successful ingestion identifiers remained unchanged
inside the SQL control tables.

### 8.2 Pipeline Execution Comparison

| Metric                       | SQL ingestion | File ingestion |
| ---------------------------- | ------------: | -------------: |
| Original execution duration  |        2m 57s |         3m 55s |
| Replay execution duration    |        1m 30s |         1m 20s |
| Replay activities            |            10 |             13 |
| Successful replay activities |            10 |             13 |
| Failed replay activities     |             0 |              0 |
| Replay Copy activities       |             0 |              0 |
| Pipeline status              |     SUCCEEDED |      SUCCEEDED |

Execution durations represent the observed test runs and should
not be interpreted as production performance benchmarks.

## 9. SQL Pipeline Replay Validation

The SQL pipeline evaluated all three incremental source tables.

| Activity                      | Expected executions | Actual executions | Status   |
| ----------------------------- | ------------------: | ----------------: | -------- |
| `fe_incremental_tables`       |                   1 |                 1 | PASS     |
| `lkp_lower_watermark`         |                   3 |                 3 | PASS     |
| `lkp_upper_watermark`         |                   3 |                 3 | PASS     |
| `if_new_data_available`       |                   3 |                 3 | PASS     |
| `copy_sql_incremental_to_raw` |                   0 |                 0 | PASS     |
| `sp_update_watermark`         |                   0 |                 0 | PASS     |
| **Total**                     |              **10** |            **10** | **PASS** |

The existing watermarks matched the maximum source update
timestamps. No incremental extraction was necessary.

### Execution evidence

- [SQL replay pipeline success](evidence/day_10/10_07_03_sql_replay_pipeline_success.png)
- [SQL replay activity details](evidence/day_10/10_07_04_sql_replay_activity_details.png)

## 10. File Pipeline Replay Validation

All four previously processed incremental files were evaluated
using their existing source file paths.

| Activity                    | Expected executions | Actual executions | Status   |
| --------------------------- | ------------------: | ----------------: | -------- |
| `fe_source_files`           |                   1 |                 1 | PASS     |
| `lkp_register_file`         |                   4 |                 4 | PASS     |
| `lkp_start_file_processing` |                   4 |                 4 | PASS     |
| `if_should_process_file`    |                   4 |                 4 | PASS     |
| `copy_files_to_raw`         |                   0 |                 0 | PASS     |
| `sp_mark_file_success`      |                   0 |                 0 | PASS     |
| `sp_mark_file_failed`       |                   0 |                 0 | PASS     |
| `fail_file_ingestion`       |                   0 |                 0 | PASS     |
| **Total**                   |              **13** |            **13** | **PASS** |

The existing successful registrations prevented additional file
processing.

### Execution evidence

- [File replay pipeline success](evidence/day_10/10_07_05_file_replay_pipeline_success.png)
- [File replay activity details](evidence/day_10/10_07_06_file_replay_activity_details.png)

## 11. Raw Storage Inventory Validation

### 11.1 Inventory Capture

Raw storage metadata was captured before and after both pipeline
replays using Azure CLI and PowerShell.

The inventory included all files under the Raw storage directory.

The comparison evaluated the following metadata attributes.

| Attribute         | Validation purpose                          |
| ----------------- | ------------------------------------------- |
| `file_path`       | Detect additional, deleted or renamed files |
| `file_size_bytes` | Detect file size changes                    |
| `etag`            | Detect changes to stored object versions    |
| `last_modified`   | Detect modification timestamp changes       |

Inventory capture timestamps and capture phase labels were excluded
from file metadata equality checks.

### 11.2 Storage Reconciliation

| Metric            | Before replay | After replay | Difference | Status |
| ----------------- | ------------: | -----------: | ---------: | ------ |
| Total Raw files   |            20 |           20 |          0 | PASS   |
| Total Raw bytes   |     1,297,546 |    1,297,546 |          0 | PASS   |
| Incremental files |             7 |            7 |          0 | PASS   |
| Incremental bytes |        14,752 |       14,752 |          0 | PASS   |

### 11.3 File-Level Preservation

| Validation metric               | Expected | Actual | Status |
| ------------------------------- | -------: | -----: | ------ |
| Unchanged files                 |       20 |     20 | PASS   |
| Added files                     |        0 |      0 | PASS   |
| Deleted files                   |        0 |      0 | PASS   |
| Modified files                  |        0 |      0 | PASS   |
| File size changes               |        0 |      0 | PASS   |
| ETag changes                    |        0 |      0 | PASS   |
| Last modified timestamp changes |        0 |      0 | PASS   |
| Files containing replay run IDs |        0 |      0 | PASS   |

All 20 Raw files retained their original paths, sizes, ETags
and modification timestamps.

### Storage evidence

- [Raw inventory before replay](evidence/day_10/10_07_02_raw_inventory_before_replay.csv)
- [Raw inventory after replay](evidence/day_10/10_07_06_raw_inventory_after_replay.csv)
- [File-level metadata comparison](evidence/day_10/10_07_07_raw_inventory_comparison.csv)
- [Raw inventory validation summary](evidence/day_10/10_07_08_raw_inventory_validation_summary.csv)

## 12. SQL Control Table Preservation

### 12.1 Source Record Counts

| Source table                | Before replay | After replay | Status |
| --------------------------- | ------------: | -----------: | ------ |
| `source.customers`          |           102 |          102 | PASS   |
| `source.accounts`           |           153 |          153 | PASS   |
| `source.transactions`       |         1,010 |        1,010 | PASS   |
| `source.fee_configurations` |            32 |           32 | PASS   |

### 12.2 Watermark Preservation

Control table: `control.ingestion_watermark`

All timestamps below are represented in UTC.

| Dataset      | Before replay           | After replay            | Status |
| ------------ | ----------------------- | ----------------------- | ------ |
| customers    | 2026-12-29 03:35:00.000 | 2026-12-29 03:35:00.000 | PASS   |
| accounts     | 2026-12-29 03:45:00.000 | 2026-12-29 03:45:00.000 | PASS   |
| transactions | 2026-12-29 04:45:30.000 | 2026-12-29 04:45:30.000 | PASS   |

The original successful execution timestamps were also preserved.

| Dataset      | Last successful execution (UTC) |
| ------------ | ------------------------------- |
| customers    | 2026-12-30 11:45:20.151         |
| accounts     | 2026-12-30 11:46:03.748         |
| transactions | 2026-12-30 11:47:05.719         |

All three watermark records retained the original SQL ingestion
pipeline run ID.

### 12.3 File Ingestion History

Control table: `control.file_ingestion_log`

| File ID | Dataset                 | Delivery        | Status    | Attempts |
| ------: | ----------------------- | --------------- | --------- | -------: |
|       1 | settlements             | BASELINE        | SUCCEEDED |        1 |
|       2 | settlement_batches      | BASELINE        | SUCCEEDED |        1 |
|       3 | payment_events          | BASELINE        | SUCCEEDED |        1 |
|       4 | transaction_adjustments | BASELINE        | SUCCEEDED |        1 |
|       5 | settlements             | INCREMENTAL_001 | SUCCEEDED |        1 |
|       6 | settlement_batches      | INCREMENTAL_001 | SUCCEEDED |        1 |
|       7 | payment_events          | INCREMENTAL_001 | SUCCEEDED |        1 |
|       8 | transaction_adjustments | INCREMENTAL_001 | SUCCEEDED |        1 |

### 12.4 File Control Reconciliation

| Metric                                   | Before replay | After replay | Status |
| ---------------------------------------- | ------------: | -----------: | ------ |
| Registered files                         |             8 |            8 | PASS   |
| Successful files                         |             8 |            8 | PASS   |
| Failed files                             |             0 |            0 | PASS   |
| Single-attempt files                     |             8 |            8 | PASS   |
| Unique source paths                      |             8 |            8 | PASS   |
| Unique destination paths                 |             8 |            8 | PASS   |
| Original completion timestamps preserved |             8 |            8 | PASS   |
| Replay run IDs recorded in file history  |             0 |            0 | PASS   |

### SQL validation evidence

- [Post-replay SQL control validation](evidence/day_10/10_07_09_post_replay_sql_control_validation.png)

## 13. Automated Validation Results

The controlled replay included five automated validation stages.

| Validation stage                   | Total checks | Passed | Failed |
| ---------------------------------- | -----------: | -----: | -----: |
| Pre-replay SQL control validation  |           14 |     14 |      0 |
| Before replay inventory validation |            7 |      7 |      0 |
| After replay inventory validation  |            7 |      7 |      0 |
| Raw inventory metadata comparison  |           18 |     18 |      0 |
| Post-replay SQL control validation |           18 |     18 |      0 |
| **Total**                          |       **64** | **64** |  **0** |

**Replay validation pass rate: 100%**

The 23 successful Azure Data Factory replay activities are tracked
separately from the automated validation checks.

### Combined Validation Coverage

| Validation scope                       |  Passed | Failed |
| -------------------------------------- | ------: | -----: |
| Incremental Raw dataset validation     |     220 |      0 |
| Controlled ingestion replay validation |      64 |      0 |
| **Combined validation checks**         | **284** |  **0** |

## 14. Validation Scripts

The following scripts support the controlled replay validation.

| Script                                                                                   | Purpose                                         |
| ---------------------------------------------------------------------------------------- | ----------------------------------------------- |
| [Pre-replay SQL validation](../sql/control/10_07_01_pre_replay_control_validation.sql)   | Validate source and control state before replay |
| [Raw inventory capture](../scripts/validation/capture_raw_inventory.ps1)                 | Capture Raw storage metadata                    |
| [Raw inventory comparison](../scripts/validation/compare_raw_inventory.ps1)              | Compare saved storage inventories               |
| [Post-replay SQL validation](../sql/control/10_07_09_post_replay_control_validation.sql) | Verify watermark and file history preservation  |

### Inventory capture commands

Run the following command before executing the controlled replay.

```powershell
.\scripts\validation\capture_raw_inventory.ps1 -Phase BEFORE
```

After both ingestion pipelines have completed, capture the
post-replay inventory.

```powershell
.\scripts\validation\capture_raw_inventory.ps1 -Phase AFTER
```

Compare the two saved inventories.

```powershell
.\scripts\validation\compare_raw_inventory.ps1
```

The inventory comparison script generates file-level comparison
results and a consolidated validation summary.

Preserve the original evidence files before repeating the test
with a different delivery. Update delivery-specific expected
values, timestamps and run identifiers for subsequent test runs.

## 15. Final Acceptance Criteria

| Acceptance criterion                          | Result |
| --------------------------------------------- | ------ |
| SQL ingestion replay completed successfully   | PASS   |
| File ingestion replay completed successfully  | PASS   |
| No additional Copy activities executed        | PASS   |
| No additional Raw files created               | PASS   |
| No existing Raw files deleted                 | PASS   |
| No Raw metadata modifications detected        | PASS   |
| All existing SQL watermarks preserved         | PASS   |
| Original successful run identifiers preserved | PASS   |
| Existing file registrations preserved         | PASS   |
| File processing attempt counts preserved      | PASS   |
| Original completion timestamps preserved      | PASS   |
| No duplicate source paths detected            | PASS   |
| No duplicate destination paths detected       | PASS   |
| All automated replay validation checks passed | PASS   |

## 16. Engineering Decisions and Limitations

### Watermark-based incremental extraction

SQL ingestion depends on the reliability of the source
`updated_at` column.

Source changes must advance the timestamp beyond the previous
watermark to qualify for incremental extraction.

Late-arriving changes with older or identical timestamps require
additional handling, such as a controlled lookback window,
source change tracking or change data capture.

### Source-path-based file identity

File registration uses the complete source file path as its
identity.

The current design assumes that successfully processed delivery
files remain immutable.

Corrected or newly published files should use a new delivery
directory or an explicitly managed file version.

### Storage metadata comparison

The replay validation compared paths, sizes, ETags and modification
timestamps across both storage inventories.

The test did not independently compare every file byte or calculate
content checksums.

### Validation scope

This acceptance covers controlled ingestion replay with unchanged
source inputs.

The following scenarios require separate validation.

- Concurrent pipeline executions.
- Recovery after partial pipeline failure.
- Late-arriving source updates.
- Corrected files published under existing paths.
- Stale in-progress file recovery.
- Bronze incremental processing.
- Silver incremental processing.
- Gold reconciliation refresh.
- Downstream Delta Lake replay behaviour.

## 17. Final Conclusion

The controlled replay of `INCREMENTAL_001` completed successfully
across both Azure SQL and file-based ingestion pipelines.

The replay preserved all 20 Raw files, three active SQL watermarks
and eight successful file ingestion registrations.

Both pipelines completed without executing additional Copy
activities.

All 64 automated replay validation checks passed, with zero
detected storage metadata changes and zero failed validation checks.

The results demonstrate ingestion-level idempotency for the tested
unchanged-input replay scenario.

| Final assessment                  | Result       |
| --------------------------------- | ------------ |
| SQL ingestion replay              | PASSED       |
| File ingestion replay             | PASSED       |
| Raw storage preservation          | PASSED       |
| SQL control metadata preservation | PASSED       |
| Automated validation              | 64/64 PASSED |
| Final ingestion replay acceptance | **ACCEPTED** |

---

**BankFlow — Enterprise Banking Transaction & Settlement Reconciliation Lakehouse**

_Controlled incremental ingestion, replay validation and auditability._
