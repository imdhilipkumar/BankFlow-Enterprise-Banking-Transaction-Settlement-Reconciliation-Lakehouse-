# BankFlow — ADF Batch Ingestion

## 1. Overview

The BankFlow batch ingestion framework uses Azure Data Factory (ADF) to ingest banking transactions, customer information, payment events, settlement records, fee configurations, and payment provider metadata into Azure Data Lake Storage Gen2.

The framework supports multiple source systems through reusable, parameterized datasets and pipelines.

### Objectives

- Implement multi-source batch ingestion.
- Preserve source data in the raw landing layer.
- Enable reusable and parameterized ingestion pipelines.
- Orchestrate independent pipelines in parallel.
- Maintain ingestion history through date and run-level partitioning.
- Establish the foundation for incremental ingestion and downstream lakehouse processing.

## 2. Source Systems

| Source system      | Datasets                | Expected records | Target format |
| ------------------ | ----------------------- | ---------------: | ------------- |
| Azure SQL Database | customers               |              100 | Parquet       |
| Azure SQL Database | accounts                |              150 | Parquet       |
| Azure SQL Database | transactions            |            1,000 | Parquet       |
| Azure SQL Database | fee_configurations      |               32 | Parquet       |
| ADLS Gen2 CSV      | settlements             |              896 | CSV           |
| ADLS Gen2 CSV      | settlement_batches      |              648 | CSV           |
| ADLS Gen2 JSON     | payment_events          |            3,000 | JSON          |
| ADLS Gen2 JSON     | transaction_adjustments |               50 | JSON          |
| Simulated REST API | payment_providers       |                4 | JSON          |
| **Total**          | **9 datasets**          |        **5,880** |               |

All source datasets contain synthetic banking data. The settlement datasets include intentionally generated reconciliation exceptions.

## 3. Ingestion Architecture

```mermaid
flowchart TD
    M[pl_ingest_master]

    M --> SQL[pl_ingest_sql]
    M --> FILE[pl_ingest_files]
    M --> API[pl_ingest_api]

    DB[(Azure SQL Database)] --> SQL
    CSV[CSV Source Files] --> FILE
    JSON[JSON Source Files] --> FILE
    REST[FastAPI REST Endpoint] --> API

    SQL --> RAW[ADLS Gen2 Raw Layer]
    FILE --> RAW
    API --> RAW

    RAW -. Planned .-> BRONZE[Bronze Delta Layer]
    BRONZE -. Planned .-> SILVER[Silver Delta Layer]
    SILVER -. Planned .-> GOLD[Gold Delta Layer]
```

The three child pipelines execute independently in parallel. Downstream lakehouse processing will be implemented in subsequent development stages.

## 4. Linked Services

| Linked service        | Purpose                       | Authentication                           |
| --------------------- | ----------------------------- | ---------------------------------------- |
| AzureSqlDatabase1     | Azure SQL source connectivity | SQL authentication with Key Vault secret |
| AzureDataLakeStorage1 | ADLS Gen2 connectivity        | System-assigned managed identity         |
| Bankflow_rest_api     | Local FastAPI connectivity    | Anonymous                                |
| bankflow_keyvault     | Secure secret retrieval       | System-assigned managed identity         |

The REST API uses anonymous authentication because it is a local synthetic development service. This configuration is not intended for a production banking API.

## 5. Integration Runtimes

| Integration runtime           | Purpose                                     |
| ----------------------------- | ------------------------------------------- |
| AutoResolveIntegrationRuntime | Cloud-based SQL and storage ingestion       |
| Bankflow-selfhosted           | Connectivity to the locally hosted REST API |

The Self-hosted Integration Runtime enables ADF to access the FastAPI service running on the development machine.

The local API server and Self-hosted Integration Runtime must be available during API ingestion.

## 6. Parameterized Datasets

| Dataset               | Format    | Parameters                  |
| --------------------- | --------- | --------------------------- |
| ds_azuresql_source    | Azure SQL | p_schema_name, p_table_name |
| ds_adls_parquet_sink  | Parquet   | p_directory, p_file_name    |
| ds_adls_binary_source | Binary    | p_directory, p_file_name    |
| ds_adls_binary_sink   | Binary    | p_directory, p_file_name    |
| ds_rest_api_source    | REST      | p_relative_url              |
| ds_adls_json_sink     | JSON      | p_directory, p_file_name    |

Dataset parameterization avoids creating separate ADF datasets for every source table and file.

## 7. Pipeline Implementation

### 7.1 SQL Ingestion Pipeline

**Pipeline:** pl_ingest_sql

**Activities:**

- fe_sql_tables
- copy_sql_to_raw

**Parameters:**

| Parameter     | Type   | Purpose                |
| ------------- | ------ | ---------------------- |
| p_schema_name | String | Source database schema |
| p_table_list  | Array  | List of source tables  |

The ForEach activity iterates through the configured SQL tables sequentially.

Each table is extracted and stored as a Parquet file in the raw layer.

Parquet provides columnar storage and efficient downstream analytical processing.

### 7.2 File Ingestion Pipeline

**Pipeline:** pl_ingest_files

**Activities:**

- fe_source_files
- copy_files_to_raw

**Parameter:**

| Parameter   | Type  | Purpose                          |
| ----------- | ----- | -------------------------------- |
| p_file_list | Array | Source directories and filenames |

The pipeline uses Binary datasets to copy CSV and JSON files without parsing or transforming their contents.

This approach preserves the original source file format and supports downstream validation and replay.

### 7.3 REST API Ingestion Pipeline

**Pipeline:** pl_ingest_api

**Activities:**

- fe_api_endpoints
- copy_api_to_raw

**Parameter:**

| Parameter  | Type  | Purpose                                |
| ---------- | ----- | -------------------------------------- |
| p_api_list | Array | API endpoints and target dataset names |

**API configuration:**

| Property            | Value                  |
| ------------------- | ---------------------- |
| Base URL            | http://127.0.0.1:8000/ |
| Relative endpoint   | payment-providers      |
| HTTP method         | GET                    |
| Response format     | JSON array             |
| Pagination          | Not required           |
| Integration runtime | Bankflow-selfhosted    |

The FastAPI service returns all four payment provider records in a single response.

Start the API server using:

```powershell
python -m uvicorn src.api.main:app --host 127.0.0.1 --port 8000
```

Verify the endpoint using:

```powershell
Invoke-RestMethod -Uri "http://127.0.0.1:8000/payment-providers" -Method Get
```

### 7.4 Master Orchestration Pipeline

**Pipeline:** pl_ingest_master

| Execute Pipeline activity | Invoked pipeline |
| ------------------------- | ---------------- |
| exec_ingest_sql           | pl_ingest_sql    |
| exec_ingest_files         | pl_ingest_files  |
| exec_ingest_api           | pl_ingest_api    |

All three activities have Wait on completion enabled.

No dependencies are configured between the ingestion activities because their source extraction processes are independent.

Array parameters are explicitly passed using the ADF json() function to avoid string-to-array type conversion issues.

Example:

```text
@json('["customers","accounts","transactions","fee_configurations"]')
```

This architecture provides centralized orchestration while preserving the reusability of individual ingestion pipelines.

## 8. Raw Layer Storage Organization

```text
bankflow/
├── source/
│   ├── csv/
│   └── json/
└── raw/
    ├── sql/
    │   ├── customers/
    │   ├── accounts/
    │   ├── transactions/
    │   └── fee_configurations/
    ├── csv/
    │   ├── settlements/
    │   └── settlement_batches/
    ├── json/
    │   ├── payment_events/
    │   └── transaction_adjustments/
    └── api/
        └── payment_providers/
```

Each dataset uses the following run-level storage convention:

```text
raw/<source_type>/<dataset_name>/
    ingestion_date=YYYY-MM-DD/
        run_id=<child_pipeline_run_id>/
            <dataset_name>.<extension>
```

### Partitioning Strategy

The ingestion date is derived from the pipeline trigger timestamp:

```text
formatDateTime(pipeline().TriggerTime,'yyyy-MM-dd')
```

The pipeline execution identifier is obtained using:

```text
pipeline().RunId
```

This design supports:

- Historical ingestion tracking.
- Run-level traceability.
- Preservation of previous ingestion outputs.
- Troubleshooting and replay.
- Separation of independent pipeline executions.

The ingestion date represents the UTC pipeline trigger date, not the original source creation date or exact ingestion completion timestamp.

Banking business rules use Asia/Kolkata, while technical ingestion timestamps use UTC.

## 9. Execution and Validation Results

**Implementation period:** December 4–5, 2026

### Master Pipeline Execution

| Activity          | Status    | Observed duration    |
| ----------------- | --------- | -------------------- |
| exec_ingest_sql   | Succeeded | 3 minutes 13 seconds |
| exec_ingest_files | Succeeded | 1 minute 12 seconds  |
| exec_ingest_api   | Succeeded | 21 seconds           |

All three activities executed in parallel.

The estimated sequential execution duration, calculated from the observed activity durations, was 4 minutes 46 seconds.

The observed parallel activity span was approximately 3 minutes 13 seconds, representing an estimated time reduction of 32.5%.

This is a development-run observation rather than a formal performance benchmark.

### SQL Record Count Verification

| Dataset            | Rows read | Rows copied | Status     |
| ------------------ | --------: | ----------: | ---------- |
| customers          |       100 |         100 | Passed     |
| accounts           |       150 |         150 | Passed     |
| transactions       |     1,000 |       1,000 | Passed     |
| fee_configurations |        32 |          32 | Passed     |
| **Total**          | **1,282** |   **1,282** | **Passed** |

### Binary File Verification

| Dataset                      | Files read | Files written | Status |
| ---------------------------- | ---------: | ------------: | ------ |
| settlements.csv              |          1 |             1 | Passed |
| settlement_batches.csv       |          1 |             1 | Passed |
| payment_events.json          |          1 |             1 | Passed |
| transaction_adjustments.json |          1 |             1 | Passed |

Binary file transfer counts were verified through ADF activity output.

Independent file-content validation and record-level verification remain pending.

### REST API Verification

| Metric        |    Result |
| ------------- | --------: |
| Rows read     |         4 |
| Rows copied   |         4 |
| Files written |         1 |
| Data written  | 800 bytes |

The API output was also inspected to confirm four unique provider records containing all eight required fields.

### Overall Ingestion Status

- Four pipelines executed successfully, including the master pipeline.
- Nine raw-layer dataset files verified.
- 1,286 SQL and API records verified through ADF row-count metrics.
- Four binary file transfers verified.
- Expected combined dataset volume: 5,880 records.

## 10. Troubleshooting and Engineering Decisions

### Issue 1: REST API Connection Refused

**Problem:** ADF could not connect to the local REST endpoint.

**Cause:** The FastAPI server was not listening on port 8000.

**Resolution:** Started the FastAPI service and verified endpoint connectivity.

### Issue 2: REST API Timeout and Duplicate Records

**Problem:** The REST Copy activity timed out. Data preview returned repeated payment provider records.

**Resolution:** Removed the unnecessary pagination rule from the REST source configuration.

**Result:** Data preview returned exactly four unique records, and the API pipeline completed successfully.

### Issue 3: Master Pipeline Array Parameter Error

**Problem:** Child pipeline ForEach activities received string values instead of valid arrays.

**Resolution:** Explicitly passed array parameters using the ADF json() expression.

**Result:** All three child pipelines executed successfully through the master pipeline.

### Observation 4: SQL Connection Retry

An initial SQL Copy activity attempt failed, followed by a successful retry.

The exact underlying connection failure cause has not been confirmed. Further investigation and retry-policy refinement are planned.

## 11. Security and Cost Considerations

- Managed identity is used for ADLS Gen2 and Key Vault access.
- SQL credentials are retrieved through Azure Key Vault.
- Sensitive credentials must not be committed to GitHub.
- The local API is used for development and synthetic data only.
- Databricks compute is not required during ADF batch ingestion.
- Azure resource consumption is monitored through Cost Management and budget alerts.

## 12. Current Limitations

- SQL ingestion currently uses full-load extraction.
- Repeated executions can land identical source records in different run folders.
- Incremental watermark management is not yet implemented.
- File-processing checkpoints and duplicate-file prevention are pending.
- Centralized ingestion audit tables are pending.
- Binary file record-level validation is pending.
- The REST API depends on the availability of the local development machine.
- Production-grade API authentication and hosting are outside the current implementation.

## 13. Next Development Stage

The next stage will introduce:

- Incremental SQL extraction.
- Watermark control tables.
- Lower and upper watermark boundaries.
- Watermark advancement after successful ingestion.
- File-processing tracking.
- Retry and failure recovery.
- Idempotency controls.
- Automated testing and GitHub Actions integration.

## 14. Conclusion

The BankFlow multi-source batch ingestion framework has been successfully implemented using Azure Data Factory.

The current implementation establishes a reusable and parameterized ingestion architecture supporting Azure SQL, CSV, JSON, and REST API sources.

Master-child orchestration, parallel execution, secure linked services, and run-level storage organization provide the foundation for incremental ingestion and subsequent Bronze, Silver, and Gold lakehouse processing.
