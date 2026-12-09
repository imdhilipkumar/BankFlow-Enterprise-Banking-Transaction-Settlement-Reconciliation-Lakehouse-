# BankFlow

### Enterprise Banking Transaction & Settlement Reconciliation Lakehouse

![Azure](https://img.shields.io/badge/Microsoft_Azure-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD8?style=for-the-badge)
![SQL](https://img.shields.io/badge/SQL-CC2927?style=for-the-badge)
![Power BI](https://img.shields.io/badge/Power_BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)

![Project Status](https://img.shields.io/badge/Status-In_Development-orange)
![Domain](https://img.shields.io/badge/Domain-BFSI%20%7C%20FinTech-blue)
![Architecture](https://img.shields.io/badge/Architecture-Lakehouse-blue)
![License](https://img.shields.io/badge/License-MIT-green)
[![BankFlow CI](https://github.com/imdhilipkumar/BankFlow-Enterprise-Banking-Transaction-Settlement-Reconciliation-Lakehouse-/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/imdhilipkumar/BankFlow-Enterprise-Banking-Transaction-Settlement-Reconciliation-Lakehouse-/actions/workflows/ci.yml)

---

## Table of Contents

- [Project Overview](#project-overview)
- [Business Problem](#business-problem)
- [Project Objectives](#project-objectives)
- [Solution Architecture](#solution-architecture)
- [Technology Stack](#technology-stack)
- [Azure Infrastructure and Connectivity](#azure-infrastructure-and-connectivity)
- [Batch Ingestion Framework](#batch-ingestion-framework)
- [Source Data Model](#source-data-model)
- [Synthetic Data Generation](#synthetic-data-generation)
- [Medallion Architecture](#medallion-architecture)
- [Financial Reconciliation Engine](#financial-reconciliation-engine)
- [Incremental Data Processing](#incremental-data-processing)
- [Historical Data Modeling](#historical-data-modeling)
- [Gold Data Model](#gold-data-model)
- [Data Quality and Reliability](#data-quality-and-reliability)
- [Streaming Architecture](#streaming-architecture)
- [Security and Governance](#security-and-governance)
- [DataOps and CI/CD](#dataops-and-cicd)
- [Monitoring and Observability](#monitoring-and-observability)
- [Repository Structure](#repository-structure)
- [Getting Started](#getting-started)
- [Implementation Roadmap](#implementation-roadmap)
- [Performance and Cost Management](#performance-and-cost-management)
- [Reporting and Analytics](#reporting-and-analytics)
- [Project Scope and Limitations](#project-scope-and-limitations)
- [Documentation](#documentation)
- [Author](#author)
- [License](#license)

---

## Project Overview

BankFlow is an enterprise-style banking data engineering project designed to automate transaction and payment settlement reconciliation through a scalable Azure lakehouse architecture.

The project simulates the financial data ecosystem of NovaBank, a fictional digital bank that receives transaction records, payment lifecycle events, settlement files, reference data and financial adjustments from multiple independent systems.

BankFlow aims to consolidate these datasets into an auditable data platform that identifies financial discrepancies, maintains historical accuracy and delivers trusted datasets for operational and financial analytics.

The solution follows a batch-first implementation strategy, with near-real-time streaming capabilities planned as an extension.

> **Project Status (December 9, 2026):** Days 1–4 core implementation and full-load batch ingestion are complete. Day 5 incremental SQL ingestion for three source tables, idempotent ingestion for four CSV/JSON files, failure recovery and automated CI have been implemented and verified. Nineteen Pytest tests, all four data quality validators, 5,890 baseline records and 130 controlled exception cases passed validation; Ruff reports no issues. GitHub Actions CI passed in 31 seconds (commit `582a7c3`). Day 4 verified 1,286 SQL/API records and four binary transfers across nine raw datasets; the expected source volume was 5,880 records, with binary record-level verification still pending. Databricks compute availability, distributed reconciliation, streaming and cloud deployment automation remain pending. The architecture below represents the target solution.

## Business Problem

Financial institutions and payment providers process large volumes of transactions across multiple payment channels.

A successful customer payment does not necessarily guarantee that the corresponding settlement has been received correctly.

Common financial reconciliation challenges include:

- Missing settlements
- Partial and multiple settlements
- Under-settlements and over-settlements
- Duplicate settlement records
- Incorrect processing fees
- Delayed settlements and SLA violations
- Refunds, reversals and chargebacks
- Historical fee configuration changes
- Unmatched settlement records
- Settlement batch control discrepancies
- Inconsistent and late-arriving source data

Manual reconciliation is time-consuming, error-prone and difficult to scale.

BankFlow is designed to address these challenges through automated ingestion, validation, transformation, financial reconciliation and exception reporting.

## Project Objectives

- Design a scalable Azure-based data lakehouse.
- Develop reliable multi-source incremental data pipelines.
- Implement Bronze, Silver and Gold processing layers.
- Maintain historical customer and fee configuration records.
- Automate transaction-level and batch-level reconciliation.
- Identify financial discrepancies using configurable business rules.
- Support deterministic deduplication and idempotent processing.
- Handle late-arriving and out-of-order payment events.
- Establish automated testing, monitoring and auditability.
- Deliver analytics-ready dimensional models and financial KPIs.
- Evaluate processing performance and cloud infrastructure costs.

## Solution Architecture

### End-to-End Data Architecture

```mermaid
flowchart TD

    subgraph SOURCES["Source Systems"]
        SQL["Azure SQL Database"]
        CSV["CSV Settlement Files"]
        JSON["JSON Payment Events"]
        API["Simulated REST API"]
    end

    subgraph INGESTION["Batch Ingestion"]
        ADF["Azure Data Factory"]
        RAW["ADLS Gen2 - Raw Landing"]
    end

    subgraph STREAM["Streaming Extension - Planned"]
        PRODUCER["Python Event Producer"]
        EH["Azure Event Hubs"]
        SS["Spark Structured Streaming"]
        PRODUCER --> EH
        EH --> SS
    end

    subgraph LAKEHOUSE["Azure Databricks + ADLS Gen2 + Delta Lake"]
        BRONZE["Bronze Layer<br/>Source Records and Metadata"]
        SILVER["Silver Layer<br/>Validation, Deduplication, SCD2 and Fee Rules"]
        QUARANTINE["Quarantine<br/>Invalid and Conflicting Records"]
        GOLD["Gold Layer<br/>Transaction and Batch Reconciliation"]
        MARTS["Dimensional Models<br/>Financial KPIs and Exceptions"]

        BRONZE --> SILVER
        SILVER --> GOLD
        SILVER --> QUARANTINE
        GOLD --> MARTS
    end

    subgraph SERVING["Serving and Analytics"]
        AZSQL["Azure SQL Serving Database"]
        PBI["Power BI"]
        AZSQL --> PBI
    end

    subgraph CONTROLS["Cross-Cutting Engineering Controls"]
        SECURITY["Key Vault, Managed Identity and RBAC"]
        CICD["GitHub Actions and Automated Tests"]
        MONITOR["Azure Monitor and Audit Logs"]
    end

    SQL --> ADF
    CSV --> ADF
    JSON --> ADF
    API --> ADF

    ADF --> RAW
    RAW --> BRONZE
    SS --> BRONZE

    MARTS --> AZSQL

    SECURITY -.-> ADF
    SECURITY -.-> LAKEHOUSE
    CICD -.-> LAKEHOUSE
    MONITOR -.-> ADF
    MONITOR -.-> LAKEHOUSE

    classDef source fill:#DBEAFE,stroke:#2563EB,color:#111827
    classDef ingestion fill:#E0F2FE,stroke:#0284C7,color:#111827
    classDef bronze fill:#E8C3A0,stroke:#B87333,color:#111827
    classDef silver fill:#E2E8F0,stroke:#64748B,color:#111827
    classDef gold fill:#FEF3C7,stroke:#CA8A04,color:#111827
    classDef stream fill:#EDE9FE,stroke:#7C3AED,color:#111827
    classDef error fill:#FEE2E2,stroke:#DC2626,color:#111827
    classDef serving fill:#DCFCE7,stroke:#16A34A,color:#111827

    class SQL,CSV,JSON,API source
    class ADF,RAW ingestion
    class BRONZE bronze
    class SILVER silver
    class GOLD,MARTS gold
    class PRODUCER,EH,SS stream
    class QUARANTINE error
    class AZSQL,PBI serving
```

### Architecture Principles

- Separation of ingestion, transformation and serving layers.
- Batch-first delivery with streaming as an extension.
- Preservation of replayable source data.
- Incremental processing instead of unnecessary full reloads.
- Deterministic and idempotent data transformations.
- Historical accuracy through effective-dated reference data.
- Exact financial calculations and independent control totals.
- Secure, observable and reproducible pipeline execution.

## Technology Stack

| Category               | Technology                 | Intended Responsibility             |
| ---------------------- | -------------------------- | ----------------------------------- |
| Cloud Platform         | Microsoft Azure            | Cloud infrastructure                |
| Programming            | Python                     | Data generation and automation      |
| Simulated Source API   | FastAPI / Uvicorn          | Payment provider reference endpoint |
| Query Language         | SQL                        | Data modeling and validation        |
| Distributed Processing | Apache Spark / PySpark     | Scalable data transformations       |
| Compute Platform       | Azure Databricks           | Lakehouse processing                |
| Data Ingestion         | Azure Data Factory         | Batch ingestion and orchestration   |
| Data Storage           | ADLS Gen2                  | Raw and curated data storage        |
| Table Format           | Delta Lake                 | Transactional table management      |
| Streaming              | Azure Event Hubs           | Payment event ingestion             |
| Stream Processing      | Spark Structured Streaming | Incremental event processing        |
| Serving Database       | Azure SQL Database         | Source and analytics data models    |
| Visualization          | Power BI                   | Financial reporting                 |
| Security               | Azure Key Vault            | Secret management                   |
| Access Control         | Managed Identity / RBAC    | Secure resource access              |
| Testing                | pytest                     | Automated testing                   |
| Code Quality           | Ruff                       | Python linting                      |
| Version Control        | Git / GitHub               | Source code management              |
| Continuous Integration | GitHub Actions             | Automated validation                |
| DevOps Extension       | Azure DevOps               | Optional pipeline demonstration     |
| Monitoring             | Azure Monitor              | Operational observability           |

## Azure Infrastructure and Connectivity

Day 3 established the development cloud environment in Central India.

| Component          | Implementation status                                                                                                            |
| ------------------ | -------------------------------------------------------------------------------------------------------------------------------- |
| Azure SQL Database | Four source tables deployed and populated; source and serving schemas created                                                    |
| ADLS Gen2          | Dedicated BankFlow container and source/medallion directories configured                                                         |
| Azure Data Factory | Linked services configured; multi-source batch ingestion and master orchestration verified                                       |
| Simulated REST API | Local FastAPI endpoint tested with four fictional providers                                                                      |
| Azure Databricks   | ADLS directory listing demonstrated; classic compute availability remains unverified                                             |
| Azure Key Vault    | SQL password secret created; ADF managed identity granted secret-read access; SQL linked service connection tested and published |
| Cost Management    | Subscription-level monthly budget and email alert thresholds configured                                                          |

### Source Data Readiness

| Source           | Dataset                                 |   Records |
| ---------------- | --------------------------------------- | --------: |
| Azure SQL        | customers                               |       100 |
| Azure SQL        | accounts                                |       150 |
| Azure SQL        | transactions                            |     1,000 |
| Azure SQL        | fee_configurations                      |        32 |
| ADLS source CSV  | settlements (exception fixtures)        |       896 |
| ADLS source CSV  | settlement_batches (exception fixtures) |       648 |
| ADLS source JSON | payment_events                          |     3,000 |
| ADLS source JSON | transaction_adjustments                 |        50 |
| Local REST API   | payment_providers                       |         4 |
| **Total**        |                                         | **5,880** |

The four SQL tables contain 1,282 records. The staged development source set uses exception settlement files rather than the clean baseline, explaining the difference from the 5,890 baseline records. Ground truth remains separate from ingestion inputs.

### Storage Layout

```text
bankflow/
|-- source/
|   |-- csv/
|   `-- json/
|-- raw/
|-- bronze/
|-- silver/
|-- gold/
|-- quarantine/
`-- checkpoints/
```

The source area simulates external file delivery. ADF now copies source data into raw landing before lakehouse processing. Production Delta tables and downstream transformations remain pending.

## Batch Ingestion Framework

Day 4 implemented reusable full-load batch ingestion using Azure Data Factory and ADLS Gen2.

| Pipeline           | Responsibility                                              |
| ------------------ | ----------------------------------------------------------- |
| `pl_ingest_master` | Parallel orchestration of three independent child pipelines |
| `pl_ingest_sql`    | Four Azure SQL tables to Parquet                            |
| `pl_ingest_files`  | Four CSV/JSON files using Binary Copy                       |
| `pl_ingest_api`    | Payment provider REST API to JSON using self-hosted IR      |

```mermaid
flowchart TD
    M[pl_ingest_master] --> S[pl_ingest_sql]
    M --> F[pl_ingest_files]
    M --> A[pl_ingest_api]
    S --> R[ADLS Gen2 Raw]
    F --> R
    A --> R
```

### Engineering Features

- Six reusable parameterized datasets and sequential ForEach activities within child pipelines.
- Parallel master-child orchestration with Wait on completion enabled.
- Managed identity for ADLS and Key Vault-backed SQL authentication.
- Local FastAPI service accessed through the self-hosted integration runtime.
- Explicit `json()` expressions for array parameters passed by the master pipeline.
- UTC trigger-date partitioning and unique child pipeline run IDs.
- Historical raw outputs preserved for traceability and replay.

Raw storage convention:

```text
raw/<source_type>/<dataset_name>/ingestion_date=YYYY-MM-DD/run_id=<child_run_id>/<filename>
```

### Verified Ingestion Results

| Metric                                     | Result |
| ------------------------------------------ | -----: |
| Successful pipelines (master and children) |    4/4 |
| Raw datasets landed                        |    9/9 |
| SQL rows read and copied                   |  1,282 |
| API rows read and copied                   |      4 |
| Binary file transfers                      |    4/4 |
| Expected total records                     |  5,880 |
| Observed parallel activity span            | 3m 13s |
| Estimated sequential duration              | 4m 46s |
| Estimated time reduction                   |  32.5% |

The timing comparison is derived from a single development run, not a controlled benchmark. Binary transfer counts are verified; independent byte/content and record-level checks remain pending.

REST connection and pagination issues were resolved by starting the local API and removing unnecessary pagination. Master array parameter errors were resolved using `json()`. An initial SQL copy failure recovered on retry; its root cause remains unconfirmed.

Repeated full-load SQL/API runs may land identical business records in separate run folders. Day 5 introduced a separate incremental SQL pipeline and upgraded the file ingestion pipeline with file-level idempotency. The master still uses the full-load SQL child; record-level deduplication in downstream Delta tables remains planned. Historical run-based raw outputs are retained.

See [ADF Batch Ingestion](docs/adf_batch_ingestion.md) for detailed configurations and troubleshooting.

## Source Data Model

The source model contains nine defined and validated banking datasets. SQL DDL for customers, accounts, transactions and fee configurations has been deployed to Azure SQL and populated with development records.

| Dataset                 | Grain                          | Business Purpose                          |
| ----------------------- | ------------------------------ | ----------------------------------------- |
| customers               | One customer                   | Customer master information               |
| accounts                | One account                    | Banking account reference data            |
| transactions            | One payment                    | Transaction identity and financial amount |
| payment_events          | One lifecycle event            | Payment state and event history           |
| payment_providers       | One provider                   | Provider reference and settlement SLA     |
| fee_configurations      | One effective fee rule version | Historical processing fee calculation     |
| settlement_batches      | One provider settlement batch  | Declared batch control totals             |
| settlements             | One provider settlement line   | Actual settlement amounts                 |
| transaction_adjustments | One financial adjustment       | Refunds, reversals and chargebacks        |

### Conceptual Entity Relationships

```mermaid
erDiagram

    CUSTOMERS ||--o{ ACCOUNTS : owns
    ACCOUNTS ||--o{ TRANSACTIONS : participates_in

    PAYMENT_PROVIDERS ||--o{ TRANSACTIONS : processes
    PAYMENT_PROVIDERS ||--o{ FEE_CONFIGURATIONS : defines
    PAYMENT_PROVIDERS ||--o{ SETTLEMENT_BATCHES : submits

    FEE_CONFIGURATIONS ||--o{ TRANSACTIONS : applies_to

    TRANSACTIONS ||--o{ PAYMENT_EVENTS : generates
    TRANSACTIONS ||--o{ SETTLEMENTS : receives
    TRANSACTIONS ||--o{ TRANSACTION_ADJUSTMENTS : has

    SETTLEMENT_BATCHES ||--o{ SETTLEMENTS : contains
```

The fee configuration relationship represents a logical historical join based on provider, payment channel, currency and effective payment time.

Unmatched settlement records will be retained for investigation rather than silently discarded.

## Synthetic Data Generation

The implemented Python generators use Faker, seed 42, INR integer minor units (paise), UTC timestamps and Asia/Kolkata business time. Historical fees use Decimal with ROUND_HALF_UP. Configuration is stored in `config/generator_config.json`.

| Dataset                    | Development (actual) | Integration (configured) | Production-scale (configured) |
| -------------------------- | -------------------: | -----------------------: | ----------------------------: |
| Customers                  |                  100 |                    1,000 |                        10,000 |
| Accounts                   |                  150 |                    1,500 |                        15,000 |
| Payment providers          |                    4 |                        4 |                             4 |
| Fee configurations         |                   32 |                       32 |                            32 |
| Transactions               |                1,000 |                   10,000 |                       100,000 |
| Payment events             |                3,000 |                   30,000 |                       300,000 |
| Settlements                |                  896 |             Up to 15,000 |                 Up to 150,000 |
| Settlement batches         |                  658 |                  Derived |                       Derived |
| Transaction adjustments    |                   50 |                      500 |                         5,000 |
| **Total baseline records** |            **5,890** |               Not tested |                    Not tested |

The development settlement ceiling is 1,500. Batch counts are derived from provider, settlement date and currency rather than the original fixed planning target of 200–500 batches. The master generator currently supports the development profile only.

Eight individual generators and `generate_all.py` produce the baseline. CSV staging files for Azure SQL are stored under `data/generated/sql/`; settlement CSVs under `csv/`; payment events and adjustments under `json/`; simulated API responses under `api/` (all relative to `data/generated/`). No live API or cloud ingestion is required for local execution.

### Controlled Financial Exceptions

`config/exception_config.json` controls `src/generators/generate_exceptions.py`.

| Scenario              |   Cases |
| --------------------- | ------: |
| Under-settlement      |      20 |
| Over-settlement       |      15 |
| Missing settlement    |      20 |
| Duplicate settlement  |      15 |
| Partial settlement    |      20 |
| Late settlement       |      15 |
| Fee mismatch          |      10 |
| Unexpected settlement |       5 |
| Batch total mismatch  |      10 |
| **Total**             | **130** |

The clean baseline is preserved. Exception CSVs contain 896 settlement rows and 648 batch headers. Ground truth contains 120 transaction cases and 10 batch cases, stored separately under `data/generated/exceptions/expected/`. These expected results are test evidence, not pipeline input. Partial and late scenarios use scenario-specific evaluation timestamps.

See [Synthetic Data Generation](docs/data_generation.md) for details.

## Medallion Architecture

### Raw Landing

The implemented raw landing area stores SQL extracts as Parquet, preserves CSV/JSON file inputs using Binary Copy, and stores REST responses as JSON.

Responsibilities:

- Preserve original source files.
- Organize SQL/API snapshots by source, dataset, UTC ingestion date and child pipeline run ID; newly registered CSV/JSON files use a stable first-registration date and file ID.
- Maintain replayable ingestion evidence.
- Support incremental extraction and recovery.

### Bronze Layer

The Bronze layer will store source-aligned Delta tables.

Responsibilities:

- Preserve source records.
- Capture ingestion timestamps.
- Maintain source file identifiers.
- Record pipeline run identifiers.
- Retain streaming offsets and source metadata.
- Support historical replay.

### Silver Layer

The Silver layer will contain validated and standardized datasets.

Responsibilities:

- Schema validation and type enforcement.
- Data standardization.
- Deterministic deduplication.
- Payment lifecycle validation.
- Referential integrity checks.
- Historical customer dimension management.
- Effective-dated fee configuration resolution.
- Delta MERGE operations.
- Invalid record quarantine.

### Gold Layer

The Gold layer will contain business-ready financial datasets.

Responsibilities:

- Transaction-level reconciliation.
- Batch-level reconciliation.
- Financial discrepancy classification.
- Settlement SLA evaluation.
- Fact and dimension tables.
- Financial exception reporting.
- Provider performance metrics.
- Analytics-ready aggregations.

## Financial Reconciliation Engine

The reconciliation engine represents the primary business functionality of BankFlow.

### Transaction-Level Reconciliation

The planned processing logic will:

1. Identify settlement-eligible successful payments.
2. Resolve the applicable historical fee configuration.
3. Calculate expected processing fees.
4. Apply eligible settlement-affecting adjustments.
5. Deduplicate settlement records.
6. Aggregate confirmed settlement amounts.
7. Compare expected and actual financial control totals.
8. Evaluate settlement deadlines.
9. Generate reconciliation statuses and exception flags.
10. Persist auditable reconciliation results.

### Financial Calculations

For percentage-based processing fees:

```text
Expected Fee = Gross Amount × Applicable Fee Rate

Expected Net = Gross Amount - Expected Fee
               ± Eligible Settlement Adjustments

Outstanding Amount = Expected Net - Actual Net
```

The fee engine will also support configured fixed fees, combined fees, minimum and maximum fee limits, and explicit rounding rules.

Financial values will use integer minor units or exact decimal arithmetic.

The default reconciliation tolerance will be zero unless explicitly configured.

### Reconciliation Statuses

| Status             | Business Condition                                            |
| ------------------ | ------------------------------------------------------------- |
| MATCHED            | Expected and actual gross, fee and net totals agree           |
| PENDING_WITHIN_SLA | No confirmed settlement before the deadline                   |
| MISSING_SETTLEMENT | No confirmed settlement after the deadline                    |
| PARTIALLY_SETTLED  | Positive settlement below expected amount before the deadline |
| UNDER_SETTLED      | Positive settlement below expected amount after the deadline  |
| OVER_SETTLED       | Actual net exceeds expected net                               |

### Exception Flags

| Exception              | Description                                     |
| ---------------------- | ----------------------------------------------- |
| FEE_MISMATCH           | Actual fee differs from expected fee            |
| AMOUNT_MISMATCH        | Gross amount or line arithmetic is inconsistent |
| DUPLICATE_SETTLEMENT   | Repeated or conflicting settlement identity     |
| UNEXPECTED_SETTLEMENT  | No eligible matching payment                    |
| REQUIRES_INVESTIGATION | Invalid or ambiguous financial reference        |

Amount status and settlement SLA status will be maintained independently.

A correctly settled payment received after its deadline may be classified as `MATCHED + LATE`.

### Multiple and Duplicate Settlements

Illustrative transaction:

| Metric                  |     Amount |
| ----------------------- | ---------: |
| Gross transaction       | INR 50,000 |
| Processing fee (2%)     |  INR 1,000 |
| Expected net settlement | INR 49,000 |

Settlement records:

| Settlement ID | Net Amount | Classification      |
| ------------- | ---------: | ------------------- |
| STL001        | INR 20,000 | Valid               |
| STL002        | INR 15,000 | Valid               |
| STL002        | INR 15,000 | Identical duplicate |
| STL003        | INR 14,000 | Valid               |

Expected reconciliation result:

```text
Actual Unique Settlement = INR 49,000
Outstanding Amount       = INR 0
Amount Status            = MATCHED
Exception Flag           = DUPLICATE_SETTLEMENT
```

The example assumes all other financial controls agree.

Settlement records will be deduplicated using the composite business key:

```text
provider_id + settlement_id
```

Identical redelivery will be excluded from financial totals. Conflicting payloads will be quarantined and investigated.

### Batch-Level Reconciliation

Batch reconciliation will independently compare provider-declared control totals with aggregated valid unique settlement records.

| Control Metric | Validation                               |
| -------------- | ---------------------------------------- |
| Record count   | Declared vs calculated unique line count |
| Gross amount   | Declared vs calculated gross total       |
| Processing fee | Declared vs calculated fee total         |
| Net settlement | Declared vs calculated net total         |
| Currency       | Consistent currency grouping             |
| Batch identity | Valid provider and batch reference       |

Raw, duplicate and rejected record counts will be retained for auditability.

Financial amounts will never be modified simply to force reconciliation agreement.

## Incremental Data Processing

Day 5 implemented and tested watermark-based SQL ingestion and file-level idempotency in Azure Data Factory.

### Watermark-Based SQL Ingestion

The `pl_ingest_sql_incremental` pipeline processes `customers`, `accounts` and `transactions` sequentially using `control.ingestion_watermark`. The source maximum timestamp is captured as the upper boundary before copying changed rows. New or updated records are selected using:

```sql
updated_at > lower_watermark
AND updated_at <= upper_watermark
```

```mermaid
flowchart LR
    A["Read Previous Watermark"] --> B["Capture Upper Watermark"]
    B --> C{"New Data?"}
    C -->|Yes| D["Copy Changed Records"]
    C -->|No| H["Skip Copy"]
    D --> E{"Copy Successful?"}
    E -->|Yes| F["Commit Watermark"]
    E -->|No| G["Retain Previous Watermark"]
```

- The stored watermark advances only after a successful copy, through a guarded SQL stored procedure.
- Timestamp precision is preserved to milliseconds using consistent SQL and ADF parameter handling.
- Incremental extracts land as Parquet in `raw/sql_incremental/<table>/ingestion_date=YYYY-MM-DD/run_id=<run_id>/`.
- A failed copy leaves its previous watermark unchanged; the next successful execution can recover the interval.

| Verification                     | Result                                                  |
| -------------------------------- | ------------------------------------------------------- |
| Initial load                     | 1,250 rows                                              |
| Rerun without changes            | Copy skipped                                            |
| Incremental update               | 5 changed rows (2 customers, 2 accounts, 1 transaction) |
| Intentional failure              | Watermark preserved                                     |
| Recovery and timestamp precision | Passed                                                  |

### File-Level Idempotency and Recovery

The upgraded `pl_ingest_files` pipeline processes four configured CSV/JSON datasets. A unique source path is registered in `control.file_ingestion_log`; SQL stored procedures claim eligible files and record the final status, attempts, destination path and errors.

```mermaid
flowchart TD
    A["Register File"] --> B["Attempt Atomic Claim"]
    B --> C{"Should Process?"}
    C -->|No| D["Skip File"]
    C -->|Yes| E["Copy to Raw"]
    E -->|Success| F["Mark SUCCEEDED"]
    E -->|Failure| G["Mark FAILED"]
    G --> H["Fail Run; Retry on Next Run"]
```

The procedures are `control.usp_register_file`, `control.usp_start_file_processing` and `control.usp_finish_file_processing`. Newly registered files use a deterministic destination:

```text
raw/<format>/<dataset>/ingestion_date=YYYY-MM-DD/file_id=<file_id>/<filename>
```

The first-registration date and file ID remain stable across retries. The four previously ingested source files were registered with their existing historical destinations and skipped on rerun.

| Recovery test    | Outcome                                              |
| ---------------- | ---------------------------------------------------- |
| Attempt 1        | FAILED: missing ingestion-date output property       |
| Attempt 2        | FAILED: source file unavailable                      |
| Attempt 3        | SUCCEEDED: file uploaded and copied                  |
| Subsequent rerun | Copy skipped; file ID 8 and attempt count 3 retained |

### Design Boundaries

- Source paths are assumed immutable; changed files should arrive under new unique paths.
- Interrupted or stuck `IN_PROGRESS` records require controlled operational recovery.
- SQL timestamp ties arriving after a boundary, late-arriving updates, source deletions, date-range backfill and downstream record-level deduplication require additional handling.
- Raw landing is not a guarantee of exactly-once business-record processing.

See [Incremental Ingestion and Idempotency](docs/incremental-ingestion.md) for implementation details and test evidence.

## Historical Data Modeling

### Slowly Changing Dimension Type 2

Customer history will be maintained using SCD Type 2.

Planned metadata:

```text
customer_sk
customer_id
valid_from
valid_to
is_current
```

Historical versions will use non-overlapping effective date intervals.

### Historical Fee Configuration

The applicable fee configuration will be selected using:

```text
provider_id
payment_channel
currency
payment_event_time
effective_from
effective_to
```

For example, a transaction completed in June will use the fee effective in June, even if its data is processed in August.

Missing or overlapping fee rules will be flagged for investigation.

## Gold Data Model

The analytics layer will follow dimensional modeling principles.

### Dimension Tables

| Table                 | Grain                          |
| --------------------- | ------------------------------ |
| dim_customer_scd2     | One customer version           |
| dim_account           | One account                    |
| dim_payment_provider  | One payment provider           |
| dim_fee_configuration | One effective fee rule version |
| dim_date              | One calendar date              |

### Fact Tables

| Table                          | Grain                                                     |
| ------------------------------ | --------------------------------------------------------- |
| fact_transactions              | One transaction                                           |
| fact_settlements               | One unique provider settlement line                       |
| fact_settlement_batches        | One provider, batch and currency                          |
| fact_transaction_adjustments   | One adjustment                                            |
| fact_settlement_reconciliation | One transaction, provider and currency per as-of snapshot |

### Aggregate Tables

- agg_daily_payment_kpis
- agg_provider_performance

Settlement lines will be aggregated before joining to transaction-level records to prevent financial double counting.

## Data Quality and Reliability

### Implemented Local Validation

Four independent validators read exported datasets and check structural, relational, financial, temporal and exception integrity. The master runner collects exit codes and durations, exports a JSON report and returns a non-zero exit code on failure.

| Validator              | Status         | Local execution time |
| ---------------------- | -------------- | -------------------: |
| validate_schemas.py    | PASSED         |                0.56s |
| validate_datasets.py   | PASSED         |                1.11s |
| validate_financials.py | PASSED         |                0.40s |
| validate_exceptions.py | PASSED         |                0.66s |
| **Overall**            | **4/4 PASSED** |           **2.727s** |

December 1, 2026 development run: 9/9 source contracts, 5,890 baseline records, 11 foreign key relationships, 1,000 payment lifecycles (896 successful and 104 failed), 16 historical fee groups, 896 settlements, 658 batches, 50 adjustments and 130/130 exception cases validated. No unplanned transaction changes were detected. Report export passed.

Report: `data/generated/validation/data_quality_report.json`. This is a single local run, not a distributed performance benchmark or proof of downstream reconciliation correctness.

Day 5 regression validation confirmed 19/19 automated Pytest tests, all four validators, 5,890 baseline records and 130 controlled exception scenarios. Ruff reported zero issues and CI subsequently passed on a clean GitHub-hosted runner.

See [Data Quality Validation](docs/data_quality_validation.md).

### Planned Pipeline Controls

Data quality controls will include:

- Schema and mandatory field validation.
- Primary and foreign key checks.
- Duplicate and conflicting identity detection.
- Financial amount validation.
- Currency consistency checks.
- Payment lifecycle transition validation.
- Historical reference integrity.
- Settlement line arithmetic validation.
- Invalid record quarantine.
- Reconciliation control totals.

### Planned Acceptance Tests

| Scenario                           | Expected Behavior                 |
| ---------------------------------- | --------------------------------- |
| Correct full settlement            | MATCHED                           |
| Missing settlement after deadline  | MISSING_SETTLEMENT                |
| Partial settlement before deadline | PARTIALLY_SETTLED                 |
| Partial settlement after deadline  | UNDER_SETTLED                     |
| Excess settlement                  | OVER_SETTLED                      |
| Identical duplicate                | No inflated financial totals      |
| Conflicting duplicate              | Quarantine and exception flag     |
| Multiple valid settlements         | Correct aggregation               |
| Late full settlement               | MATCHED + LATE                    |
| Historical fee change              | Correct effective fee selected    |
| Refund or adjustment               | Correct adjusted expected amount  |
| Orphan settlement                  | Retained and flagged              |
| Out-of-order payment events        | Deterministic lifecycle state     |
| Invalid source record              | Quarantine with reason code       |
| Batch control mismatch             | Independent discrepancy detection |
| Pipeline retry                     | No duplicate business records     |
| Streaming restart                  | Recover without inflated totals   |
| Historical customer update         | Correct SCD2 version              |

The controlled source exception fixtures have passed local validation. The acceptance tests above remain targets for the downstream pipeline; their execution results will be published after implementation.

## Streaming Architecture

The streaming extension is planned to simulate near-real-time payment lifecycle events.

```mermaid
flowchart LR
    A["Python Event Producer"] --> B["Azure Event Hubs"]
    B --> C["Spark Structured Streaming"]
    C --> D["Bronze Delta Tables"]
    D --> E["Silver Validation"]
    E --> F["Affected Gold Reconciliation Records"]
```

Planned streaming controls:

- Kafka-compatible event ingestion.
- Event-time processing.
- Checkpoint-based recovery.
- Duplicate event handling.
- Out-of-order event processing.
- Watermark-based late-data handling.
- Idempotent sink operations.
- Recalculation of affected reconciliation records.

Streaming implementation is subject to Azure resource availability and remaining cloud credits.

## Security and Governance

The security architecture follows least-privilege access principles as a design goal. Development controls implemented on Day 3 include container-scoped ADF storage access through managed identity, Databricks access connector configuration, and Key Vault-backed SQL authentication. ADF has the Key Vault Secrets User role; the project owner has the Secrets Officer role.

SQL administrator authentication is a temporary development choice. Dedicated least-privilege database identities, tighter network isolation, production secret rotation and full audit monitoring remain future hardening tasks. Dynamic client IP changes may require updating the SQL firewall for local access.

Implemented and planned security controls:

- Azure Key Vault for secret management.
- Managed identities where supported.
- Role-Based Access Control (RBAC).
- Secure resource authentication.
- Environment-based local configuration.
- Synthetic data only.
- Source-to-target lineage.
- Audit metadata and traceability.
- Sensitive information exclusion from source control.

Azure credentials, access keys, SAS tokens and connection strings must never be committed to this repository.

## DataOps and CI/CD

GitHub Actions is the implemented continuous integration platform. The workflow runs automatically on pushes and pull requests and supports manual execution. It uses Python 3.12 on a GitHub-hosted runner without Azure credentials.

```mermaid
flowchart LR
    A["Push / Pull Request"] --> B["GitHub Actions"]
    B --> C["Install Dependencies"]
    C --> D["Ruff and Pytest"]
    D --> E["Generate Baseline and Exceptions"]
    E --> F["Run Four Data Quality Validators"]
    F --> G{"All Checks Passed?"}
    G -->|Yes| H["CI Passed"]
    G -->|No| I["Fix and Retest"]
```

| Engineering validation           |     Verified result |
| -------------------------------- | ------------------: |
| SQL incremental source tables    |                   3 |
| CSV/JSON file ingestion datasets |                   4 |
| Baseline banking datasets        |                   9 |
| Baseline records validated       |               5,890 |
| Exception scenarios validated    |                 130 |
| Pytest automated tests           |        19/19 passed |
| Data quality validators          |          4/4 passed |
| Ruff linting issues              |                   0 |
| GitHub Actions CI                | Passed (31 seconds) |

The workflow explicitly generates exception datasets before master validation so that a clean runner does not depend on files previously created on a developer's computer. The initial CI failure was resolved by adding the missing generation step; the second run passed (commit `582a7c3`).

Implemented engineering practices:

- Automated schema-definition, positive and negative transaction tests using Pytest.
- Versioned Ruff configuration in `ruff.toml` and pinned Pytest/Ruff versions.
- Baseline, relational, financial and exception validation with non-zero exit codes on failure.
- Git-based version control and documented ingestion configurations.
- Secret-free local and CI validation; generated datasets remain Git-ignored.

Planned extensions include broader integration tests, automated cloud deployment, PySpark testing and an optional Azure DevOps pipeline demonstration. The current CI workflow does not deploy Azure resources or execute live ADF integration tests.

See [CI workflow](.github/workflows/ci.yml), [automated tests](tests/) and [Incremental Ingestion and Idempotency](docs/incremental-ingestion.md).

## Monitoring and Observability

ADF Monitor and Copy activity outputs have been used to verify pipeline execution, row counts, file counts and retry recovery. Day 5 added SQL watermark and file-ingestion control tables to preserve processing state, attempts and error details. A centralized cross-pipeline audit framework and additional Azure monitoring remain planned.

Planned audit attributes:

```text
run_id
pipeline_name
source_name
watermark_start
watermark_end
start_time
end_time
records_read
records_valid
records_rejected
records_written
execution_status
error_message
```

Operational monitoring will cover:

- Pipeline execution failures.
- Data quality exceptions.
- Settlement SLA violations.
- Reconciliation discrepancies.
- Record count inconsistencies.
- Processing latency.
- Retry and recovery behavior.

## Repository Structure

```text
BankFlow/
|
|-- .github/
|   `-- workflows/          # GitHub Actions CI (ci.yml)
|
|-- architecture/           # Architecture and data model diagrams
|-- config/                 # Non-secret configuration
|   |-- schemas/            # Nine JSON Schema contracts
|   |-- generator_config.json
|   `-- exception_config.json
|-- data/                   # Synthetic samples and test fixtures
|-- docs/                   # Business and technical documentation
|-- infrastructure/         # Azure resource configurations
|-- notebooks/              # Databricks notebooks
|-- pipelines/              # Azure Data Factory configurations
|   `-- adf/
|       |-- datasets/
|       |-- linkedServices/
|       `-- pipelines/      # Full-load and incremental pipeline definitions
|-- reports/                # Power BI reports and screenshots
|-- sql/                    # Source schemas and SQL scripts
|   |-- 01_create_schemas.sql
|   |-- source/              # Four source table DDL scripts
|   |-- control/             # Watermarks and file ingestion control SQL
|   `-- serving/             # Planned serving models
|-- src/                    # Python and PySpark modules
|   |-- api/                # Local FastAPI source service
|   |-- generators/         # Baseline and exception generators
|   |-- loaders/            # SQL connectivity and source data loading
|   `-- validation/         # Independent validators and master runner
|-- streaming/              # Event producer and consumer
|-- tests/                  # Pytest data contracts and recovery test fixture
|
|-- .env.example            # Environment variable template
|-- .gitignore              # Git exclusion rules
|-- LICENSE                 # MIT License
|-- requirements.txt        # Python dependencies
|-- ruff.toml                # Python linting configuration
`-- README.md               # Project documentation
```

The repository structure will evolve as implementation progresses.

## Getting Started

### Prerequisites

For local generation and validation:

- Git
- Python 3.12
- Visual Studio Code or another development environment

For subsequent cloud and reporting phases (not required for local execution):

- Microsoft Azure account
- Azure Data Factory
- ADLS Gen2
- Azure SQL Database
- Azure Databricks or a compatible local Spark environment
- Power BI Desktop

Azure Event Hubs is required only for the planned streaming extension.

### Clone the Repository

```bash
git clone https://github.com/imdhilipkumar/BankFlow-Enterprise-Banking-Transaction-Settlement-Reconciliation-Lakehouse-.git
```

```bash
cd BankFlow-Enterprise-Banking-Transaction-Settlement-Reconciliation-Lakehouse-
```

### Environment Setup

From the repository root, using Windows PowerShell:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m pip check
```

### Generate and Validate Development Data

```powershell
python src/generators/generate_all.py
python src/generators/generate_exceptions.py
python src/validation/run_validation.py
```

```powershell
Get-Content data/generated/validation/data_quality_report.json
```

To run the automated code and contract checks locally:

```powershell
python -m ruff check src tests
python -m pytest tests -v
```

Generated data and reports are Git-ignored. The master generator currently targets the development profile. Source database initialization and cloud connectivity were completed for the development environment on Day 3.

### Azure SQL Source Initialization

Create the source and serving schemas and execute the four source DDL scripts in dependency order before loading data. Install Microsoft ODBC Driver 18 for SQL Server and configure a private local `.env` using `.env.example` as the template.

```powershell
python src/loaders/test_sql_connection.py
python src/loaders/load_source_data.py
```

The loader is intended for initial seeding of empty source tables, not recurring ingestion. Do not rerun it against populated tables. ADF uses the Key Vault secret reference for SQL authentication. Local credentials must remain excluded from Git.

### Run Batch Ingestion

Start the local simulated REST API from the repository root:

```powershell
python -m uvicorn src.api.main:app --host 127.0.0.1 --port 8000
```

Ensure the self-hosted integration runtime is online and the SQL and staged file sources are ready. In ADF Studio, run `pl_ingest_master` and inspect the child pipeline outputs in Monitor. Verify the corresponding raw run folders in ADLS Gen2.

The existing master pipeline continues to invoke the full-load SQL and API children; the file child now skips previously successful immutable source paths. To run incremental SQL ingestion, execute `pl_ingest_sql_incremental` separately. Initialize the watermark and file-ingestion controls using the [SQL control scripts](sql/control/) before first use. Review ADF definitions in [pipelines/adf/pipelines/](pipelines/adf/pipelines/) and configure the required linked services and datasets for the target environment.

Do not use production banking data or commit real credentials.

## Implementation Roadmap

| Day | Milestone                                         | Status                                                       |
| --- | ------------------------------------------------- | ------------------------------------------------------------ |
| 01  | Architecture, business rules and repository setup | Completed                                                    |
| 02  | Source modeling, generation and validation        | Completed (local implementation and validation)              |
| 03  | Azure infrastructure and connectivity             | Core setup complete; Databricks compute verification pending |
| 04  | ADF batch ingestion                               | Implemented and verified                                     |
| 05  | Incremental loading, watermarks and early CI      | Implemented and verified; CI passed                          |
| 06  | Bronze and Silver data processing                 | Planned                                                      |
| 07  | Delta MERGE, SCD2 and historical fee rules        | Planned                                                      |
| 08  | Transaction reconciliation engine                 | Planned                                                      |
| 09  | Batch reconciliation and Gold data models         | Planned                                                      |
| 10  | Failure recovery, backfill and idempotency        | Advanced recovery and downstream idempotency planned         |
| 11  | Event Hubs producer                               | Planned                                                      |
| 12  | Spark Structured Streaming                        | Planned                                                      |
| 13  | Performance optimization and CI/CD                | Planned                                                      |
| 14  | Financial reporting and final documentation       | Planned                                                      |

The primary delivery target is a working batch reconciliation pipeline by Day 10.

Streaming and optional extensions must not delay core financial correctness.

## Performance and Cost Management

### Performance Evaluation

Planned optimization experiments:

- Standard versus broadcast joins.
- Spark execution plan analysis.
- Shuffle reduction.
- Data skew identification and mitigation.
- Partitioning strategies.
- Delta Lake file compaction.
- Incremental processing versus full reloads.

Planned benchmark volumes:

| Dataset Scale                | Purpose                 |
| ---------------------------- | ----------------------- |
| Small deterministic fixtures | Financial correctness   |
| 100,000 transactions         | Baseline processing     |
| 1,000,000 transactions       | Scalability evaluation  |
| 5,000,000 transactions       | Optional stress testing |

Runtime, throughput, shuffle metrics and compute consumption will be measured during implementation.

Day 4 orchestration showed an estimated 32.5% time reduction versus the sum of child activity durations. This is not a controlled benchmark; distributed processing performance remains unverified.

### Infrastructure Cost Planning

| Azure Service            | Planning Allocation (INR) |
| ------------------------ | ------------------------: |
| Azure Databricks         |                     2,500 |
| Azure SQL Database       |                       600 |
| Azure Data Factory       |                       500 |
| Azure Event Hubs         |                       400 |
| ADLS Gen2                |                       200 |
| Key Vault and Monitoring |                       200 |
| Contingency              |                       600 |
| Total Planning Ceiling   |                     5,000 |

These original proposal allocations are planning estimates, not current Azure price quotations or actual expenditure.

### Day 3 Cost Controls (December 3, 2026)

| Metric                              |    Observed value |
| ----------------------------------- | ----------------: |
| Remaining Azure trial credits       |     INR 16,922.40 |
| Trial credit expiry shown in portal | December 17, 2026 |
| December actual cost displayed      |        INR 241.67 |
| December forecast displayed         |      INR 3,464.70 |
| Subscription monthly budget         |         INR 7,000 |
| Actual-cost alert thresholds        |    50%, 80%, 100% |

The INR 7,000 monitoring budget is distinct from the original INR 5,000 project planning ceiling. Alerts are notifications, not automatic spending limits. The displayed costs and forecast are subscription-level snapshots, not isolated BankFlow costs or guaranteed final charges.

The Databricks-managed NAT gateway and public IP can incur charges even when compute is stopped. Keep compute stopped when idle, retain the configured 10-minute auto-termination setting, and review costs regularly. Do not manually remove managed networking resources while the workspace is needed. The free Azure SQL tier has overage billing disabled in the observed configuration. Classic Databricks compute has a regional capacity/CPU quota warning; use a compatible local Spark fallback if required.

Implementation will prioritize available free credits, local development alternatives and short-lived cloud resources.

Paid upgrades are outside the current scope unless explicitly approved.

## Reporting and Analytics

The planned Power BI reporting layer will provide visibility into:

- Total transaction volume.
- Payment success rate.
- Expected versus actual settlement amounts.
- Outstanding settlement balances.
- Missing and partial settlements.
- Under-settlements and over-settlements.
- Processing fee discrepancies.
- Settlement SLA compliance.
- Provider performance.
- Settlement batch exceptions.

Financial aggregations will remain currency-specific.

Dashboard screenshots and validated reporting results will be added after implementation.

## Project Scope and Limitations

BankFlow is an educational, enterprise-style data engineering prototype.

The project uses:

- Fictional banking entities.
- Synthetic financial datasets.
- Simplified payment lifecycle rules.
- Configurable settlement assumptions.
- Calendar-day settlement cycles for the prototype.
- INR-only processing; UTC storage and IST business time.
- One confirmed settlement per successful baseline payment; partial fixtures currently contain a single incomplete line.
- Pending adjustments only in the baseline; completed adjustment and general multi-part reconciliation remain planned.
- Development-scale validation only; integration and production-scale runs remain unverified.

BankFlow is not:

- A production payment processing system.
- An authoritative banking ledger.
- A real-time fraud prevention platform.
- A regulatory-certified financial system.

Cloud features depend on subscription eligibility, resource quotas and available credits. Day 4 source-to-raw batch ingestion and Day 5 incremental SQL/file ingestion have been verified at development scale. Binary record-level verification, downstream deduplication, distributed financial correctness, automated cloud deployment and production-scale performance remain unverified. Databricks classic compute startup remains a known risk; Event Hubs, production-grade security and centralized monitoring remain pending.

## Documentation

Available project documentation:

- [Business requirements](docs/business_requirements.md)
- [Payment lifecycle](docs/payment_lifecycle.md)
- [Solution architecture](docs/architecture.md)
- [Reconciliation rules](docs/reconciliation_rules.md)
- [Acceptance tests](docs/acceptance_tests.md)
- [Source data contracts](docs/source_data_contracts.md)
- [Synthetic data generation](docs/data_generation.md)
- [Data quality validation](docs/data_quality_validation.md)
- [Azure infrastructure](docs/azure_infrastructure.md)
- [ADF batch ingestion](docs/adf_batch_ingestion.md)
- [Incremental ingestion and idempotency](docs/incremental-ingestion.md)
- [SQL control scripts](sql/control/)
- [ADF pipeline definitions](pipelines/adf/pipelines/)
- [GitHub Actions CI](.github/workflows/ci.yml)
- [Development log](docs/development_log.md)

Day 3 infrastructure and cost controls, Day 4 ingestion configuration and Day 5 incremental processing, file recovery and CI results are recorded in the linked documentation. A detailed recovery runbook, benchmark results and cost analysis will be added during later milestones.

## Author

**Dhilip Kumar**

Data Engineering | Azure | Python | SQL | PySpark

[GitHub](https://github.com/imdhilipkumar) |
[Portfolio](https://imdhilipkumar.github.io/)

## License

This project is licensed under the MIT License.

See the [LICENSE](LICENSE) file for details.

---

**BankFlow — Reliable Data Pipelines. Accurate Financial Reconciliation. Trusted Analytics.**
