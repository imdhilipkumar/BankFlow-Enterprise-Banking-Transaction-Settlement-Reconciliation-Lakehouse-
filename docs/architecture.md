# BankFlow - Solution Architecture

| Attribute | Value |
|---|---|
| Architecture version | V2.0 |
| Architecture pattern | Medallion Lakehouse |
| Cloud platform | Microsoft Azure |
| Processing | Batch-first with streaming extension |
| Status | Proposed architecture |

## 1. End-to-End Architecture

```mermaid
flowchart TD

    subgraph Sources["Batch Source Systems"]
        SQL["Azure SQL"]
        CSV["CSV Settlement Files"]
        JSON["JSON Payment Events"]
        API["Simulated API"]
    end

    SQL --> ADF
    CSV --> ADF
    JSON --> ADF
    API --> ADF

    ADF["Azure Data Factory"] --> RAW["ADLS Gen2 Raw Landing"]

    subgraph Streaming["Planned Streaming Extension"]
        PRODUCER["Python Event Producer"]
        EH["Azure Event Hubs"]
        SS["Spark Structured Streaming"]
        PRODUCER --> EH --> SS
    end

    subgraph Lakehouse["Databricks + PySpark + Delta Lake"]
        BRONZE["Bronze: Source Evidence"]
        SILVER["Silver: Validation, Deduplication, SCD2"]
        QUARANTINE["Quarantine"]
        GOLD["Gold: Financial Reconciliation"]
        MARTS["Facts, Dimensions and KPIs"]

        BRONZE --> SILVER
        SILVER --> QUARANTINE
        SILVER --> GOLD
        GOLD --> MARTS
    end

    RAW --> BRONZE
    SS --> BRONZE

    MARTS --> SERVING["Azure SQL Serving"]
    SERVING --> PBI["Power BI"]

    SECURITY["Key Vault / Identity / RBAC"]
    CI["GitHub Actions / pytest / Ruff"]
    MONITOR["Azure Monitor / Audit Logs"]

    SECURITY -.-> ADF
    SECURITY -.-> SILVER
    CI -.-> SILVER
    CI -.-> GOLD
    MONITOR -.-> ADF
    MONITOR -.-> GOLD

    classDef bronze fill:#E8C3A0,stroke:#B87333,color:#111827
    classDef silver fill:#E2E8F0,stroke:#64748B,color:#111827
    classDef gold fill:#FEF3C7,stroke:#CA8A04,color:#111827
    classDef error fill:#FEE2E2,stroke:#DC2626,color:#111827

    class BRONZE bronze
    class SILVER silver
    class GOLD,MARTS gold
    class QUARANTINE error
```

## 2. Component Responsibilities

| Component | Responsibility |
|---|---|
| Azure SQL Database | Source records and analytics serving |
| Azure Data Factory | Batch ingestion and orchestration |
| ADLS Gen2 | Raw and curated storage |
| Azure Databricks | Distributed processing environment |
| PySpark | Validation, transformation and reconciliation |
| Delta Lake | Transactional table management |
| Event Hubs | Kafka-compatible event ingestion |
| Structured Streaming | Incremental event processing |
| Power BI | Financial reporting |
| Key Vault | Secret management |
| Managed Identity and RBAC | Resource authentication and authorization |
| GitHub Actions | Automated code validation |
| Azure DevOps | Optional CI pipeline demonstration |
| Azure Monitor | Operational monitoring |

## 3. Storage Layout

Proposed logical ADLS paths:

```text
bankflow/
|-- raw/
|-- bronze/
|-- silver/
|-- gold/
|-- quarantine/
`-- checkpoints/
```

Exact containers and physical paths will be configured
during infrastructure implementation.

## 4. Medallion Processing

### Raw Landing

- Preserve original batch source files.
- Maintain source file identifiers.
- Retain extraction and ingestion metadata.
- Support replay and recovery.

### Bronze

- Source-specific Delta tables.
- Preserve original source evidence.
- Record ingestion timestamps and run IDs.
- Retain streaming offsets where applicable.

### Silver

- Enforce source schemas.
- Validate keys and financial amounts.
- Deduplicate deterministically.
- Validate payment lifecycle transitions.
- Maintain customer SCD Type 2.
- Resolve effective-dated fee configurations.
- Apply supported CDC semantics.
- Use Delta MERGE for idempotent writes.
- Quarantine malformed or conflicting records.

### Gold

- Recompute affected transaction and batch keys.
- Calculate financial reconciliation results.
- Maintain independent SLA and exception information.
- Publish dimensional models and provider KPIs.
- Record reconciliation as-of time and rule version.

## 5. Source Relationship Model

```mermaid
erDiagram
    CUSTOMERS ||--o{ ACCOUNTS : owns
    ACCOUNTS ||--o{ TRANSACTIONS : participates_in
    PAYMENT_PROVIDERS ||--o{ TRANSACTIONS : processes
    PAYMENT_PROVIDERS ||--o{ FEE_CONFIGURATIONS : defines
    PAYMENT_PROVIDERS ||--o{ SETTLEMENT_BATCHES : submits
    TRANSACTIONS ||--o{ PAYMENT_EVENTS : generates
    TRANSACTIONS ||--o{ SETTLEMENTS : receives
    TRANSACTIONS ||--o{ TRANSACTION_ADJUSTMENTS : has
    SETTLEMENT_BATCHES ||--o{ SETTLEMENTS : contains
```

Each eligible payment must resolve exactly one applicable
historical fee rule.

Unmatched settlements must be retained for investigation.

The diagram represents intended business relationships,
not a requirement to discard unmatched source records.

## 6. Incremental Ingestion

```mermaid
flowchart TD
    A[Read Previous Watermark] --> B[Capture Stable Upper Bound]
    B --> C[Extract Changed Records]
    C --> D[Land Data Durably]
    D --> E{Landing Successful?}
    E -->|Yes| F[Commit Watermark]
    E -->|No| G[Retain Previous Watermark]
    G --> H[Retry Safely]
    H --> C
```

Use tie-breakers or overlap with deduplication to handle
identical update timestamps.

Watermarks alone cannot capture source deletions.

Deletes require supported CDC or explicit tombstones.

## 7. Historical Data Processing

Customer SCD2 records must maintain:

- Surrogate customer key.
- Customer business key.
- Effective start timestamp.
- Effective end timestamp.
- Current-record indicator.

Use non-overlapping half-open effective intervals:

```text
[valid_from, valid_to)
```

Historical customer and fee joins use transaction event time.

## 8. Gold Data Model

### Dimensions

| Table | Grain |
|---|---|
| dim_customer_scd2 | One customer version |
| dim_account | One account |
| dim_payment_provider | One provider |
| dim_fee_configuration | One effective fee version |
| dim_date | One calendar date |

### Facts

| Table | Grain |
|---|---|
| fact_transactions | One transaction |
| fact_settlements | One unique provider settlement line |
| fact_settlement_batches | One provider, batch and currency |
| fact_transaction_adjustments | One adjustment |
| fact_settlement_reconciliation | One transaction, provider and currency per as-of snapshot |

### Aggregates

| Table | Grain |
|---|---|
| agg_daily_payment_kpis | Date, provider, channel and currency |
| agg_provider_performance | Date, provider and currency |

Aggregate settlement lines before joining to transaction
facts to prevent financial double counting.

## 9. Orchestration

ADF coordinates batch ingestion and job execution.

Databricks Workflows manage dependent Spark tasks.

Planned execution sequence:

1. Extract source data.
2. Land raw files.
3. Process Bronze.
4. Validate and transform Silver.
5. Execute reconciliation.
6. Publish Gold.
7. Load serving datasets.
8. Record audit results.

## 10. Streaming Extension

```mermaid
flowchart LR
    A[Python Producer] --> B[Event Hubs]
    B --> C[Structured Streaming]
    C --> D[Bronze Delta]
    D --> E[Silver]
    E --> F[Recompute Affected Gold Keys]
```

Planned controls:

- Event-time processing.
- Checkpoint-based recovery.
- Duplicate detection.
- Late-event handling.
- Idempotent sink operations.
- Replay of retained source evidence.

Checkpoints alone do not guarantee end-to-end
exactly-once processing.

## 11. Security

- Least-privilege RBAC.
- Managed identities where supported.
- Azure Key Vault for secrets.
- No credentials in source control.
- Synthetic datasets only.
- Documented lineage and masking examples.

## 12. Monitoring and Audit

Record the following execution attributes:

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

Monitor pipeline failures, reconciliation exceptions
and settlement SLA violations.

## 13. DataOps

- Modular Python and PySpark code.
- pytest for automated testing.
- Ruff for code quality.
- GitHub Actions for continuous integration.
- Optional Azure Pipelines equivalent.
- Documented and validated deployment configuration.

Automated deployment will not be claimed until demonstrated.

## 14. Infrastructure Planning

| Service | Proposed Configuration |
|---|---|
| Resource group | Dedicated project resource group |
| ADLS Gen2 | Standard LRS, hierarchical namespace |
| Azure SQL | Small database or eligible free offer |
| ADF | Parameterized batch pipelines |
| Databricks | Small supported job compute |
| Event Hubs | Kafka-compatible tier, subject to eligibility |
| Key Vault | Least-privilege secret management |
| Azure Monitor | Selective diagnostic logging |

## 15. Budget Planning

| Service | Allocation (INR) |
|---|---:|
| Databricks | 2,500 |
| Azure SQL | 600 |
| Azure Data Factory | 500 |
| Event Hubs | 400 |
| ADLS Gen2 | 200 |
| Key Vault and monitoring | 200 |
| Contingency | 600 |
| Total | 5,000 |

This is a planning ceiling, not actual expenditure
or a current Azure price quotation.

Use available free credits and local alternatives.

Review region-specific pricing before provisioning.

Budget alerts do not automatically stop spending.

Paid upgrades require explicit approval.

## 16. Implementation Status

Architecture documented.

Cloud connectivity, pipeline execution, security controls
and performance measurements remain to be validated.

Reference: BankFlow V2.0 Project Proposal, Sections 1,
4-6, 10-15.
