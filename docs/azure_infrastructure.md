# BankFlow — Azure Infrastructure Documentation

## 1. Overview

BankFlow is an enterprise-style banking transaction and settlement reconciliation lakehouse designed using Microsoft Azure, Azure Data Factory, Azure Databricks, PySpark, Delta Lake, and Azure SQL Database.

The infrastructure supports:

- Multi-source batch data ingestion.
- Incremental data processing.
- Medallion architecture.
- Transaction and settlement reconciliation.
- Secure credential management.
- Data quality validation and quarantine.
- Future event-driven streaming.
- Cost monitoring and operational governance.

**Environment:** Development
**Data classification:** Synthetic banking data
**Business timezone:** Asia/Kolkata
**Timestamp storage standard:** UTC
**Currency:** INR

---

## 2. Azure Resource Inventory

| Resource                    | Resource Name                  | Purpose                           |
| --------------------------- | ------------------------------ | --------------------------------- |
| Subscription                | Azure subscription 1           | Azure resource management         |
| Resource Group              | Dk                             | Primary resource organization     |
| Storage Account             | dkdatahub2026                  | ADLS Gen2 data lake               |
| Storage Container           | bankflow                       | BankFlow data storage             |
| SQL Server                  | dksqlserverhub                 | Relational database hosting       |
| SQL Database                | dk_datahub_db                  | Source and serving database       |
| Data Factory                | dk-adf-hub                     | Data ingestion and orchestration  |
| Databricks Workspace        | dk-databricks-hub              | Distributed data processing       |
| Databricks Compute          | Bankflow-compute               | PySpark and Delta Lake processing |
| Databricks Access Connector | unity-catalog-access-connector | Managed identity storage access   |
| Key Vault                   | dk-bankflow-kv                 | Secure secret management          |
| Budget                      | BankFlow-Budget                | Cost monitoring and alerts        |
| NAT Gateway                 | nat-gateway                    | Databricks outbound networking    |

Primary deployment region: Central India.

Event Hubs will be configured during the streaming implementation phase, subject to subscription availability and remaining credits.

---

## 3. Azure SQL Database

### 3.1 Configuration

| Property             | Configuration                       |
| -------------------- | ----------------------------------- |
| Server               | dksqlserverhub.database.windows.net |
| Database             | dk_datahub_db                       |
| Compute tier         | General Purpose Serverless          |
| Hardware             | Gen5                                |
| Maximum compute      | 2 vCores                            |
| Pricing              | Azure SQL free offer                |
| Overage billing      | Disabled                            |
| Transport encryption | Mandatory                           |
| Authentication       | SQL authentication                  |

### 3.2 Database Schemas

- `source`: Operational source-system tables.
- `serving`: Planned analytical serving tables.

### 3.3 Source Tables

| Table                     | Initial Records |
| ------------------------- | --------------: |
| source.customers          |             100 |
| source.accounts           |             150 |
| source.transactions       |           1,000 |
| source.fee_configurations |              32 |
| Total                     |           1,282 |

Synthetic source data was generated using Python and loaded into Azure SQL Database using SQLAlchemy and Microsoft ODBC Driver 18.

The source loading process includes schema validation, transactional inserts, record-count verification, and protection against accidental duplicate loading.

### 3.4 Connectivity

- VS Code SQL connectivity established.
- Python database connectivity established.
- Source data loading completed.
- ADF SQL linked service connectivity established.
- SQL password integrated with Azure Key Vault.

### 3.5 Network Access

SQL Database access is controlled through server firewall configuration.

The development machine uses a dynamic public IP address. Its firewall rule may require updates when the internet service provider changes the assigned IP address.

This is a development environment limitation.

---

## 4. Azure Data Lake Storage Gen2

### 4.1 Configuration

| Property               | Configuration             |
| ---------------------- | ------------------------- |
| Storage account        | dkdatahub2026             |
| Container              | bankflow                  |
| Performance            | Standard                  |
| Redundancy             | Locally Redundant Storage |
| Hierarchical namespace | Enabled                   |
| Access tier            | Hot                       |
| Anonymous access       | Disabled                  |
| Secure transfer        | Enabled                   |

### 4.2 Storage Directory Structure

```text
bankflow/
├── source/
│   ├── csv/
│   └── json/
├── raw/
├── bronze/
├── silver/
├── gold/
├── quarantine/
└── checkpoints/
```

### 4.3 Directory Responsibilities

| Directory   | Responsibility                                    |
| ----------- | ------------------------------------------------- |
| source      | Simulated external source files                   |
| raw         | Original data landed through ingestion pipelines  |
| bronze      | Raw structured Delta Lake datasets                |
| silver      | Validated, standardized and deduplicated datasets |
| gold        | Reconciliation results and analytical models      |
| quarantine  | Invalid or rejected records                       |
| checkpoints | Streaming processing state and recovery           |

### 4.4 Source Files

| File                         | Format | Records |
| ---------------------------- | ------ | ------: |
| settlements.csv              | CSV    |     896 |
| settlement_batches.csv       | CSV    |     648 |
| payment_events.json          | JSON   |   3,000 |
| transaction_adjustments.json | JSON   |      50 |
| Total                        |        |   4,594 |

The settlement files include intentionally generated financial exceptions for reconciliation testing.

The source directory simulates external file delivery. Production ingestion pipelines will copy source files into the raw landing layer.

---

## 5. Azure Data Factory

Azure Data Factory provides managed data ingestion and pipeline orchestration.

### 5.1 Linked Services

| Linked Service        | Type               | Purpose                        |
| --------------------- | ------------------ | ------------------------------ |
| AzureSqlDatabase1     | Azure SQL Database | Relational source connectivity |
| AzureDataLakeStorage1 | ADLS Gen2          | Data lake connectivity         |
| Bankflow_rest_api     | REST               | Simulated payment provider API |
| bankflow_keyvault     | Azure Key Vault    | Secure secret retrieval        |
| AzureBlobStorage1     | Azure Blob Storage | Existing legacy connection     |

The ADLS Gen2 linked service is the preferred storage connection for BankFlow.

### 5.2 Authentication

- ADLS Gen2: System-assigned managed identity.
- Azure Key Vault: System-assigned managed identity.
- Azure SQL Database: SQL authentication with Key Vault secret reference.
- REST API: Simulated development API.

### 5.3 Planned Pipeline Responsibilities

- Incremental extraction from Azure SQL Database.
- CSV and JSON file ingestion.
- REST API ingestion.
- Raw data landing.
- Pipeline parameterization.
- Watermark management.
- Retry and failure handling.
- Databricks transformation orchestration.
- Pipeline execution monitoring.

Pipeline implementation is scheduled for subsequent development phases.

---

## 6. Simulated REST API

A local FastAPI application simulates the payment provider source system.

| Endpoint               | Purpose                      |
| ---------------------- | ---------------------------- |
| GET /                  | API information              |
| GET /health            | Service health verification  |
| GET /payment-providers | Payment provider master data |
| GET /docs              | Swagger API documentation    |

The API provides four fictional payment providers:

- NovaPay
- SwiftPay
- BharatPay Connect
- PrimePay

The local API must remain available when accessed through a compatible integration runtime.

No real banking or payment provider API is used.

---

## 7. Azure Databricks

Azure Databricks provides distributed processing using Apache Spark, PySpark and Delta Lake.

### 7.1 Compute Configuration

| Property         | Configuration               |
| ---------------- | --------------------------- |
| Compute name     | Bankflow-compute            |
| Policy           | Personal Compute            |
| Runtime          | Databricks Runtime 16.4 LTS |
| Apache Spark     | 3.5.2                       |
| Scala            | 2.13                        |
| Node type        | Standard_D4ds_v5            |
| Memory           | 16 GB                       |
| CPU              | 4 cores                     |
| Cluster mode     | Single node                 |
| DBU consumption  | 1 DBU/hour                  |
| Photon           | Disabled                    |
| Auto-termination | 10 minutes                  |

The configured single-node compute is intended for development and initial integration testing.

Compute is stopped when not required to minimize resource consumption.

### 7.2 Unity Catalog Configuration

| Property              | Configuration                  |
| --------------------- | ------------------------------ |
| Storage credential    | bankflow_storage_credential    |
| External location     | bankflow_external_location     |
| Authentication        | Azure managed identity         |
| Access connector      | unity-catalog-access-connector |
| Read-only restriction | Disabled                       |
| File events           | Disabled                       |
| Fallback mode         | Disabled                       |

External location:

```text
abfss://bankflow@dkdatahub2026.dfs.core.windows.net/
```

### 7.3 Connectivity Validation

The external location connection test confirmed:

- Read permission.
- List permission.
- Write permission.
- Delete permission.
- Storage path existence.
- Hierarchical namespace availability.

Notebook-level storage directory listing was also successfully verified.

A temporary Delta Lake connectivity test was performed in the Bronze directory and subsequently cleaned up.

### 7.4 File Events

Managed file events are disabled during the initial batch implementation.

This avoids unnecessary event notification configuration and additional permissions until event-based ingestion is required.

---

## 8. Identity and Access Management

BankFlow uses managed identities and Azure role-based access control to reduce dependence on manually distributed credentials.

### 8.1 Role Assignments

| Identity                    | Role                          | Scope              |
| --------------------------- | ----------------------------- | ------------------ |
| ADF managed identity        | Storage Blob Data Contributor | bankflow container |
| Databricks access connector | Storage Blob Data Contributor | bankflow container |
| Databricks access connector | Storage Blob Delegator        | Storage account    |
| Project owner               | Key Vault Secrets Officer     | BankFlow Key Vault |
| ADF managed identity        | Key Vault Secrets User        | BankFlow Key Vault |

### 8.2 Storage Delegation

The Storage Blob Delegator role allows the Databricks access connector to request user delegation keys.

This permission is assigned at storage-account scope because delegation-key generation is a storage-account-level operation.

Container-level data permissions restrict access to the BankFlow storage container.

### 8.3 Security Principles

- Prefer managed identities where supported.
- Apply resource-level access permissions.
- Avoid hardcoding passwords and storage keys.
- Keep local environment files outside version control.
- Use encrypted connections.
- Separate development access from future production access.
- Use synthetic data only.

---

## 9. Azure Key Vault

### 9.1 Configuration

| Property         | Configuration   |
| ---------------- | --------------- |
| Vault name       | dk-bankflow-kv  |
| Region           | Central India   |
| Pricing tier     | Standard        |
| Permission model | Azure RBAC      |
| Soft delete      | Enabled         |
| Retention        | 7 days          |
| Purge protection | Disabled        |
| Network access   | Public endpoint |

Vault URI:

```text
https://dk-bankflow-kv.vault.azure.net/
```

### 9.2 Secret Inventory

| Secret Name           | Purpose                           |
| --------------------- | --------------------------------- |
| bankflow-sql-password | Azure SQL authentication password |

Secret values are intentionally excluded from documentation and source control.

### 9.3 ADF Integration

Azure Data Factory retrieves the SQL password from Azure Key Vault using its system-assigned managed identity.

The SQL linked service references the latest version of the secret.

This allows password rotation through Key Vault without embedding the password directly in pipeline configuration.

---

## 10. Infrastructure Connectivity Status

| Connectivity Test                      | Status  |
| -------------------------------------- | ------- |
| Local Python to Azure SQL              | Passed  |
| VS Code to Azure SQL                   | Passed  |
| Azure SQL source data loading          | Passed  |
| ADF to ADLS Gen2                       | Passed  |
| ADF SQL linked service using Key Vault | Passed  |
| Databricks external location           | Passed  |
| Databricks notebook storage listing    | Passed  |
| Local REST API endpoint                | Passed  |
| End-to-end ingestion pipelines         | Pending |
| Event Hubs streaming connectivity      | Pending |

---

## 11. Infrastructure Issues and Resolutions

### 11.1 Dynamic SQL Firewall IP

**Issue:** Local public IP changes periodically, causing SQL firewall connection failures.

**Resolution:** Update the development firewall rule when required and retry the connection.

**Future improvement:** Evaluate stable, restricted network connectivity for production deployment.

### 11.2 Databricks External Location Credential Update

**Issue:** Existing managed file-event dependencies prevented the storage credential from being updated.

**Resolution:** Configure the BankFlow external location with the dedicated storage credential and disable managed file events for batch development.

### 11.3 User Delegation Key Authorization

**Issue:** Databricks notebook access failed with a user delegation key authorization error.

**Resolution:** Assign the Storage Blob Delegator role to the Databricks access connector at storage-account scope.

**Result:** Notebook-level storage listing succeeded.

### 11.4 Delta Write Mode Compatibility

**Issue:** The initial Delta write operation returned an unsupported error for the `errorifexists` write mode.

**Resolution:** Use a supported write mode for the temporary connectivity test.

Production write operations will implement explicit idempotency and overwrite safeguards.

### 11.5 Empty Directory Display

**Issue:** Displaying an empty directory listing caused Spark schema inference failure.

**Resolution:** Inspect the directory listing directly instead of converting an empty result into a displayed table.

### 11.6 Databricks CPU Quota

**Issue:** Azure reported insufficient available CPU quota for the configured four-core compute.

**Status:** Potential infrastructure blocker.

**Mitigation:** Evaluate available compute options or local PySpark processing if the configured compute cannot start.

---

## 12. Cost Management

### 12.1 Credit Status

Recorded on December 3, 2026.

| Property                           |             Value |
| ---------------------------------- | ----------------: |
| Remaining Azure credits            |     INR 16,922.40 |
| Credit expiration                  | December 17, 2026 |
| Recorded December spending         |        INR 241.67 |
| Azure forecast through December 15 |      INR 1,679.34 |
| Monthly budget                     |         INR 7,000 |

### 12.2 Recorded December Expenses

| Service                     | Recorded Cost (INR) |
| --------------------------- | ------------------: |
| NAT Gateway                 |              217.41 |
| Virtual network / public IP |               24.16 |
| Storage                     |                0.08 |
| Azure Data Factory          |                0.03 |

Small rounding differences may occur between displayed service-level and total costs.

### 12.3 Remaining Implementation Estimate

| Service                   | Estimated Cost (INR) |
| ------------------------- | -------------------: |
| Databricks compute        |                2,805 |
| NAT Gateway and public IP |                1,350 |
| Azure Data Factory        |                  350 |
| Azure SQL Database        |                    0 |
| ADLS Gen2                 |                   50 |
| Event Hubs                |                  400 |
| Azure Key Vault           |                   10 |
| Monitoring                |                  100 |
| Contingency               |                  500 |
| Total                     |                5,565 |

Planning assumptions:

- Approximately 33 hours of Databricks compute.
- Conservative compute rate of INR 85 per hour.
- Approximately 11 remaining implementation days.
- SQL usage remains within the free allowance.
- Event Hubs usage is limited to short development sessions.
- Existing networking resources remain provisioned.

These values are planning estimates, not guaranteed Azure prices.

The revised estimate exceeds the original INR 5,000 project allocation by INR 565, primarily due to ongoing networking expenses.

### 12.4 Budget Configuration

| Property            | Value                |
| ------------------- | -------------------- |
| Budget name         | BankFlow-Budget      |
| Scope               | Azure subscription 1 |
| Reset period        | Monthly              |
| Amount              | INR 7,000            |
| Creation date       | December 1, 2026     |
| Expiration date     | November 30, 2028    |
| Notification method | Email                |
| Action group        | None                 |

| Alert Threshold | Amount (INR) |
| --------------- | -----------: |
| 50%             |        3,500 |
| 80%             |        5,600 |
| 100%            |        7,000 |

Budget alerts are informational and do not automatically stop resources.

### 12.5 Cost Optimization Strategy

- Stop Databricks compute after notebook execution.
- Retain 10-minute compute auto-termination.
- Use small datasets during development.
- Scale datasets only during performance testing.
- Monitor NAT Gateway and public IP charges.
- Keep SQL overage billing disabled.
- Provision Event Hubs only when required.
- Review Azure Cost Management regularly.
- Avoid upgrading to pay-as-you-go without explicit approval.

---

## 13. Development Environment Limitations

The current infrastructure is designed for a portfolio-scale development environment rather than a production banking deployment.

Known limitations include:

- Azure free-trial expiration.
- Regional compute quota and capacity restrictions.
- Dynamic development-machine public IP.
- Public service endpoints.
- Temporary SQL administrator authentication.
- Local simulated REST API availability.
- Disabled managed file events.
- Continuous networking resource charges.
- Production monitoring and disaster recovery not yet implemented.

Future production improvements include private networking, dedicated least-privilege database identities, stronger secret lifecycle policies, automated infrastructure deployment, centralized monitoring and disaster recovery.

---

## 14. Infrastructure Cleanup Strategy

Before the Azure credit expiration:

1. Export required notebooks and pipeline definitions.
2. Preserve project documentation and source code in GitHub.
3. Export required analytical results and testing evidence.
4. Stop active compute and pipeline triggers.
5. Review streaming resources and monitoring services.
6. Remove unnecessary Azure resources after verifying backups.
7. Confirm that remaining billable resources are no longer required.

Databricks-managed networking resources must not be manually deleted without evaluating their workspace dependencies.

---

## 15. Day 3 Outcome

The BankFlow development infrastructure has been provisioned and core connectivity has been established.

Completed capabilities:

- Azure SQL source database preparation.
- Synthetic source data loading.
- ADLS Gen2 storage organization.
- ADF linked service configuration.
- Simulated REST API development.
- Databricks Unity Catalog storage integration.
- Managed identity and RBAC configuration.
- Azure Key Vault secret management.
- Cost estimation and budget alerts.

The next implementation phase focuses on batch ingestion pipelines, raw data landing, parameterization and incremental data extraction.

**Status:** Core infrastructure ready for batch pipeline development, subject to compute availability and runtime connectivity requirements.

**Last updated:** December 3, 2026.
