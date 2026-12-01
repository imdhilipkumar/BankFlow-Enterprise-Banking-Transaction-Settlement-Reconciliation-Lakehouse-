# BankFlow - Source Data Contracts

## 1. Overview

BankFlow is an enterprise-style banking transaction and settlement
reconciliation lakehouse designed to process data from multiple source
systems.

This document defines the source datasets, data contracts, relationships,
validation requirements, and ingestion strategies used in the project.

All datasets contain synthetic data generated for development and testing.
No real customer information or financial records are used.

## 2. Source System Mapping

| Dataset                 | Source System      | Format    | Record Grain                    |
| ----------------------- | ------------------ | --------- | ------------------------------- |
| customers               | Azure SQL Database | SQL Table | One customer                    |
| accounts                | Azure SQL Database | SQL Table | One bank account                |
| transactions            | Azure SQL Database | SQL Table | One payment transaction         |
| payment_events          | File / Event Hubs  | JSON      | One payment event               |
| payment_providers       | Simulated REST API | JSON      | One payment provider            |
| fee_configurations      | Azure SQL Database | SQL Table | One historical fee rule version |
| settlement_batches      | External Provider  | CSV       | One settlement batch            |
| settlements             | External Provider  | CSV       | One settlement line             |
| transaction_adjustments | External File      | JSON      | One financial adjustment        |

## 3. Source Data Contracts

All machine-readable data contracts are maintained in:

`config/schemas/`

### 3.1 Customers

- Schema: `customers.json`
- Primary key: `customer_id`
- Purpose: Maintain customer master information.
- Fields: customer_id, name, city, kyc_status, customer_status,
  created_at, updated_at.
- Incremental extraction column: updated_at.

### 3.2 Accounts

- Schema: `accounts.json`
- Primary key: `account_id`
- Foreign key: `customer_id`
- Purpose: Maintain bank account information and customer ownership.
- Fields: account_id, customer_id, account_type, currency,
  account_status, opened_at, updated_at.
- Supported account types: SAVINGS, CURRENT, CREDIT_CARD.
- Incremental extraction column: updated_at.

### 3.3 Transactions

- Schema: `transactions.json`
- Primary key: `transaction_id`
- Logical foreign keys: source_account_id, destination_account_id,
  provider_id.
- Purpose: Maintain original payment transaction records.
- Fields: transaction_id, source_account_id, destination_account_id,
  provider_id, provider_payment_ref, amount_minor, currency,
  payment_channel, initiated_at, source_system, updated_at.
- Supported channels: UPI, CARD, NET_BANKING, WALLET.
- Incremental extraction column: updated_at.

### 3.4 Payment Events

- Schema: `payment_events.json`
- Primary key: `event_id`
- Foreign key: `transaction_id`
- Purpose: Maintain payment lifecycle history.
- Fields: event_id, transaction_id, event_type, event_time,
  event_sequence, producer_timestamp, schema_version.
- Supported events: INITIATED, PROCESSING, SUCCESS, FAILED.
- Initial schema version: 1.0.
- Batch ingestion: JSON files.
- Future streaming ingestion: Azure Event Hubs.

### 3.5 Payment Providers

- Schema: `payment_providers.json`
- Primary key: `provider_id`
- Purpose: Maintain payment provider information and settlement
  SLA configuration.
- Fields: provider_id, provider_name, provider_type,
  settlement_cycle, timezone, cutoff_time, currency, status.
- Supported settlement cycles: T+0, T+1, T+2, T+3.
- Source: Simulated REST API.

### 3.6 Fee Configurations

- Schema: `fee_configurations.json`
- Primary key: `fee_config_id`
- Logical foreign key: `provider_id`
- Purpose: Maintain historical payment processing fee rules.
- Fields: fee_config_id, provider_id, channel, currency, fee_type,
  rate_bps, fixed_fee_minor, min_fee_minor, max_fee_minor,
  effective_from, effective_to.
- Supported fee types: PERCENTAGE, FIXED, COMBINED.
- Fee rates are represented using integer basis points.
- A null effective_to represents an open-ended fee rule.
- Historical fee rules must not overlap for the same provider,
  channel, and currency.

### 3.7 Settlement Batches

- Schema: `settlement_batches.json`
- Composite primary key: provider_id + batch_id.
- Purpose: Maintain provider-declared settlement batch control totals.
- Fields: provider_id, batch_id, currency, settlement_date,
  declared_count, declared_gross_minor, declared_fee_minor,
  declared_net_minor, received_at, source_file_id, status.
- Used for batch-level financial reconciliation.

### 3.8 Settlements

- Schema: `settlements.json`
- Composite primary key: provider_id + settlement_id.
- Composite foreign key: provider_id + batch_id.
- Purpose: Maintain individual settlement records.
- Fields: provider_id, settlement_id, batch_id, transaction_id,
  provider_payment_ref, gross_minor, fee_minor, net_minor,
  currency, settlement_date, settled_at, status, source_file_id.
- Supports multiple and partial settlements.
- At least one transaction identifier must be available.
- Confirmed settlements require a settled_at timestamp.
- Only confirmed settlements contribute to actual settled amounts.

### 3.9 Transaction Adjustments

- Schema: `transaction_adjustments.json`
- Primary key: `adjustment_id`
- Foreign key: `original_transaction_id`
- Purpose: Maintain financial adjustments without modifying the
  original transaction.
- Fields: adjustment_id, original_transaction_id, type,
  amount_minor, adjustment_time, status, provider_ref.
- Supported types: REFUND, REVERSAL, CHARGEBACK.
- Only eligible completed adjustments affect financial calculations.

## 4. Entity Relationships

```mermaid
erDiagram
    CUSTOMERS ||--o{ ACCOUNTS : owns
    ACCOUNTS ||--o{ TRANSACTIONS : sends
    ACCOUNTS ||--o{ TRANSACTIONS : receives
    PAYMENT_PROVIDERS ||--o{ TRANSACTIONS : processes
    PAYMENT_PROVIDERS ||--o{ FEE_CONFIGURATIONS : defines
    PAYMENT_PROVIDERS ||--o{ SETTLEMENT_BATCHES : produces
    TRANSACTIONS ||--o{ PAYMENT_EVENTS : generates
    TRANSACTIONS ||--o{ SETTLEMENTS : reconciles
    SETTLEMENT_BATCHES ||--o{ SETTLEMENTS : contains
    TRANSACTIONS ||--o{ TRANSACTION_ADJUSTMENTS : has
```

These relationships represent the logical business model.

Physical SQL foreign keys will be implemented where both entities
exist in the same source database. Cross-source relationships will
be validated during data processing.

Unmatched settlement records will be retained for investigation.

## 5. Data Engineering Standards

### 5.1 Monetary Precision

- All monetary amounts are stored as integer minor units.
- INR is the supported currency for the initial implementation.
- One rupee equals 100 paise.
- Floating-point arithmetic must not be used for financial calculations.
- Percentage fee rates are represented using basis points.
- Fee rounding and overflow handling must be deterministic.

### 5.2 Date and Time Standards

- All event and processing timestamps use UTC.
- Timestamps follow ISO 8601 format.
- Provider business timezone: Asia/Kolkata.
- Settlement business dates follow IST.
- Provider cutoff times use HH:MM:SS format.
- Settlement SLA calculations use provider-specific settlement cycles.
- The prototype uses calendar days rather than banking holidays.

### 5.3 Data Quality Standards

- Mandatory fields must be present.
- Data types must match the defined contracts.
- Enumerated values must belong to supported categories.
- Primary and composite keys must be unique in curated datasets.
- Foreign key relationships must be validated.
- Invalid records must be quarantined.
- Duplicate records must not inflate financial totals.
- Conflicting duplicates must be investigated.
- Original source records must remain traceable.

## 6. Planned Ingestion Strategy

| Source                  | Planned Ingestion Method                 |
| ----------------------- | ---------------------------------------- |
| Customers               | Watermark-based incremental extraction   |
| Accounts                | Watermark-based incremental extraction   |
| Transactions            | Watermark-based incremental extraction   |
| Fee Configurations      | Historical snapshot and change detection |
| Payment Events          | File-based batch ingestion               |
| Payment Providers       | REST API snapshot ingestion              |
| Settlement Batches      | File-based incremental ingestion         |
| Settlements             | File-based incremental ingestion         |
| Transaction Adjustments | File-based incremental ingestion         |

Watermarks will be advanced only after successful durable landing.

File ingestion will use source file identifiers and ingestion metadata
to support retries, traceability, and idempotency.

The initial implementation is batch-first. Event Hubs streaming will
be introduced after the batch reconciliation pipeline is stable,
subject to Azure subscription availability.

## 7. Automated Schema Validation

JSON Schema standard: Draft 2020-12.

Python validation library: jsonschema.

Validation script:

`src/validation/validate_schemas.py`

Execute from the project root:

```bash
python src/validation/validate_schemas.py
```

### Validation Results

| Metric                       | Result |
| ---------------------------- | ------ |
| Total schemas                | 9      |
| Passed                       | 9      |
| Failed                       | 0      |
| Schema definition validation | 100%   |

Schema definition validation was successfully completed during Day 2.

Actual record validation, timestamp format checks, referential
integrity checks, financial validation, and exception testing
will be implemented separately.

## 8. Implementation Decisions and Scope

- The project follows the BankFlow V2.0 proposal.
- Source system assignments are implementation-level decisions.
- The initial implementation supports INR and Indian business time.
- Provider names and financial records are entirely synthetic.
- The settled_at field extends the original settlement contract
  to support timestamp-level SLA calculations.
- Raw source data and ingestion metadata will be preserved separately.
- Fee configurations will retain historical rule versions.
- Schema changes must be documented and validated before deployment.
- Automated validation will be integrated into the CI pipeline.

## 9. Implementation Status

- [x] Identify all nine source datasets
- [x] Define source system mapping
- [x] Create nine JSON Schema contracts
- [x] Implement automated schema definition validation
- [x] Validate all nine schema definitions
- [x] Document logical entity relationships
- [ ] Implement SQL source tables
- [ ] Generate synthetic datasets
- [ ] Validate actual data records
- [ ] Implement financial business rules
- [ ] Integrate validation with CI/CD
