# BankFlow — Synthetic Data Generation

## 1. Overview

BankFlow uses reproducible synthetic banking datasets to simulate payment transactions, payment lifecycle events, settlement processing, historical fee configurations, and financial reconciliation scenarios.

All generated data is fictional. No real customer information or banking transaction data is used.

## 2. Technology Stack

- Python 3.12
- Faker
- JSON Schema
- CSV and JSON
- Decimal-based financial calculations
- Seeded random number generation
- ZoneInfo for timezone management

## 3. Generator Configuration

Configuration file: `config/generator_config.json`

| Parameter              | Value                 |
| ---------------------- | --------------------- |
| Random seed            | 42                    |
| Locale                 | en_IN                 |
| Currency               | INR                   |
| Financial storage unit | Paise                 |
| Storage timezone       | UTC                   |
| Business timezone      | Asia/Kolkata          |
| Active profile         | development           |
| Transaction date range | January–November 2026 |

## 4. Dataset Profiles

| Dataset                 | Development | Integration | Production-scale |
| ----------------------- | ----------: | ----------: | ---------------: |
| Customers               |         100 |       1,000 |           10,000 |
| Accounts                |         150 |       1,500 |           15,000 |
| Payment providers       |           4 |           4 |                4 |
| Fee configurations      |          32 |          32 |               32 |
| Transactions            |       1,000 |      10,000 |          100,000 |
| Payment events          |       3,000 |      30,000 |          300,000 |
| Settlement batches      |     Derived |     Derived |          Derived |
| Maximum settlements     |       1,500 |      15,000 |          150,000 |
| Transaction adjustments |          50 |         500 |            5,000 |

The development profile has been implemented and validated. Integration and production-scale profiles are planned and require additional testing.

## 5. Generated Baseline Datasets

| Dataset                 | Format |   Records |
| ----------------------- | ------ | --------: |
| Customers               | CSV    |       100 |
| Accounts                | CSV    |       150 |
| Payment providers       | JSON   |         4 |
| Fee configurations      | CSV    |        32 |
| Transactions            | CSV    |     1,000 |
| Payment events          | JSON   |     3,000 |
| Settlements             | CSV    |       896 |
| Settlement batches      | CSV    |       658 |
| Transaction adjustments | JSON   |        50 |
| **Total**               |        | **5,890** |

CSV files under the SQL directory are staging files intended for loading into Azure SQL Database.

Payment provider JSON represents a simulated REST API response.

## 6. Generator Modules

| Script                              | Responsibility                            |
| ----------------------------------- | ----------------------------------------- |
| generate_customers.py               | Synthetic customer records                |
| generate_accounts.py                | Customer-linked bank accounts             |
| generate_payment_providers.py       | Fictional payment providers               |
| generate_fee_configurations.py      | Historical fee configurations             |
| generate_transactions.py            | Banking payment transactions              |
| generate_payment_events.py          | Payment lifecycle events                  |
| generate_settlements.py             | Settlements and settlement batches        |
| generate_transaction_adjustments.py | Refunds, reversals and chargebacks        |
| generate_all.py                     | Baseline generation orchestration         |
| generate_exceptions.py              | Controlled financial exception generation |

All generator scripts are located under `src/generators/`.

## 7. Baseline Business Rules

- Every account references an existing customer.
- Transactions reference valid accounts and payment providers.
- Each baseline transaction contains three payment lifecycle events.
- Only successful payments receive baseline settlements.
- Historical fee rules are selected using the payment success timestamp.
- Financial amounts are represented as integer minor units.
- Fee calculations use Decimal and ROUND_HALF_UP.
- Settlement deadlines follow provider-specific settlement cycles and cutoff times.
- Settlement batches are derived from provider, settlement date and currency.
- Baseline adjustments remain pending and do not affect settlement calculations.

## 8. Financial Exception Generation

Configuration file: `config/exception_config.json`

| Exception             |   Cases |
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

The exception generator preserves the clean baseline and exports modified settlement datasets separately.

Ground truth contains 120 transaction-level cases and 10 batch-level cases.

## 9. Generated Directory Structure

    data/generated/
    ├── sql/
    │   ├── customers.csv
    │   ├── accounts.csv
    │   ├── transactions.csv
    │   └── fee_configurations.csv
    ├── api/
    │   └── payment_providers.json
    ├── json/
    │   ├── payment_events.json
    │   └── transaction_adjustments.json
    ├── csv/
    │   ├── settlements.csv
    │   └── settlement_batches.csv
    ├── exceptions/
    │   ├── csv/
    │   │   ├── settlements.csv
    │   │   └── settlement_batches.csv
    │   └── expected/
    │       ├── transaction_reconciliation.json
    │       └── batch_reconciliation.json
    └── validation/
        └── data_quality_report.json

## 10. Execution

Run the baseline generator:

    python src/generators/generate_all.py

Generate controlled exceptions:

    python src/generators/generate_exceptions.py

Execute all data quality validators:

    python src/validation/run_validation.py

## 11. Engineering Decisions

- Seeded generation supports reproducible test datasets.
- Clean baseline and exception datasets are stored separately.
- Settlement batch counts are derived dynamically rather than fixed in advance.
- Ground truth files are intended for testing, not production pipeline ingestion.
- Scenario-specific evaluation timestamps support partial and late settlement testing.
- Generated datasets are excluded from Git version control.
- Source code, schemas and configuration files are version-controlled.

## 12. Current Limitations

- INR-only processing.
- Calendar-day settlement deadlines without banking holiday calendars.
- Development-scale validation only.
- One confirmed settlement per successful baseline transaction.
- Partial settlement exceptions currently use a single incomplete settlement record.
- Completed adjustment reconciliation is not yet implemented.
- Multi-part settlement, conflicting duplicate and advanced streaming scenarios require additional implementation.
- The master generator currently supports the development profile.

## 13. Implementation Status

Development-scale synthetic data generation and controlled exception generation have been completed and validated.

Azure source deployment, cloud ingestion and distributed reconciliation processing are subsequent implementation phases.
