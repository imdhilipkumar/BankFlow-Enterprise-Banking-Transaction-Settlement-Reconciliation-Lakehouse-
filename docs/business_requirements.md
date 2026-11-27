# BankFlow - Business Requirements

| Attribute | Value |
|---|---|
| Project | BankFlow |
| Domain | BFSI / FinTech |
| Organization | NovaBank (Fictional) |
| Design baseline | V2.0 |
| Architecture | Azure Lakehouse |
| Delivery mode | Batch-first, streaming extension |
| Document status | Initial design specification |

## 1. Business Context

NovaBank is a fictional digital bank that receives payment
transactions, payment lifecycle events, master data and
settlement records from independent source systems.

A successful customer payment does not guarantee that the
corresponding settlement has been received accurately.

BankFlow is designed to consolidate these datasets into an
auditable financial data platform and identify discrepancies
between expected and actual settlements.

## 2. Business Problems

- Missing settlements.
- Partial and multiple settlements.
- Under-settlements and over-settlements.
- Duplicate settlement records.
- Incorrect processing fees.
- Delayed settlements and SLA violations.
- Historical fee configuration changes.
- Refunds, reversals and chargebacks.
- Unmatched settlement records.
- Settlement batch control discrepancies.
- Late-arriving and inconsistent source data.

## 3. Project Objectives

- Develop reliable multi-source incremental ingestion.
- Implement Bronze, Silver and Gold processing layers.
- Maintain accurate historical customer and fee information.
- Automate transaction-level reconciliation.
- Automate settlement batch-level reconciliation.
- Generate financial exception datasets.
- Support idempotent processing, recovery and replay.
- Deliver dimensional models and financial KPIs.
- Establish automated testing and monitoring.
- Evaluate processing performance and infrastructure costs.

## 4. Functional Requirements

| ID | Requirement |
|---|---|
| FR-001 | Ingest Azure SQL, CSV, JSON and simulated API data |
| FR-002 | Preserve original source evidence |
| FR-003 | Validate schemas, keys and financial amounts |
| FR-004 | Deduplicate identical source records |
| FR-005 | Quarantine invalid and conflicting records |
| FR-006 | Reconstruct payment lifecycle state |
| FR-007 | Select settlement-eligible successful payments |
| FR-008 | Resolve applicable historical fee rules |
| FR-009 | Calculate expected settlement amounts |
| FR-010 | Aggregate valid partial and multiple settlements |
| FR-011 | Classify settlement discrepancies |
| FR-012 | Evaluate provider settlement deadlines |
| FR-013 | Maintain historical customer versions |
| FR-014 | Reconcile provider batch control totals |
| FR-015 | Publish financial facts, dimensions and KPIs |
| FR-016 | Support incremental loads and safe reruns |
| FR-017 | Support checkpointed streaming, subject to resources |
| FR-018 | Maintain pipeline audit and exception records |

## 5. Non-Functional Requirements

| ID | Requirement | Acceptance Expectation |
|---|---|---|
| NFR-001 | Financial accuracy | Exact minor-unit or decimal calculations |
| NFR-002 | Reliability | Reruns must not inflate financial totals |
| NFR-003 | Auditability | Source identifiers, run IDs and rule versions retained |
| NFR-004 | Security | Least privilege and no credentials in source control |
| NFR-005 | Maintainability | Modular code and documented configurations |
| NFR-006 | Recoverability | Replay and backfill preserve business correctness |
| NFR-007 | Scalability | Performance measured using increasing data volumes |
| NFR-008 | Cost efficiency | Resource usage monitored against approved limits |
| NFR-009 | Reproducibility | Seeded datasets and documented execution steps |

## 6. Source Dataset Scope

| Dataset | Grain |
|---|---|
| customers | One customer |
| accounts | One account |
| transactions | One payment |
| payment_events | One lifecycle event |
| payment_providers | One provider |
| fee_configurations | One effective fee rule version |
| settlement_batches | One provider settlement batch |
| settlements | One provider settlement line |
| transaction_adjustments | One financial adjustment |

Detailed schemas and data contracts will be finalized
during Day 2 implementation.

## 7. Planned Business Outputs

- Expected versus actual settlement amounts.
- Outstanding settlement balances.
- Missing, partial, under and over settlements.
- Duplicate and unexpected settlement exceptions.
- Processing fee discrepancies.
- Provider settlement SLA performance.
- Batch-level financial control discrepancies.
- Financial dashboards and drill-through reporting.

Monetary totals must remain currency-specific.

## 8. Scope Boundaries

BankFlow is an educational analytical data platform.

It does not:

- Initiate or process real payments.
- Act as an authoritative banking ledger.
- Block fraudulent transactions in production.
- Provide regulatory certification.

All data is synthetic.

## 9. Delivery Constraints

- Target a 14-day working prototype.
- Prioritize the batch reconciliation core by Day 10.
- Streaming depends on Azure resource availability and credits.
- Use local PySpark where cloud compute is unavailable.
- Do not upgrade to paid billing without approval.

## 10. Implementation Status

Requirements and design baseline documented.

Implementation, automated testing and production-style
validation are pending.

Reference: BankFlow V2.0 Project Proposal, Sections 1-3,
11, 16 and 19-21.
