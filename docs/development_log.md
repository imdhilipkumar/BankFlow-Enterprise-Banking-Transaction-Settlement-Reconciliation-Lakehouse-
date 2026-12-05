# BankFlow - Development Log

Project baseline: V2.0

Purpose: Maintain a transparent record of implementation
progress, engineering decisions, issues and validation evidence.

## Day 1 - Project Foundation

Date: 27 November 2026

Status: In progress - repository initialization.

### Completed Learning and Design Activities

- Banking domain fundamentals.
- Payment lifecycle and settlement processing.
- End-to-end Azure architecture.
- Technology selection.
- Transaction and batch reconciliation rules.
- Acceptance test planning.

### Completed Repository Activities

- GitHub repository created.
- Repository description configured.
- MIT License added.
- Git installed on the local system.
- Repository cloned into VS Code.
- Remote repository configuration verified.
- Initial project folder structure created.
- Initial README prepared.
- Six supporting documentation files created.

### Current Activity

Populate the supporting documentation files.

### Remaining Day 1 Activities

- Review documentation and Mermaid diagrams.
- Configure Git exclusion and environment files.
- Review staged repository changes.
- Create the first local development commit.
- Push changes to GitHub.
- Verify the published repository.

## Engineering Decision Register

| ID      | Decision                         | Rationale                                                 |
| ------- | -------------------------------- | --------------------------------------------------------- |
| ADR-001 | Batch-first delivery             | Prioritize core reconciliation correctness                |
| ADR-002 | Azure-native architecture        | Integrated cloud data engineering environment             |
| ADR-003 | Medallion architecture           | Separate source evidence, validation and business outputs |
| ADR-004 | Delta Lake                       | Transactional table management and reliable updates       |
| ADR-005 | Exact monetary representation    | Avoid floating-point financial errors                     |
| ADR-006 | Composite settlement identity    | Prevent duplicate financial totals                        |
| ADR-007 | Historical fee selection         | Preserve transaction-time financial accuracy              |
| ADR-008 | Separate amount and SLA statuses | Distinguish financial correctness from timeliness         |
| ADR-009 | GitHub Actions as primary CI     | Automated validation close to source control              |
| ADR-010 | Local PySpark fallback           | Address cloud subscription restrictions                   |
| ADR-011 | Synthetic datasets only          | Avoid real customer and financial data exposure           |
| ADR-012 | Streaming resource gate          | Prevent optional features from delaying batch delivery    |

These are design decisions, not evidence of implemented
or validated capabilities.

## Known Constraints

| Constraint                          | Planned Response                               |
| ----------------------------------- | ---------------------------------------------- |
| Limited Azure trial credits         | Prioritize essential batch resources           |
| Azure Databricks trial restrictions | Use local PySpark where necessary              |
| Event Hubs availability             | Implement streaming only after resource checks |
| Limited implementation time         | Learn advanced concepts during practical work  |
| Cloud cost uncertainty              | Verify pricing and monitor resource usage      |

## Topics to Reinforce During Implementation

- Financial arithmetic and outstanding amount calculations.
- Historical fee configuration selection.
- Settlement identity and duplicate handling.
- Provider cutoff and settlement deadline calculations.
- Incremental watermark management.
- Idempotency and failure recovery.
- Delta Lake and distributed Spark processing.
- Streaming checkpoints and event-time processing.

## Implementation Roadmap

| Day | Milestone                                           | Status      |
| --- | --------------------------------------------------- | ----------- |
| 01  | Architecture, business rules and repository setup   | In progress |
| 02  | Nine source contracts and seeded data generator     | Planned     |
| 03  | Azure infrastructure and connectivity               | Planned     |
| 04  | ADF linked services, datasets and batch ingestion   | Planned     |
| 05  | Watermarks, retry design and early CI               | Planned     |
| 06  | Bronze and Silver processing                        | Planned     |
| 07  | Delta MERGE, SCD2 and historical fee rules          | Planned     |
| 08  | Transaction reconciliation                          | Planned     |
| 09  | Batch reconciliation and Gold models                | Planned     |
| 10  | Recovery, backfill and idempotency                  | Planned     |
| 11  | Event Hubs producer                                 | Conditional |
| 12  | Structured Streaming and replay tests               | Conditional |
| 13  | Spark benchmarks and CI validation                  | Planned     |
| 14  | Power BI, SQL demonstration and final documentation | Planned     |

## Planned Synthetic Data Volumes

| Dataset                 |        Target |
| ----------------------- | ------------: |
| Customers               |        10,000 |
| Accounts                |        15,000 |
| Payment providers       |             4 |
| Fee versions            |         30-50 |
| Transactions            |       100,000 |
| Payment events          |       300,000 |
| Settlement lines        | Up to 150,000 |
| Settlement batches      |       200-500 |
| Transaction adjustments |         5,000 |

These are planned targets, not generated record counts.

## Daily Development Entry Template

Use the following structure for subsequent milestones.

### Day XX - Milestone

Date:

Status:

#### Objective

#### Implementation Completed

#### Files Created or Modified

#### Engineering Decisions

#### Tests Executed

#### Actual Results

#### Issues and Resolutions

#### Cost and Resource Usage

#### Git Commit Reference

#### Next Steps

## Evidence Policy

- Record actual results only after execution.
- Do not invent processing metrics.
- Do not claim successful tests before running them.
- Distinguish planned features from implemented features.
- Record blocked or deferred cloud functionality.
- Maintain meaningful Git commits.

## Next Milestone

Day 2 - Source data contracts, SQL schemas,
relationship modeling and reproducible synthetic
Python data generation.

Reference: BankFlow V2.0 Project Proposal, Sections 16-20.

---

## Day 2 — Source Data Modeling, Synthetic Data Generation and Validation

**Completion date:** December 1, 2026

**Status:** Implementation and validation completed; repository finalization pending.

### Objectives

- Establish the Python development environment.
- Define source data contracts and relational data models.
- Generate reproducible synthetic banking datasets.
- Introduce controlled financial reconciliation exceptions.
- Implement independent data quality validation.

### Implementation Completed

#### 2.1 — Python Environment

- Configured Python 3.12 and an isolated virtual environment.
- Installed project dependencies.
- Configured requirements.txt.
- Verified dependency compatibility.

#### 2.2 — Source Data Contracts

- Defined nine JSON Schema contracts.
- Established data types, required fields and allowed values.
- Defined financial amounts using integer minor units.
- Standardized UTC timestamp storage and IST business processing.
- Successfully validated all nine schema definitions.

#### 2.3 — SQL Schemas and Relationships

- Created source and serving schema definition scripts.
- Created SQL table definition scripts for customers, accounts, transactions and fee configurations.
- Defined primary keys, foreign keys, constraints and indexes.
- Established historical fee configuration validity periods.

SQL scripts have been prepared locally. Azure SQL deployment remains pending.

#### 2.4 — Synthetic Data Generation

- Implemented eight individual data generators.
- Implemented master generation orchestration.
- Configured seeded random generation for reproducibility.
- Defined development, integration and production-scale profiles.
- Generated nine baseline datasets.

#### 2.5 — Financial Exception Generation

- Implemented configurable financial exception generation.
- Preserved the clean baseline datasets.
- Generated 120 transaction-level exception cases.
- Generated 10 batch-level exception cases.
- Exported modified settlement and settlement batch datasets.
- Exported expected reconciliation results for future pipeline testing.

#### 2.6 — Comprehensive Dataset Validation

- Implemented independent schema validation.
- Implemented primary key and foreign key validation.
- Implemented financial and temporal validation.
- Implemented exception and ground truth validation.
- Implemented master validation orchestration.
- Exported a consolidated JSON data quality report.

### Implementation Metrics

| Metric                              |        Result |
| ----------------------------------- | ------------: |
| Source data contracts               |             9 |
| Individual data generators          |             8 |
| Baseline datasets                   |             9 |
| Customers                           |           100 |
| Accounts                            |           150 |
| Payment providers                   |             4 |
| Historical fee configurations       |            32 |
| Transactions                        |         1,000 |
| Payment events                      |         3,000 |
| Successful payments                 |           896 |
| Failed payments                     |           104 |
| Baseline settlements                |           896 |
| Baseline settlement batches         |           658 |
| Transaction adjustments             |            50 |
| Total baseline records              |         5,890 |
| Transaction exception cases         |           120 |
| Batch exception cases               |            10 |
| Total exception cases               |           130 |
| Foreign key relationships validated |            11 |
| Validators passed                   |           4/4 |
| Failed validators                   |             0 |
| Master validation execution time    | 2.727 seconds |

### Engineering Decisions

- Used Python-based synthetic data generation instead of real banking data.
- Used integer minor units and Decimal-based rounding for financial precision.
- Used historical fee configurations to calculate expected settlement amounts.
- Derived settlement batches dynamically from provider, settlement date and currency.
- Separated clean baseline datasets from intentional exception datasets.
- Used scenario-specific evaluation timestamps for temporal reconciliation testing.
- Separated generation logic from independent validation logic.
- Implemented machine-readable JSON validation reporting.
- Excluded generated datasets and reports from Git version control.

### Challenges and Resolutions

| Challenge                              | Resolution                                              |
| -------------------------------------- | ------------------------------------------------------- |
| Financial rounding precision           | Decimal and ROUND_HALF_UP                               |
| Historical fee selection               | Effective-date interval matching                        |
| UTC and IST conversion                 | ZoneInfo timezone handling                              |
| Dynamic settlement batch counts        | Provider, date and currency grouping                    |
| Intentional duplicate settlements      | Separate exception datasets and deduplicated validation |
| Partial and late settlement evaluation | Scenario-specific evaluation timestamps                 |
| Independent data quality verification  | Separate validation modules                             |

### Known Limitations

- Development-scale execution only.
- Integration and production-scale testing remains pending.
- Settlement deadlines use calendar days rather than banking holiday calendars.
- Partial settlement scenarios currently use a single incomplete settlement record.
- General multi-part settlement reconciliation remains pending.
- Completed adjustment reconciliation remains pending.
- Azure SQL deployment and cloud ingestion remain pending.
- CI/CD integration remains pending.

### Documentation

- docs/source_data_contracts.md
- docs/data_generation.md
- docs/data_quality_validation.md
- docs/development_log.md

### Infrastructure Cost

Azure resource consumption for Day 2 implementation: INR 0.

All Day 2 generation and validation activities were executed locally.

### Next Milestone — Day 3

Azure Infrastructure Implementation:

- Resource group and infrastructure configuration.
- ADLS Gen2 storage setup.
- Azure SQL Database configuration.
- Azure Data Factory configuration.
- Databricks availability and connectivity assessment.
- Access control and security configuration.
- Cost management and connectivity testing.

## Day 3 — Azure Infrastructure and Connectivity

**Date:** December 2–3, 2026
**Status:** Completed — core infrastructure setup

### Completed Activities

- Configured Azure SQL Database connectivity using ODBC Driver 18 and SQLAlchemy.
- Deployed source and serving database schemas.
- Loaded 1,282 synthetic records into four Azure SQL source tables.
- Configured ADLS Gen2 storage and medallion directory structure.
- Uploaded synthetic CSV and JSON source datasets.
- Developed and tested the simulated payment provider REST API using FastAPI.
- Configured Azure Data Factory linked services.
- Configured Azure Databricks compute and Unity Catalog storage integration.
- Configured managed identities and Azure RBAC permissions.
- Created Azure Key Vault and integrated SQL password retrieval with ADF.
- Reviewed Azure resource consumption and cost forecasts.
- Configured a monthly budget of INR 7,000 with email alerts at 50%, 80%, and 100%.
- Documented Azure infrastructure, security configuration, connectivity and cost management.

### Issues and Resolutions

| Issue                                 | Resolution                                                         |
| ------------------------------------- | ------------------------------------------------------------------ |
| Dynamic SQL firewall IP               | Updated development firewall rules                                 |
| SQL linked service connection failure | Retried connectivity and successfully published the linked service |
| Databricks storage authorization      | Configured required managed identity permissions                   |
| Credential security                   | Integrated Azure Key Vault                                         |
| Continuous networking charges         | Reviewed NAT Gateway and public IP expenses                        |
| Databricks CPU quota warning          | Retained as a potential blocker for future compute sessions        |

### Cost Management

- Remaining Azure credits: INR 16,922.40
- Credit expiration: December 17, 2026
- Estimated remaining implementation cost: INR 5,565
- Monthly budget: INR 7,000
- Databricks auto-termination: 10 minutes

### Deliverables

- Azure infrastructure configuration.
- Azure SQL source database and synthetic records.
- ADLS Gen2 source datasets.
- Simulated REST API.
- ADF linked services.
- Databricks storage integration.
- Azure Key Vault integration.
- Azure budget and alert configuration.
- Azure infrastructure documentation.

### Pending Items

- End-to-end batch ingestion pipelines.
- Databricks compute availability verification.
- Incremental watermark implementation.
- Event Hubs streaming infrastructure.
- Production-grade security and monitoring.

### Next Phase — Day 4

Implement multi-source batch ingestion pipelines using Azure Data Factory and land source data into the ADLS Gen2 raw layer.

## Day 4 — Multi-Source Batch Ingestion and Orchestration

**Implementation dates:** December 4–5, 2026

**Status:** Implementation completed; documentation and version control in progress.

### Objectives

- Implement reusable and parameterized ADF ingestion pipelines.
- Ingest data from Azure SQL Database, CSV, JSON and REST API sources.
- Preserve ingestion history in the ADLS Gen2 raw layer.
- Implement centralized master-child pipeline orchestration.
- Verify ingestion execution and output metrics.

### Completed Tasks

- Created six parameterized ADF datasets.
- Implemented `pl_ingest_sql` for four Azure SQL source tables.
- Implemented `pl_ingest_files` for CSV and JSON source files.
- Implemented `pl_ingest_api` for REST API ingestion.
- Configured date-based and run-level raw storage organization.
- Implemented `pl_ingest_master` using Execute Pipeline activities.
- Enabled parallel execution of independent child pipelines.
- Validated and published ADF configurations.
- Successfully executed the master ingestion pipeline.
- Verified all nine raw-layer dataset files.
- Verified SQL and REST API record counts.
- Verified binary file transfer counts.
- Created `docs/adf_batch_ingestion.md`.

### Execution Results

| Metric                             |               Result |
| ---------------------------------- | -------------------: |
| Child pipelines succeeded          |                  3/3 |
| Master pipeline succeeded          |                  Yes |
| Raw datasets landed                |                  9/9 |
| SQL records copied                 |                1,282 |
| REST API records copied            |                    4 |
| Binary files copied                |                    4 |
| Expected total records             |                5,880 |
| Parallel execution duration        | Approximately 3m 13s |
| Estimated sequential duration      |               4m 46s |
| Estimated execution time reduction |                32.5% |

### Issues Encountered and Resolved

| Issue                                         | Resolution                                                                             |
| --------------------------------------------- | -------------------------------------------------------------------------------------- |
| REST API connection refused                   | Started the local FastAPI server and verified endpoint connectivity.                   |
| REST API timeout and repeated records         | Removed the unnecessary pagination rule.                                               |
| Master pipeline parameter type mismatch       | Used explicit `json()` expressions to pass valid array parameters.                     |
| SQL connection failure during initial attempt | Configured retry successfully recovered the ingestion. Root cause remains unconfirmed. |

### Engineering Decisions

- Used Parquet for SQL source ingestion to support efficient analytical processing.
- Used Binary datasets for CSV and JSON ingestion to preserve source file contents.
- Used a local FastAPI service to simulate an external payment provider API.
- Implemented master-child orchestration for centralized execution and monitoring.
- Used parallel execution for independent ingestion pipelines.
- Used UTC pipeline trigger dates for technical storage partitioning.
- Preserved historical ingestion outputs using unique child pipeline run IDs.
- Avoided starting Databricks compute during batch ingestion to minimize resource consumption.

### Skills Practiced

- Azure Data Factory
- Linked services and parameterized datasets
- Copy Data activity
- ForEach activity
- Execute Pipeline activity
- ADF dynamic expressions
- JSON parameter handling
- REST API ingestion
- Self-hosted Integration Runtime
- Parallel pipeline orchestration
- Pipeline monitoring and troubleshooting
- ADLS Gen2 raw layer organization

### Known Limitations

- SQL ingestion currently uses full-load extraction.
- Repeated pipeline executions can land identical source records.
- Incremental watermark management is pending.
- File-processing checkpoints are pending.
- Centralized ingestion auditing is pending.
- Binary file record counts and content integrity require downstream validation.
- Local API availability depends on the development machine.

### Deliverables

- Four published ADF pipelines.
- Six reusable ADF datasets.
- Nine successfully landed raw datasets.
- Verified master pipeline execution.
- Batch ingestion architecture and troubleshooting documentation.

### Next Stage — Day 5

- Implement incremental SQL ingestion.
- Create watermark control tables.
- Configure lower and upper watermark boundaries.
- Implement safe watermark advancement.
- Introduce file-processing tracking and idempotency controls.
- Implement automated testing and GitHub Actions integration.
