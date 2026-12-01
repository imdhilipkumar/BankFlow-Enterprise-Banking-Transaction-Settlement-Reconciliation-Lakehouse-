# BankFlow — Data Quality Validation

## 1. Overview

BankFlow implements an independent data quality validation framework to verify the structural, relational, financial and temporal integrity of generated banking datasets.

Validation is performed against exported datasets rather than relying exclusively on generator-level checks.

## 2. Validation Architecture

The framework consists of four independent validators and one master orchestration script.

| Module                 | Responsibility                                                 |
| ---------------------- | -------------------------------------------------------------- |
| validate_schemas.py    | Validate JSON Schema definitions                               |
| validate_datasets.py   | Validate schemas, primary keys, foreign keys and record counts |
| validate_financials.py | Validate financial calculations and temporal business rules    |
| validate_exceptions.py | Validate controlled financial exceptions and ground truth      |
| run_validation.py      | Execute validators and export consolidated results             |

All validation modules are located under `src/validation/`.

## 3. Structural Data Quality

The structural validator checks:

- Required fields and data types.
- Allowed values and field constraints.
- Primary key uniqueness.
- Composite primary key uniqueness.
- Referential integrity across 11 foreign key relationships.
- Configured and dynamically derived record counts.
- CSV data type conversion using source data contracts.

## 4. Financial Data Quality

The financial validator independently checks:

- Historical fee configuration validity.
- Fee history gaps and overlapping periods.
- Applicable historical fee selection.
- Gross transaction amounts.
- Processing fee calculations.
- Expected net settlement amounts.
- Successful payment settlement eligibility.
- Settlement batch financial totals.
- Transaction adjustment amounts.

Financial calculations use integer minor units and Decimal-based rounding.

## 5. Temporal Data Quality

Temporal validation includes:

- Payment event sequence.
- Payment lifecycle transitions.
- Event chronology.
- Producer timestamp validity.
- Historical fee effective periods.
- Provider-specific settlement deadlines.
- UTC and IST conversion.
- Settlement batch receipt timestamps.
- Adjustment timestamps.

## 6. Exception Validation

The exception validator independently checks modified settlement datasets against the clean baseline and expected reconciliation outcomes.

| Exception             | Validated cases |
| --------------------- | --------------: |
| Under-settlement      |              20 |
| Over-settlement       |              15 |
| Missing settlement    |              20 |
| Duplicate settlement  |              15 |
| Partial settlement    |              20 |
| Late settlement       |              15 |
| Fee mismatch          |              10 |
| Unexpected settlement |               5 |
| Batch total mismatch  |              10 |
| **Total**             |         **130** |

Intentional discrepancies are distinguished from unintended data quality failures.

Identical duplicate settlement records are excluded from financial aggregation during exception validation.

## 7. Validation Execution Results

Development profile validation results recorded on December 1, 2026.

| Metric                            |        Result |
| --------------------------------- | ------------: |
| Source data contracts             |             9 |
| Validated baseline datasets       |             9 |
| Baseline records validated        |         5,890 |
| Foreign key relationships checked |            11 |
| Transaction lifecycles            |         1,000 |
| Successful payments               |           896 |
| Failed payments                   |           104 |
| Historical fee rule groups        |            16 |
| Baseline settlements              |           896 |
| Baseline settlement batches       |           658 |
| Transaction adjustments           |            50 |
| Transaction exception cases       |           120 |
| Batch exception cases             |            10 |
| Total exception cases             |           130 |
| Unplanned transaction changes     | None detected |

## 8. Validator Performance

| Validator             | Status     | Execution time |
| --------------------- | ---------- | -------------: |
| Schema validation     | PASSED     |          0.56s |
| Dataset validation    | PASSED     |          1.11s |
| Financial validation  | PASSED     |          0.40s |
| Exception validation  | PASSED     |          0.66s |
| **Overall execution** | **PASSED** |     **2.727s** |

These timings represent a single local development-scale execution and are not production performance benchmarks.

## 9. Automated Validation Workflow

Execute the complete validation framework:

    python src/validation/run_validation.py

The master validator:

1. Executes all four independent validators.
2. Captures execution status and duration.
3. Continues collecting results if an individual validator fails.
4. Generates a consolidated JSON report.
5. Returns a non-zero exit code if any validator fails.

This design supports future integration with automated CI/CD workflows.

## 10. Data Quality Report

Report location:

    data/generated/validation/data_quality_report.json

The report contains:

- Project name.
- Validation start and completion timestamps.
- Individual validator execution results.
- Passed and failed validator counts.
- Execution duration.
- Overall validation status.

The generated report is excluded from Git version control.

## 11. Acceptance Results

| Acceptance criterion                         | Status        |
| -------------------------------------------- | ------------- |
| All nine source contracts valid              | PASSED        |
| Baseline schema validation                   | PASSED        |
| Primary key validation                       | PASSED        |
| Foreign key validation                       | PASSED        |
| Record count validation                      | PASSED        |
| Payment lifecycle validation                 | PASSED        |
| Historical fee validation                    | PASSED        |
| Settlement financial validation              | PASSED        |
| Settlement deadline validation               | PASSED        |
| Batch financial validation                   | PASSED        |
| Adjustment validation                        | PASSED        |
| All 130 controlled exception cases validated | PASSED        |
| Unplanned transaction changes                | NONE DETECTED |
| Consolidated report export                   | PASSED        |

## 12. Known Limitations and Future Improvements

- Validation currently targets the development profile.
- Integration and production-scale performance testing remain pending.
- Settlement deadlines use calendar days rather than banking holiday calendars.
- General multi-part settlement reconciliation requires further implementation.
- Advanced adjustment reconciliation remains pending.
- The consolidated report contains validator-level rather than individual rule-level metrics.
- CI/CD integration and cloud-based monitoring are planned.
- Successful source dataset validation does not establish that the downstream reconciliation pipeline is complete.

## 13. Conclusion

All four implemented validators passed successfully against the development datasets.

The validated synthetic datasets provide a controlled foundation for Azure ingestion, medallion architecture processing, transaction reconciliation and settlement batch reconciliation.
