# BankFlow - Acceptance Test Specification

| Attribute | Value |
|---|---|
| Design baseline | V2.0 |
| Test status | Planned |
| Execution status | Not executed |
| Planned tools | pytest, PySpark, SQL, GitHub Actions |

## 1. Testing Objective

Verify financial correctness, data quality, historical
accuracy, idempotency and failure recovery.

Start with small deterministic fixtures before
larger synthetic datasets.

All monetary examples below use INR for readability.
Implementation will use exact monetary representations.

## 2. Transaction Reconciliation Tests

Assume valid references and applicable fee rules unless
the test explicitly introduces an exception.

| ID | Scenario | Test Input | Expected Result |
|---|---|---|---|
| REC-001 | Full settlement | Expected 9,900; actual 9,900; all controls agree | MATCHED |
| REC-002 | No settlement before deadline | Expected 9,900; no confirmed settlement | PENDING_WITHIN_SLA |
| REC-003 | No settlement after deadline | Expected 9,900; no confirmed settlement | MISSING_SETTLEMENT |
| REC-004 | Partial before deadline | Expected 9,900; actual 4,000 | PARTIALLY_SETTLED; outstanding 5,900 |
| REC-005 | Partial after deadline | Expected 9,900; actual 4,000 | UNDER_SETTLED; outstanding 5,900 |
| REC-006 | Excess settlement | Expected 9,900; actual 10,000 | OVER_SETTLED; outstanding -100 |
| REC-007 | Multiple settlements | Unique lines 4,000 + 3,000 + 2,900 | Actual 9,900; MATCHED if controls agree |
| REC-008 | Identical duplicate | S1=5,000; S2=4,800; repeated S2 | Actual 9,800; duplicate flag |
| REC-009 | Conflicting duplicate | Same provider and settlement ID; different payload | Quarantine and investigation |
| REC-010 | Late full settlement | All totals agree after deadline | MATCHED + LATE |
| REC-011 | Fee discrepancy | Actual fee differs from expected | FEE_MISMATCH |
| REC-012 | Gross or arithmetic mismatch | Inconsistent financial line | AMOUNT_MISMATCH |
| REC-013 | Orphan settlement | No eligible matching payment | UNEXPECTED_SETTLEMENT |
| REC-014 | Failed payment | Payment state FAILED | Excluded from expected population |
| REC-015 | Ambiguous payment reference | Multiple possible payment matches | REQUIRES_INVESTIGATION |
| REC-016 | Currency mismatch | Inconsistent payment and settlement currency | Investigation; no false match |
| REC-017 | Zero expected net | Zero obligation fixture | Explicit eligibility and rule validation |

## 3. Historical Data and Fee Tests

| ID | Scenario | Expected Result |
|---|---|---|
| HIST-001 | June payment reconciled in August | June fee version selected |
| HIST-002 | Missing applicable fee rule | Investigation flag |
| HIST-003 | Overlapping fee rules | Investigation flag |
| HIST-004 | Customer attribute change | Previous version closed; new current version created |
| HIST-005 | Historical customer join | Correct as-of customer version selected |
| HIST-006 | SCD2 rerun | No duplicate versions |
| HIST-007 | Fee cap and rounding | Exact configured result |
| HIST-008 | Effective interval boundary | Correct half-open interval selection |

## 4. Payment Lifecycle Tests

| ID | Scenario | Expected Result |
|---|---|---|
| EVT-001 | Valid lifecycle sequence | Correct final payment state |
| EVT-002 | Invalid lifecycle transition | Quarantine or investigation |
| EVT-003 | Identical event redelivery | No duplicated business effect |
| EVT-004 | Conflicting event identity | Conflict flagged |
| EVT-005 | Out-of-order event arrival | Deterministic lifecycle reconstruction |
| EVT-006 | Late event | Source evidence retained; affected state recomputed |
| EVT-007 | Missing required field | Validation failure with reason code |

## 5. Adjustment Tests

| ID | Scenario | Expected Result |
|---|---|---|
| ADJ-001 | Eligible confirmed refund | Expected net updated using configured rule |
| ADJ-002 | Reversal | Original payment preserved; applicable adjustment evaluated |
| ADJ-003 | Chargeback | Separate adjustment record retained |
| ADJ-004 | Ineligible adjustment | No unauthorized change to expected net |

## 6. Batch Reconciliation Tests

| ID | Scenario | Expected Result |
|---|---|---|
| BAT-001 | All declared controls agree | Batch reconciles |
| BAT-002 | Declared count differs | Count discrepancy |
| BAT-003 | Declared gross differs | Gross discrepancy |
| BAT-004 | Declared fee differs | Fee discrepancy |
| BAT-005 | Declared net differs | Net discrepancy |
| BAT-006 | Missing batch header | Missing-header exception |
| BAT-007 | Duplicate settlement line | Unique totals not inflated |
| BAT-008 | Mixed currencies | Independent currency-specific totals |
| BAT-009 | Rejected settlement record | Rejected count and source evidence retained |

## 7. SLA Tests

| ID | Scenario | Expected Result |
|---|---|---|
| SLA-001 | Payment before provider cutoff | Correct eligible processing date |
| SLA-002 | Payment after provider cutoff | Next eligible date under configured rule |
| SLA-003 | UTC to provider timezone | Correct local deadline |
| SLA-004 | Late ingestion | Deadline based on payment event time |
| SLA-005 | Deadline expires without settlement | Correct overdue classification |
| SLA-006 | Full settlement after deadline | MATCHED + LATE |

## 8. Data Quality Tests

| ID | Scenario | Expected Result |
|---|---|---|
| DQ-001 | Malformed JSON | Quarantine with original payload |
| DQ-002 | Missing mandatory field | Actionable validation reason |
| DQ-003 | Invalid monetary amount | Quarantine or investigation |
| DQ-004 | Invalid reference key | Exception evidence retained |
| DQ-005 | Schema incompatibility | Controlled validation failure |
| DQ-006 | Financial line arithmetic mismatch | No false matched result |

## 9. Incremental Processing and Recovery Tests

| ID | Scenario | Expected Result |
|---|---|---|
| INC-001 | New source records | Incremental extraction includes new records |
| INC-002 | Updated source records | Changed records processed |
| INC-003 | Identical update timestamps | No lost records |
| INC-004 | Failure before durable landing | Previous watermark retained |
| INC-005 | Failure after copy before watermark commit | Safe rerun without inflated totals |
| INC-006 | Repeated pipeline execution | Idempotent business results |
| INC-007 | Supported CDC update | Correct change applied |
| INC-008 | Explicit CDC delete or tombstone | Correct deletion semantics |
| INC-009 | Date-range backfill | Stable and correct financial totals |

## 10. Streaming Tests

Conditional on streaming implementation.

| ID | Scenario | Expected Result |
|---|---|---|
| STR-001 | Valid event ingestion | Event reaches Bronze |
| STR-002 | Duplicate event delivery | No duplicated business effect |
| STR-003 | Out-of-order events | Correct validated state |
| STR-004 | Consumer restart | Recovery from checkpoint |
| STR-005 | Replay | Idempotent sink results |
| STR-006 | Late event | Retained evidence and controlled reprocessing |

## 11. Performance Evaluation

| ID | Experiment | Evidence Required |
|---|---|---|
| PERF-001 | 100K transaction baseline | Runtime and throughput |
| PERF-002 | 1M transaction benchmark | Runtime, shuffle and compute |
| PERF-003 | Standard vs broadcast join | Physical plan and measured runtime |
| PERF-004 | Skew mitigation | Measured before and after behavior |
| PERF-005 | Partitioning or compaction | Measured processing and file metrics |
| PERF-006 | Optional 5M transaction test | Resource usage and cost |

Performance experiments depend on available resources.

No improvement will be claimed without measured evidence.

## 12. Test Execution Record

Each executed test should record:

- Test ID.
- Execution timestamp.
- Dataset or fixture version.
- Expected result.
- Actual result.
- Pass, fail or blocked status.
- Pipeline run ID or test output.
- Defect reference where applicable.

## 13. Acceptance Criteria

The prototype is accepted when:

- Valid records reach curated tables.
- Invalid records retain source evidence and reason codes.
- Duplicate records do not inflate financial totals.
- Historical fee and customer versions are correct.
- Financial reconciliation fixtures produce exact results.
- Transaction and batch discrepancies are correctly identified.
- Reruns and backfills preserve business correctness.
- Automated tests pass.
- Performance and cost claims are supported by evidence.
- Documentation enables reproducible execution.

## 14. Current Test Summary

| Metric | Result |
|---|---|
| Test specifications | Documented |
| Tests executed | 0 |
| Tests passed | 0 |
| Tests failed | 0 |
| Implementation validation | Pending |

Reference: BankFlow V2.0 Project Proposal, Sections 7-9,
14-15 and 19-20.
