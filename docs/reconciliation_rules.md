# BankFlow - Financial Reconciliation Rules

| Attribute | Value |
|---|---|
| Rule baseline | V2.0 |
| Reconciliation scope | Transaction and settlement batch |
| Default tolerance | Zero |
| Monetary precision | Integer minor units or exact decimals |
| Status | Design specification; implementation pending |

## 1. Reconciliation Objective

Compare expected financial obligations against actual
confirmed provider settlements.

Identify discrepancies without altering source amounts
to force agreement.

## 2. Settlement Eligibility

A payment enters the expected-settlement population when:

- It is settlement-eligible and successful.
- It is valid as of the reconciliation cutoff.
- Its provider and payment references are resolvable.
- Its currency is consistent.
- Exactly one applicable historical fee rule is available.

Invalid or ambiguous records require investigation.

## 3. Historical Fee Selection

Select the applicable fee configuration using:

- provider_id
- payment channel
- currency
- payment event time
- effective_from
- effective_to

A transaction processed in June must use the applicable
June fee rule even if ingested or reconciled in August.

Missing or overlapping fee rules must be flagged.

## 4. Financial Calculations

```text
Expected Fee = Applicable configured fee calculation

Expected Net = Eligible Gross
               - Expected Fee
               +/- Eligible Settlement Adjustments

Outstanding Amount = Expected Net - Actual Net
```

The fee engine must support configured:

- Percentage fees.
- Fixed fees.
- Combined fees.
- Minimum and maximum fee limits.
- Explicit rounding to minor units.

Do not use binary floating-point arithmetic for money.

## 5. Settlement Deduplication

Business identity:

```text
provider_id + settlement_id
```

| Scenario | Required Action |
|---|---|
| Identical settlement identity and payload | Exclude repeated delivery from financial totals |
| Same identity with conflicting payload | Quarantine and flag for investigation |
| Distinct valid settlement identity | Retain and aggregate |

Multiple valid settlements belonging to the same
transaction are not duplicates.

Preserve all original source evidence.

## 6. Transaction-Level Algorithm

1. Select eligible successful payments as of the cutoff.
2. Resolve provider and payment references.
3. Select exactly one applicable historical fee rule.
4. Calculate expected gross, fee and net.
5. Apply eligible settlement-affecting adjustments.
6. Deduplicate settlement lines.
7. Select confirmed settlement records.
8. Aggregate gross, fee and net separately.
9. Group by transaction, provider and currency.
10. Perform full outer reconciliation.
11. Calculate outstanding amount.
12. Evaluate settlement deadline.
13. Assign amount status and exception flags.
14. Persist reconciliation metadata.
15. Recompute affected keys when new evidence arrives.

A full outer reconciliation retains unmatched settlements.

## 7. Amount Classification

| Condition | Amount Status |
|---|---|
| Expected and actual gross, fee and net agree | MATCHED |
| No confirmed settlement before deadline | PENDING_WITHIN_SLA |
| No confirmed settlement after deadline | MISSING_SETTLEMENT |
| Positive settlement below expected before deadline | PARTIALLY_SETTLED |
| Positive settlement below expected after deadline | UNDER_SETTLED |
| Actual net exceeds expected | OVER_SETTLED |

Invalid or ambiguous records cannot silently become matched.

Zero expected net requires explicit eligibility and
financial rule checks.

## 8. Exception Flags

| Flag | Condition |
|---|---|
| FEE_MISMATCH | Actual fee differs from expected fee |
| AMOUNT_MISMATCH | Gross amount or line arithmetic differs |
| DUPLICATE_SETTLEMENT | Repeated or conflicting settlement identity |
| UNEXPECTED_SETTLEMENT | No eligible matching payment |
| REQUIRES_INVESTIGATION | Ambiguous reference, currency or fee rule |

Multiple flags may coexist.

Matching net amounts alone are insufficient to establish
a fully matched reconciliation result.

## 9. Settlement SLA

Determine deadlines using:

- Eligible payment event time.
- Provider settlement cycle.
- Provider timezone.
- Provider cutoff.
- Configured calendar and deadline time.

Amount status and SLA status are separate.

A fully matched settlement completed after its deadline
is classified as MATCHED + LATE.

The exact SLA enumeration and boundary behavior will
be finalized in implementation tests.

## 10. Worked Example: Partial and Multiple Settlements

Payment gross: INR 10,000.

Expected fee: INR 100.

Expected net: INR 9,900.

| Event | Net Received | Cumulative Net | Outstanding |
|---|---:|---:|---:|
| Payment | 0 | 0 | 9,900 |
| S1 | 4,000 | 4,000 | 5,900 |
| S2 | 3,000 | 7,000 | 2,900 |
| S3 | 2,900 | 9,900 | 0 |

Before the deadline, S1 and S2 produce PARTIALLY_SETTLED.

After the deadline, an outstanding INR 2,900 produces
UNDER_SETTLED.

After S3, the amount status becomes MATCHED if all
other financial controls agree.

If S3 completes the settlement after the deadline,
the SLA status is LATE.

Repeated delivery of S2 must not increase the total.

## 11. Worked Example: Under-Settlement

| Metric | Amount (INR) |
|---|---:|
| Gross payment | 40,000 |
| Fee rate | 2% |
| Expected fee | 800 |
| Expected net | 39,200 |
| Actual net | 37,000 |
| Outstanding | 2,200 |

Assuming the deadline has passed:

Amount status: UNDER_SETTLED.

## 12. Worked Example: Historical Fee

| Period | Fee Rate |
|---|---:|
| June | 1% |
| July onwards | 2% |

A June payment of INR 10,000 reconciled in August
must use the applicable June rate.

Expected fee: INR 100.

Expected net: INR 9,900.

The reconciliation date does not determine the fee rate.

## 13. Batch-Level Reconciliation

Group valid settlement lines by:

```text
provider_id + batch_id + currency
```

Independently compare:

- Declared and computed unique line count.
- Declared and computed gross amount.
- Declared and computed fee amount.
- Declared and computed net amount.

Retain raw, rejected and duplicate record counts.

Flag count, gross, fee, net and missing-header
mismatches separately.

Never aggregate monetary totals across currencies.

Never count a batch header as a settlement line.

### Illustrative Batch Exception

| Control | Declared | Computed | Difference |
|---|---:|---:|---:|
| Unique lines | 3 | 3 | 0 |
| Gross (INR) | 10,000 | 10,000 | 0 |
| Fee (INR) | 100 | 100 | 0 |
| Net (INR) | 9,900 | 9,850 | 50 |

The batch requires investigation even though count,
gross and fee agree.

The net discrepancy indicates an arithmetic or reporting
inconsistency that must retain source evidence.

## 14. Reconciliation Output

Planned output attributes:

- Transaction identity.
- Provider identity.
- Currency.
- Expected gross, fee and net.
- Actual gross, fee and net.
- Outstanding amount.
- Valid settlement count.
- Amount status.
- SLA status.
- Exception flags.
- Applied fee rule version.
- Settlement deadline.
- Reconciliation as-of timestamp.
- Pipeline run ID.

## 15. Reliability Requirements

- Repeated runs must not inflate financial totals.
- Late settlements must trigger affected-key recomputation.
- Original payments and adjustments must remain traceable.
- Historical results must retain rule and as-of information.
- Invalid records must retain actionable reason codes.

## 16. Implementation Status

Business rules documented.

The reconciliation engine and automated financial
validation are not yet implemented.

Reference: BankFlow V2.0 Project Proposal, Sections 7-9.
