# BankFlow - Payment Lifecycle and Settlement Processing

Design baseline: V2.0

Status: Business design documented; implementation pending.

## 1. Payment Participants

| Participant | Responsibility |
|---|---|
| Customer | Initiates a payment |
| Merchant | Receives payment for goods or services |
| Issuing bank | Issues the customer payment instrument |
| Acquiring bank | Supports merchant payment acceptance |
| Payment provider | Facilitates payment and settlement processing |
| Card network | Facilitates card payment communication and clearing |

This is a simplified conceptual payment ecosystem.
Actual routing depends on the payment method.

## 2. Payment Processing Lifecycle

```mermaid
flowchart LR
    A[Initiation] --> B[Authorization]
    B --> C[Capture]
    C --> D[Clearing]
    D --> E[Settlement]
    E --> F[Reconciliation]
```

| Stage | Description |
|---|---|
| Initiation | Customer starts a payment |
| Authorization | Payment is approved or funds are reserved |
| Capture | Collection of authorized funds is requested |
| Clearing | Financial obligations are calculated |
| Settlement | Funds are transferred |
| Reconciliation | Expected and actual financial records are compared |

BankFlow analyzes payment and settlement data.
It does not execute these payment operations.

## 3. Simplified BankFlow Payment States

```mermaid
stateDiagram-v2
    [*] --> INITIATED
    INITIATED --> PROCESSING
    PROCESSING --> SUCCESS
    PROCESSING --> FAILED
    SUCCESS --> [*]
    FAILED --> [*]
```

Only settlement-eligible successful payments enter
the expected-settlement population.

Authorization alone does not establish settlement eligibility.

Settlement confirmation is independent of payment success.

## 4. Transaction and Event Grain

### Transaction

One record represents one payment identity.

### Payment Event

One record represents one lifecycle event.

A transaction may have multiple payment events.

Example:

| Event ID | Transaction ID | Sequence | State |
|---|---|---:|---|
| EVT001 | TXN001 | 1 | INITIATED |
| EVT002 | TXN001 | 2 | PROCESSING |
| EVT003 | TXN001 | 3 | SUCCESS |

Payment events preserve lifecycle history.

## 5. Event Ordering

The state processor must account for:

- Duplicate event identities.
- Conflicting event payloads.
- Out-of-order events.
- Late-arriving events.
- Invalid lifecycle transitions.

Use validated event sequences and event timestamps
to reconstruct the logical lifecycle.

Arrival order alone must not determine payment state.

Preserve event time, producer timestamp and ingestion time.

## 6. Settlement Processing

A payment provider transfers the applicable net settlement
amount after processing fees and eligible adjustments.

Example:

| Metric | Amount (INR) |
|---|---:|
| Gross payment | 25,000 |
| Processing fee at 2% | 500 |
| Expected net settlement | 24,500 |
| Actual settlement | 23,000 |
| Outstanding amount | 1,500 |

If the settlement deadline has passed, this example
is classified as UNDER_SETTLED, assuming valid references
and financial controls.

## 7. Settlement Cycles

| Cycle | Meaning |
|---|---|
| T+0 | Settlement due on the eligible processing date |
| T+1 | Settlement due one calendar day later |
| T+2 | Settlement due two calendar days later |

The prototype uses calendar days.

Provider-specific settlement cycles, cutoff times and
timezones determine the settlement deadline.

## 8. Settlement Deadline Calculation

1. Identify the eligible successful payment event time.
2. Convert the event timestamp to the provider timezone.
3. Apply the provider cutoff rule.
4. Determine the eligible processing date.
5. Add the configured settlement cycle.
6. Apply the configured deadline time.

Store timestamps in UTC and use provider-local time
for deadline calculations.

### Illustrative Prototype Convention

Assume:

- Provider timezone: Asia/Kolkata.
- Cutoff: 18:00.
- Events at or after cutoff roll to the next date.
- Settlement cycle: T+1.
- Deadline time: 18:00.

| Payment Event Time | Eligible Date | Deadline |
|---|---|---|
| 24 Nov, 15:00 | 24 Nov | 25 Nov, 18:00 |
| 24 Nov, 20:00 | 25 Nov | 26 Nov, 18:00 |

Exact cutoff boundary and deadline-time configuration
will be confirmed during implementation.

## 9. Financial Adjustments

| Adjustment | Description |
|---|---|
| Refund | Return of previously collected funds |
| Reversal | Reversal of an applicable payment operation |
| Chargeback | Financial adjustment arising from a payment dispute |

Original payment facts must remain unchanged.

Adjustments are maintained as separate records.

Only explicitly configured settlement-affecting
adjustments enter the expected net calculation.

## 10. Reconciliation and SLA

Financial amount status and SLA status are independent.

A fully and correctly settled payment can be late.

Example:

- Expected settlement: INR 9,900.
- Actual settlement: INR 9,900.
- All financial controls agree.
- Settlement received after deadline.

Result:

- Amount status: MATCHED.
- SLA status: LATE.

## 11. Implementation Status

Payment lifecycle and settlement concepts documented.

State processing, event validation and SLA calculations
will be implemented and tested in later milestones.

Reference: BankFlow V2.0 Project Proposal, Sections 3,
5, 7 and 8.
