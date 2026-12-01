
"""Independent financial and temporal validation for BankFlow."""

from collections import defaultdict
from datetime import datetime, timedelta, time, timezone
from decimal import Decimal, ROUND_HALF_UP
from zoneinfo import ZoneInfo

from validate_datasets import (
    CONFIG_PATH,
    load_json,
    load_datasets,
)


def parse_timestamp(value):
    return datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )


def require(condition, message):
    if not condition:
        raise ValueError(message)


def validate_payment_lifecycle(datasets):

    transactions = {
        row["transaction_id"]: row
        for row in datasets["transactions"]
    }

    event_groups = defaultdict(list)

    for event in datasets["payment_events"]:
        event_groups[event["transaction_id"]].append(event)

    require(
        set(event_groups) == set(transactions),
        "Payment event coverage mismatch.",
    )

    successful = {}
    failed = set()

    for transaction_id, events in event_groups.items():

        events = sorted(
            events,
            key=lambda row: row["event_sequence"],
        )

        require(
            len(events) == 3,
            f"Invalid event count: {transaction_id}",
        )

        require(
            [row["event_sequence"] for row in events]
            == [1, 2, 3],
            f"Invalid event sequence: {transaction_id}",
        )

        event_types = [
            row["event_type"] for row in events
        ]

        require(
            event_types in [
                ["INITIATED", "PROCESSING", "SUCCESS"],
                ["INITIATED", "PROCESSING", "FAILED"],
            ],
            f"Invalid lifecycle: {transaction_id}",
        )

        timestamps = [
            parse_timestamp(row["event_time"])
            for row in events
        ]

        require(
            timestamps[0] < timestamps[1] < timestamps[2],
            f"Invalid event chronology: {transaction_id}",
        )

        initiated_at = parse_timestamp(
            transactions[transaction_id]["initiated_at"]
        )

        require(
            timestamps[0] == initiated_at,
            f"Initiation timestamp mismatch: {transaction_id}",
        )

        for event in events:

            require(
                parse_timestamp(event["producer_timestamp"])
                >= parse_timestamp(event["event_time"]),
                f"Invalid producer timestamp: {event['event_id']}",
            )

        if event_types[-1] == "SUCCESS":
            successful[transaction_id] = timestamps[-1]
        else:
            failed.add(transaction_id)

    print("\nPayment Lifecycle Validation")
    print("-" * 60)

    print(f"Successful payments : {len(successful)}")
    print(f"Failed payments     : {len(failed)}")
    print("Event sequence      : PASSED")
    print("Event chronology    : PASSED")
    print("Lifecycle rules     : PASSED")

    return successful, failed


def validate_fee_history(datasets):

    groups = defaultdict(list)

    for rule in datasets["fee_configurations"]:

        key = (
            rule["provider_id"],
            rule["channel"],
            rule["currency"],
        )

        groups[key].append(rule)

        rate = rule["rate_bps"]
        fixed = rule["fixed_fee_minor"]

        require(
            rate >= 0 and fixed >= 0,
            f"Negative fee configuration: {key}",
        )

        if rule["fee_type"] == "PERCENTAGE":
            require(fixed == 0, f"Invalid percentage fee: {key}")

        elif rule["fee_type"] == "FIXED":
            require(rate == 0, f"Invalid fixed fee: {key}")

        minimum = rule["min_fee_minor"]
        maximum = rule["max_fee_minor"]

        if minimum is not None and maximum is not None:

            require(
                minimum <= maximum,
                f"Invalid fee limits: {key}",
            )

    for key, rules in groups.items():

        rules.sort(
            key=lambda row: parse_timestamp(
                row["effective_from"]
            )
        )

        for index, rule in enumerate(rules):

            start = parse_timestamp(
                rule["effective_from"]
            )

            end = rule["effective_to"]

            if end is not None:

                require(
                    parse_timestamp(end) > start,
                    f"Invalid fee validity period: {key}",
                )

            if index < len(rules) - 1:

                next_start = parse_timestamp(
                    rules[index + 1]["effective_from"]
                )

                require(
                    end is not None
                    and parse_timestamp(end) == next_start,
                    f"Fee history gap or overlap: {key}",
                )

            else:

                require(
                    end is None,
                    f"Latest fee rule is not open-ended: {key}",
                )

    print("\nHistorical Fee Validation")
    print("-" * 60)

    print(f"Historical rule groups : {len(groups)}")
    print("Fee configuration     : PASSED")
    print("Historical periods    : PASSED")

    return groups


def find_fee_rule(transaction, success_time, fee_groups):

    key = (
        transaction["provider_id"],
        transaction["payment_channel"],
        transaction["currency"],
    )

    applicable = []

    for rule in fee_groups.get(key, []):

        start = parse_timestamp(
            rule["effective_from"]
        )

        end = rule["effective_to"]

        if start <= success_time and (
            end is None
            or success_time < parse_timestamp(end)
        ):

            applicable.append(rule)

    require(
        len(applicable) == 1,
        f"Expected one applicable fee rule: {key}",
    )

    return applicable[0]


def calculate_expected_fee(gross_minor, rule):

    fee = Decimal(0)

    if rule["fee_type"] in (
        "PERCENTAGE",
        "COMBINED",
    ):

        fee += (
            Decimal(gross_minor)
            * Decimal(rule["rate_bps"])
            / Decimal(10000)
        )

    if rule["fee_type"] in (
        "FIXED",
        "COMBINED",
    ):

        fee += Decimal(
            rule["fixed_fee_minor"]
        )

    minimum = rule["min_fee_minor"]
    maximum = rule["max_fee_minor"]

    if minimum is not None:
        fee = max(fee, Decimal(minimum))

    if maximum is not None:
        fee = min(fee, Decimal(maximum))

    result = int(
        fee.quantize(
            Decimal("1"),
            rounding=ROUND_HALF_UP,
        )
    )

    require(
        0 <= result <= gross_minor,
        "Calculated fee is outside valid bounds.",
    )

    return result


def calculate_expected_deadline(success_time, provider):

    business_timezone = ZoneInfo(
        provider["timezone"]
    )

    local_success = success_time.astimezone(
        business_timezone
    )

    cutoff = time.fromisoformat(
        provider["cutoff_time"]
    )

    settlement_days = int(
        provider["settlement_cycle"].split("+")[1]
    )

    base_date = local_success.date()

    if local_success.time() > cutoff:
        base_date += timedelta(days=1)

    deadline_date = base_date + timedelta(
        days=settlement_days
    )

    local_deadline = datetime.combine(
        deadline_date,
        cutoff,
        tzinfo=business_timezone,
    )

    return local_deadline.astimezone(timezone.utc)


def validate_settlements(
    datasets,
    successful,
    fee_groups,
):

    transactions = {
        row["transaction_id"]: row
        for row in datasets["transactions"]
    }

    providers = {
        row["provider_id"]: row
        for row in datasets["payment_providers"]
    }

    settled_transactions = set()

    for settlement in datasets["settlements"]:

        transaction_id = settlement["transaction_id"]

        require(
            transaction_id in successful,
            f"Unexpected baseline settlement: {transaction_id}",
        )

        require(
            transaction_id not in settled_transactions,
            f"Repeated baseline settlement: {transaction_id}",
        )

        transaction = transactions[transaction_id]

        provider = providers[
            transaction["provider_id"]
        ]

        success_time = successful[transaction_id]

        require(
            settlement["provider_id"]
            == transaction["provider_id"],
            f"Provider mismatch: {transaction_id}",
        )

        require(
            settlement["provider_payment_ref"]
            == transaction["provider_payment_ref"],
            f"Payment reference mismatch: {transaction_id}",
        )

        require(
            settlement["currency"] == transaction["currency"],
            f"Currency mismatch: {transaction_id}",
        )

        require(
            settlement["status"] == "CONFIRMED",
            f"Invalid baseline settlement status: {transaction_id}",
        )

        rule = find_fee_rule(
            transaction,
            success_time,
            fee_groups,
        )

        expected_gross = transaction["amount_minor"]

        expected_fee = calculate_expected_fee(
            expected_gross,
            rule,
        )

        expected_net = expected_gross - expected_fee

        require(
            settlement["gross_minor"] == expected_gross,
            f"Gross amount mismatch: {transaction_id}",
        )

        require(
            settlement["fee_minor"] == expected_fee,
            f"Fee mismatch: {transaction_id}",
        )

        require(
            settlement["net_minor"] == expected_net,
            f"Net amount mismatch: {transaction_id}",
        )

        deadline = calculate_expected_deadline(
            success_time,
            provider,
        )

        settled_at = parse_timestamp(
            settlement["settled_at"]
        )

        require(
            settled_at == deadline,
            f"Baseline deadline mismatch: {transaction_id}",
        )

        require(
            settled_at >= success_time,
            f"Settlement before payment success: {transaction_id}",
        )

        local_date = settled_at.astimezone(
            ZoneInfo(provider["timezone"])
        ).date().isoformat()

        require(
            settlement["settlement_date"] == local_date,
            f"Settlement date mismatch: {transaction_id}",
        )

        settled_transactions.add(transaction_id)

    require(
        settled_transactions == set(successful),
        "Successful payment settlement coverage mismatch.",
    )

    print("\nSettlement Financial Validation")
    print("-" * 60)

    print(f"Settlements validated : {len(settled_transactions)}")
    print("Historical fee lookup : PASSED")
    print("Gross amount          : PASSED")
    print("Processing fee        : PASSED")
    print("Net settlement        : PASSED")
    print("Settlement deadline   : PASSED")
    print("Successful coverage   : PASSED")


def validate_batch_totals(datasets):

    groups = defaultdict(list)

    for settlement in datasets["settlements"]:

        key = (
            settlement["provider_id"],
            settlement["batch_id"],
            settlement["currency"],
        )

        groups[key].append(settlement)

    validated_keys = set()

    for batch in datasets["settlement_batches"]:

        key = (
            batch["provider_id"],
            batch["batch_id"],
            batch["currency"],
        )

        require(
            key not in validated_keys,
            f"Repeated batch header: {key}",
        )

        rows = groups.get(key, [])

        require(
            bool(rows),
            f"Batch has no settlement records: {key}",
        )

        require(
            batch["declared_count"] == len(rows),
            f"Batch count mismatch: {key}",
        )

        for field in (
            "gross_minor",
            "fee_minor",
            "net_minor",
        ):

            calculated = sum(
                row[field] for row in rows
            )

            require(
                batch[f"declared_{field}"] == calculated,
                f"Batch {field} mismatch: {key}",
            )

        require(
            batch["declared_gross_minor"]
            - batch["declared_fee_minor"]
            == batch["declared_net_minor"],
            f"Invalid batch arithmetic: {key}",
        )

        for row in rows:

            require(
                row["settlement_date"]
                == batch["settlement_date"],
                f"Batch date mismatch: {key}",
            )

            require(
                row["source_file_id"]
                == batch["source_file_id"],
                f"Batch source file mismatch: {key}",
            )

            require(
                parse_timestamp(batch["received_at"])
                >= parse_timestamp(row["settled_at"]),
                f"Batch received before settlement: {key}",
            )

        validated_keys.add(key)

    require(
        validated_keys == set(groups),
        "Settlement batch coverage mismatch.",
    )

    print("\nBatch Financial Validation")
    print("-" * 60)

    print(f"Batches validated : {len(validated_keys)}")
    print("Declared counts   : PASSED")
    print("Financial totals  : PASSED")
    print("Batch timestamps  : PASSED")
    print("Batch coverage    : PASSED")


def validate_adjustments(datasets, successful):

    transactions = {
        row["transaction_id"]: row
        for row in datasets["transactions"]
    }

    settlements = {
        row["transaction_id"]: row
        for row in datasets["settlements"]
    }

    adjustments = datasets["transaction_adjustments"]

    for adjustment in adjustments:

        transaction_id = adjustment[
            "original_transaction_id"
        ]

        require(
            transaction_id in successful,
            f"Adjustment for unsuccessful payment: {transaction_id}",
        )

        transaction = transactions[transaction_id]

        require(
            0 < adjustment["amount_minor"]
            <= transaction["amount_minor"],
            f"Invalid adjustment amount: {transaction_id}",
        )

        require(
            adjustment["status"] == "PENDING",
            f"Unexpected baseline adjustment status: {transaction_id}",
        )

        require(
            parse_timestamp(adjustment["adjustment_time"])
            >= parse_timestamp(
                settlements[transaction_id]["settled_at"]
            ),
            f"Invalid adjustment timestamp: {transaction_id}",
        )

    print("\nAdjustment Validation")
    print("-" * 60)

    print(f"Adjustments validated : {len(adjustments)}")
    print("Payment eligibility   : PASSED")
    print("Adjustment amounts    : PASSED")
    print("Adjustment timestamps : PASSED")
    print("Baseline status       : PASSED")


def main():

    config = load_json(CONFIG_PATH)

    datasets = load_datasets(config)

    print("\nBankFlow - Financial and Temporal Validation")
    print("=" * 60)

    successful, failed = validate_payment_lifecycle(
        datasets
    )

    fee_groups = validate_fee_history(datasets)

    validate_settlements(
        datasets,
        successful,
        fee_groups,
    )

    validate_batch_totals(datasets)

    validate_adjustments(
        datasets,
        successful,
    )

    print("\nFinancial Data Quality Summary")
    print("=" * 60)

    print("Payment lifecycle       : PASSED")
    print("Historical fee rules    : PASSED")
    print("Settlement calculations : PASSED")
    print("Settlement deadlines    : PASSED")
    print("Batch financial totals  : PASSED")
    print("Transaction adjustments : PASSED")

    print("\nFinancial and temporal validation: PASSED")


if __name__ == "__main__":
    main()
