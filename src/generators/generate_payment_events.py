
"""Generate synthetic payment lifecycle events for BankFlow."""

import csv
import json
import random

from collections import Counter, defaultdict
from datetime import datetime, timedelta
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def parse_timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def format_timestamp(value):
    return value.isoformat(timespec="seconds").replace("+00:00", "Z")


def generate_payment_events(config, transactions):

    profile = config["profiles"][config["active_profile"]]

    rng = random.Random(config["random_seed"])

    payment_events = []
    event_id = 1

    for transaction in transactions:

        initiated_at = parse_timestamp(
            transaction["initiated_at"]
        )

        processing_at = initiated_at + timedelta(
            seconds=rng.randint(1, 30)
        )

        completed_at = processing_at + timedelta(
            seconds=rng.randint(1, 120)
        )

        final_status = rng.choices(
            ["SUCCESS", "FAILED"],
            weights=[90, 10],
            k=1,
        )[0]

        lifecycle = [
            ("INITIATED", initiated_at),
            ("PROCESSING", processing_at),
            (final_status, completed_at),
        ]

        previous_producer_timestamp = None

        for sequence, (event_type, event_time) in enumerate(
            lifecycle,
            start=1,
        ):

            producer_timestamp = event_time + timedelta(
                seconds=rng.randint(0, 5)
            )

            # Preserve producer ordering in baseline data.
            if previous_producer_timestamp is not None:
                producer_timestamp = max(
                    producer_timestamp,
                    previous_producer_timestamp + timedelta(seconds=1),
                )

            event = {
                "event_id": f"EVT{event_id:010d}",
                "transaction_id": transaction["transaction_id"],
                "event_type": event_type,
                "event_time": format_timestamp(event_time),
                "event_sequence": sequence,
                "producer_timestamp": format_timestamp(
                    producer_timestamp
                ),
                "schema_version": "1.0",
            }

            payment_events.append(event)

            previous_producer_timestamp = producer_timestamp

            event_id += 1

    if len(payment_events) != profile["payment_events"]:
        raise ValueError(
            "Payment event count does not match configuration."
        )

    return payment_events


def validate_payment_events(payment_events, transactions, schema):

    validator = Draft202012Validator(
        schema,
        format_checker=FormatChecker(),
    )

    transaction_lookup = {
        transaction["transaction_id"]: transaction
        for transaction in transactions
    }

    event_ids = set()
    event_groups = defaultdict(list)

    for event in payment_events:

        # Validate the individual event schema.
        validator.validate(event)

        # Validate primary key uniqueness.
        if event["event_id"] in event_ids:
            raise ValueError("Duplicate event ID.")

        event_ids.add(event["event_id"])

        # Validate transaction reference.
        transaction_id = event["transaction_id"]

        if transaction_id not in transaction_lookup:
            raise ValueError("Invalid transaction reference.")

        event_time = parse_timestamp(event["event_time"])

        producer_timestamp = parse_timestamp(
            event["producer_timestamp"]
        )

        initiated_at = parse_timestamp(
            transaction_lookup[transaction_id]["initiated_at"]
        )

        if event_time < initiated_at:
            raise ValueError("Event predates transaction initiation.")

        if producer_timestamp < event_time:
            raise ValueError("Producer timestamp predates event time.")

        event_groups[transaction_id].append(event)

    # Ensure every transaction has payment events.
    if set(event_groups) != set(transaction_lookup):
        raise ValueError("Some transactions have no payment events.")

    # Validate the complete lifecycle of each transaction.
    for transaction_id, events in event_groups.items():

        events.sort(key=lambda event: event["event_sequence"])

        if len(events) != 3:
            raise ValueError(
                f"Expected three events: {transaction_id}"
            )

        sequences = [
            event["event_sequence"]
            for event in events
        ]

        if sequences != [1, 2, 3]:
            raise ValueError(
                f"Invalid event sequence: {transaction_id}"
            )

        event_types = [
            event["event_type"]
            for event in events
        ]

        valid_lifecycles = [
            ["INITIATED", "PROCESSING", "SUCCESS"],
            ["INITIATED", "PROCESSING", "FAILED"],
        ]

        if event_types not in valid_lifecycles:
            raise ValueError(
                f"Invalid payment lifecycle: {transaction_id}"
            )

        initiated_at = parse_timestamp(
            transaction_lookup[transaction_id]["initiated_at"]
        )

        if parse_timestamp(events[0]["event_time"]) != initiated_at:
            raise ValueError(
                f"Initiation timestamp mismatch: {transaction_id}"
            )

        # Validate chronological event and producer ordering.
        for previous, current in zip(events, events[1:]):

            if parse_timestamp(current["event_time"]) <= parse_timestamp(
                previous["event_time"]
            ):
                raise ValueError(
                    f"Invalid event time ordering: {transaction_id}"
                )

            if parse_timestamp(
                current["producer_timestamp"]
            ) <= parse_timestamp(previous["producer_timestamp"]):
                raise ValueError(
                    f"Invalid producer ordering: {transaction_id}"
                )


def main():

    config_path = PROJECT_ROOT / "config" / "generator_config.json"

    with config_path.open("r", encoding="utf-8") as file:
        config = json.load(file)

    output_root = PROJECT_ROOT / config["output_directory"]

    transactions_path = output_root / "sql" / "transactions.csv"

    with transactions_path.open(
        "r",
        newline="",
        encoding="utf-8",
    ) as file:
        transactions = list(csv.DictReader(file))

    schema_path = (
        PROJECT_ROOT
        / "config"
        / "schemas"
        / "payment_events.json"
    )

    with schema_path.open("r", encoding="utf-8") as file:
        schema = json.load(file)

    payment_events = generate_payment_events(
        config,
        transactions,
    )

    validate_payment_events(
        payment_events,
        transactions,
        schema,
    )

    output_dir = output_root / "json"
    output_dir.mkdir(parents=True, exist_ok=True)

    output_file = output_dir / "payment_events.json"

    with output_file.open("w", encoding="utf-8") as file:
        json.dump(payment_events, file, indent=4)

    event_counts = Counter(
        event["event_type"]
        for event in payment_events
    )

    print("\nBankFlow - Payment Events Generation")
    print("-" * 55)
    print(f"Active profile         : {config['active_profile']}")
    print(f"Transactions           : {len(transactions)}")
    print(f"Payment events         : {len(payment_events)}")
    print("Schema validation      : PASSED")
    print("Event ID uniqueness    : PASSED")
    print("Transaction references : PASSED")
    print("Transaction coverage   : PASSED")
    print("Event sequence         : PASSED")
    print("Lifecycle validation   : PASSED")
    print("Timestamp validation   : PASSED")

    print("\nPayment Event Distribution")
    print("-" * 35)

    for event_type, count in event_counts.items():
        print(f"{event_type:<20}: {count}")

    print(f"\nOutput file: {output_file}")


if __name__ == "__main__":
    main()
