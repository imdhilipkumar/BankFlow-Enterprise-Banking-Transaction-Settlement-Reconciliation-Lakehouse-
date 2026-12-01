
"""Generate synthetic banking transactions for BankFlow."""

import csv
import json
import random

from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def parse_timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def format_timestamp(value):
    return value.isoformat(timespec="seconds").replace("+00:00", "Z")


def generate_transactions(config, accounts, providers):

    profile = config["profiles"][config["active_profile"]]
    transaction_count = profile["transactions"]

    rng = random.Random(config["random_seed"])

    start_date = datetime.fromisoformat(
        config["date_range"]["start_date"]
    ).replace(tzinfo=timezone.utc)

    end_date = datetime.fromisoformat(
        config["date_range"]["end_date"]
    ).replace(tzinfo=timezone.utc) + timedelta(days=1)

    active_accounts = [
        account
        for account in accounts
        if account["account_status"] == "ACTIVE"
        and account["currency"] == config["currency"]
        and parse_timestamp(account["opened_at"]) <= start_date
    ]

    active_providers = [
        provider
        for provider in providers
        if provider["status"] == "ACTIVE"
        and provider["currency"] == config["currency"]
    ]

    if len(active_accounts) < 2:
        raise ValueError("At least two active accounts are required.")

    if not active_providers:
        raise ValueError("No active payment providers available.")

    channels = [
        "UPI",
        "CARD",
        "NET_BANKING",
        "WALLET",
    ]

    channel_weights = [50, 30, 15, 5]

    source_systems = {
        "UPI": ["MOBILE_BANKING", "MERCHANT_GATEWAY"],
        "CARD": ["MERCHANT_GATEWAY"],
        "NET_BANKING": ["INTERNET_BANKING", "MERCHANT_GATEWAY"],
        "WALLET": ["MOBILE_BANKING", "MERCHANT_GATEWAY"],
    }

    transactions = []

    # Reserve time for subsequent payment lifecycle events.
    latest_initiation = end_date - timedelta(days=1)

    total_seconds = int(
        (latest_initiation - start_date).total_seconds()
    )

    for index in range(1, transaction_count + 1):

        source_account, destination_account = rng.sample(
            active_accounts,
            2,
        )

        provider = rng.choice(active_providers)

        channel = rng.choices(
            channels,
            weights=channel_weights,
            k=1,
        )[0]

        source_system = rng.choice(source_systems[channel])

        initiated_at = start_date + timedelta(
            seconds=rng.randrange(total_seconds)
        )

        updated_at = initiated_at + timedelta(
            seconds=rng.randint(0, 3600)
        )

        # Generate transaction amount in paise.
        amount_minor = rng.randint(10000, 10000000)

        transaction = {
            "transaction_id": f"TXN{index:08d}",
            "source_account_id": source_account["account_id"],
            "destination_account_id": destination_account["account_id"],
            "provider_id": provider["provider_id"],
            "provider_payment_ref": (
                f"{provider['provider_id']}-PAY{index:08d}"
            ),
            "amount_minor": amount_minor,
            "currency": config["currency"],
            "payment_channel": channel,
            "initiated_at": format_timestamp(initiated_at),
            "source_system": source_system,
            "updated_at": format_timestamp(updated_at),
        }

        transactions.append(transaction)

    return transactions


def validate_transactions(transactions, accounts, providers, schema):

    validator = Draft202012Validator(
        schema,
        format_checker=FormatChecker(),
    )

    account_lookup = {
        account["account_id"]: account
        for account in accounts
    }

    provider_lookup = {
        provider["provider_id"]: provider
        for provider in providers
    }

    transaction_ids = set()
    provider_references = set()

    for transaction in transactions:

        validator.validate(transaction)

        transaction_id = transaction["transaction_id"]

        if transaction_id in transaction_ids:
            raise ValueError("Duplicate transaction ID.")

        transaction_ids.add(transaction_id)

        reference_key = (
            transaction["provider_id"],
            transaction["provider_payment_ref"],
        )

        if reference_key in provider_references:
            raise ValueError("Duplicate provider payment reference.")

        provider_references.add(reference_key)

        source_id = transaction["source_account_id"]
        destination_id = transaction["destination_account_id"]

        if source_id not in account_lookup:
            raise ValueError("Invalid source account.")

        if destination_id not in account_lookup:
            raise ValueError("Invalid destination account.")

        if source_id == destination_id:
            raise ValueError("Source and destination accounts are identical.")

        initiated_at = parse_timestamp(transaction["initiated_at"])
        updated_at = parse_timestamp(transaction["updated_at"])

        for account_id in (source_id, destination_id):

            account = account_lookup[account_id]

            if account["account_status"] != "ACTIVE":
                raise ValueError("Transaction references an inactive account.")

            if account["currency"] != transaction["currency"]:
                raise ValueError("Account currency mismatch.")

            if parse_timestamp(account["opened_at"]) > initiated_at:
                raise ValueError("Transaction predates account opening.")

        provider = provider_lookup.get(transaction["provider_id"])

        if provider is None:
            raise ValueError("Invalid payment provider.")

        if provider["status"] != "ACTIVE":
            raise ValueError("Inactive payment provider.")

        if provider["currency"] != transaction["currency"]:
            raise ValueError("Provider currency mismatch.")

        if transaction["amount_minor"] <= 0:
            raise ValueError("Transaction amount must be positive.")

        if updated_at < initiated_at:
            raise ValueError("Invalid transaction timestamps.")


def main():

    config_path = PROJECT_ROOT / "config" / "generator_config.json"

    with config_path.open("r", encoding="utf-8") as file:
        config = json.load(file)

    output_root = PROJECT_ROOT / config["output_directory"]

    accounts_path = output_root / "sql" / "accounts.csv"

    with accounts_path.open("r", newline="", encoding="utf-8") as file:
        accounts = list(csv.DictReader(file))

    providers_path = output_root / "api" / "payment_providers.json"

    with providers_path.open("r", encoding="utf-8") as file:
        providers = json.load(file)

    schema_path = (
        PROJECT_ROOT
        / "config"
        / "schemas"
        / "transactions.json"
    )

    with schema_path.open("r", encoding="utf-8") as file:
        schema = json.load(file)

    transactions = generate_transactions(
        config,
        accounts,
        providers,
    )

    validate_transactions(
        transactions,
        accounts,
        providers,
        schema,
    )

    output_dir = output_root / "sql"
    output_dir.mkdir(parents=True, exist_ok=True)

    output_file = output_dir / "transactions.csv"

    with output_file.open("w", newline="", encoding="utf-8") as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(transactions[0].keys()),
        )

        writer.writeheader()
        writer.writerows(transactions)

    channel_counts = Counter(
        transaction["payment_channel"]
        for transaction in transactions
    )

    print("\nBankFlow - Transaction Data Generation")
    print("-" * 55)
    print(f"Active profile         : {config['active_profile']}")
    print(f"Transactions           : {len(transactions)}")
    print("Schema validation      : PASSED")
    print("Primary key uniqueness : PASSED")
    print("Provider references    : PASSED")
    print("Account references     : PASSED")
    print("Account eligibility    : PASSED")
    print("Currency validation    : PASSED")
    print("Timestamp validation   : PASSED")
    print("Amount validation      : PASSED")

    print("\nPayment Channel Distribution")
    print("-" * 35)

    for channel, count in channel_counts.items():
        print(f"{channel:<20}: {count}")

    print(f"\nOutput file: {output_file}")


if __name__ == "__main__":
    main()
