
"""Generate synthetic bank account records for BankFlow."""

import csv
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

from faker import Faker
from jsonschema import Draft202012Validator, FormatChecker


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def generate_accounts(config, customers):
    """Generate accounts linked to existing customers."""

    profile = config["profiles"][config["active_profile"]]
    account_count = profile["accounts"]
    seed = config["random_seed"]

    fake = Faker(config["locale"])
    fake.seed_instance(seed)
    rng = random.Random(seed)

    start_date = datetime.fromisoformat(
        config["date_range"]["start_date"]
    ).replace(tzinfo=timezone.utc)

    end_date = datetime.fromisoformat(
        config["date_range"]["end_date"]
    ).replace(tzinfo=timezone.utc) + timedelta(days=1)

    if not customers:
        raise ValueError("Customer dataset is empty.")

    if account_count < len(customers):
        raise ValueError(
            "Account count must be at least the customer count."
        )

    # Assign one account to every customer
    account_owners = customers.copy()

    # Distribute the remaining accounts
    remaining_accounts = account_count - len(customers)

    account_owners.extend(
        rng.choices(customers, k=remaining_accounts)
    )

    accounts = []

    for i, customer in enumerate(account_owners, start=1):

        customer_created_at = datetime.fromisoformat(
            customer["created_at"].replace("Z", "+00:00")
        )

        earliest_opening = max(
            customer_created_at,
            start_date - timedelta(days=365),
        )

        opened_at = fake.date_time_between_dates(
            datetime_start=earliest_opening,
            datetime_end=start_date,
            tzinfo=timezone.utc,
        )

        updated_at = fake.date_time_between_dates(
            datetime_start=opened_at,
            datetime_end=end_date - timedelta(seconds=1),
            tzinfo=timezone.utc,
        )

        account = {
            "account_id": f"ACC{i:05d}",
            "customer_id": customer["customer_id"],
            "account_type": rng.choices(
                ["SAVINGS", "CURRENT", "CREDIT_CARD"],
                weights=[60, 15, 25],
                k=1,
            )[0],
            "currency": config["currency"],
            "account_status": rng.choices(
                ["ACTIVE", "INACTIVE", "BLOCKED", "CLOSED"],
                weights=[90, 5, 3, 2],
                k=1,
            )[0],
            "opened_at": opened_at.isoformat(
                timespec="seconds"
            ).replace("+00:00", "Z"),
            "updated_at": updated_at.isoformat(
                timespec="seconds"
            ).replace("+00:00", "Z"),
        }

        accounts.append(account)

    return accounts


def main():

    # Load generator configuration
    config_path = (
        PROJECT_ROOT / "config" / "generator_config.json"
    )

    with config_path.open("r", encoding="utf-8") as file:
        config = json.load(file)

    output_dir = (
        PROJECT_ROOT / config["output_directory"] / "sql"
    )

    # Read existing customer records
    customers_file = output_dir / "customers.csv"

    with customers_file.open(
        "r", newline="", encoding="utf-8"
    ) as file:
        customers = list(csv.DictReader(file))

    accounts = generate_accounts(config, customers)

    # Load account data contract
    schema_path = (
        PROJECT_ROOT / "config" / "schemas" / "accounts.json"
    )

    with schema_path.open("r", encoding="utf-8") as file:
        schema = json.load(file)

    validator = Draft202012Validator(
        schema,
        format_checker=FormatChecker(),
    )

    # Validate customer and account relationships
    customer_ids = {
        customer["customer_id"] for customer in customers
    }

    account_ids = set()
    assigned_customers = set()

    for account in accounts:
        validator.validate(account)

        if account["customer_id"] not in customer_ids:
            raise ValueError("Invalid customer reference.")

        if account["account_id"] in account_ids:
            raise ValueError("Duplicate account ID.")

        account_ids.add(account["account_id"])
        assigned_customers.add(account["customer_id"])

    if assigned_customers != customer_ids:
        raise ValueError("Some customers have no accounts.")

    # Export SQL-ready account records
    output_file = output_dir / "accounts.csv"

    with output_file.open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(accounts[0].keys()),
        )

        writer.writeheader()
        writer.writerows(accounts)

    print("\nBankFlow - Account Data Generation")
    print("-" * 50)
    print(f"Active profile : {config['active_profile']}")
    print(f"Random seed    : {config['random_seed']}")
    print(f"Customers      : {len(customers)}")
    print(f"Accounts       : {len(accounts)}")
    print("Schema validation       : PASSED")
    print("Referential integrity   : PASSED")
    print("Account ID uniqueness   : PASSED")
    print("Customer coverage       : PASSED")
    print(f"Output file    : {output_file}")


if __name__ == "__main__":
    main()
