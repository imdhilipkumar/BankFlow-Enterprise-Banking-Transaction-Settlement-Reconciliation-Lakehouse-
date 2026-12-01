
"""Generate synthetic customer master records for BankFlow."""

import csv
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

from faker import Faker
from jsonschema import Draft202012Validator, FormatChecker


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def generate_customers(config):
    """Generate customer records using the active profile."""

    profile = config["profiles"][config["active_profile"]]
    customer_count = profile["customers"]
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

    cities = [
        "Chennai",
        "Bengaluru",
        "Mumbai",
        "Hyderabad",
        "Delhi",
        "Pune",
        "Kolkata",
        "Coimbatore",
        "Ahmedabad",
        "Kochi",
    ]

    customers = []

    for i in range(1, customer_count + 1):
        created_at = fake.date_time_between_dates(
            datetime_start=start_date - timedelta(days=730),
            datetime_end=start_date,
            tzinfo=timezone.utc,
        )

        updated_at = fake.date_time_between_dates(
            datetime_start=created_at,
            datetime_end=end_date - timedelta(seconds=1),
            tzinfo=timezone.utc,
        )

        customer = {
            "customer_id": f"CUST{i:05d}",
            "name": fake.name(),
            "city": rng.choice(cities),
            "kyc_status": rng.choices(
                ["VERIFIED", "PENDING", "REJECTED"],
                weights=[90, 8, 2],
                k=1,
            )[0],
            "customer_status": rng.choices(
                ["ACTIVE", "INACTIVE", "BLOCKED"],
                weights=[90, 8, 2],
                k=1,
            )[0],
            "created_at": created_at.isoformat(
                timespec="seconds"
            ).replace("+00:00", "Z"),
            "updated_at": updated_at.isoformat(
                timespec="seconds"
            ).replace("+00:00", "Z"),
        }

        customers.append(customer)

    return customers


def main():
    config_path = PROJECT_ROOT / "config" / "generator_config.json"

    with config_path.open("r", encoding="utf-8") as file:
        config = json.load(file)

    customers = generate_customers(config)

    # Load the customer data contract
    schema_path = (
        PROJECT_ROOT / "config" / "schemas" / "customers.json"
    )

    with schema_path.open("r", encoding="utf-8") as file:
        schema = json.load(file)

    # Validate every generated customer
    validator = Draft202012Validator(
        schema,
        format_checker=FormatChecker(),
    )

    for customer in customers:
        validator.validate(customer)

    # Export SQL-ready customer data
    output_dir = (
        PROJECT_ROOT / config["output_directory"] / "sql"
    )

    output_dir.mkdir(parents=True, exist_ok=True)

    output_file = output_dir / "customers.csv"

    with output_file.open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(customers[0].keys()),
        )

        writer.writeheader()
        writer.writerows(customers)

    print("\nBankFlow - Customer Data Generation")
    print("-" * 50)
    print(f"Active profile : {config['active_profile']}")
    print(f"Random seed    : {config['random_seed']}")
    print(f"Customers      : {len(customers)}")
    print("Validation     : PASSED")
    print(f"Output file    : {output_file}")


if __name__ == "__main__":
    main()
