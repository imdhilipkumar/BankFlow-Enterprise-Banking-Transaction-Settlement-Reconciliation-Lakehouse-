
"""Independent data quality validation for BankFlow."""

import csv
import json

from pathlib import Path
from jsonschema import Draft202012Validator, FormatChecker


PROJECT_ROOT = Path(__file__).resolve().parents[2]

SCHEMA_DIR = PROJECT_ROOT / "config" / "schemas"

CONFIG_PATH = PROJECT_ROOT / "config/generator_config.json"


DATASET_PATHS = {
    "customers": "sql/customers.csv",
    "accounts": "sql/accounts.csv",
    "transactions": "sql/transactions.csv",
    "fee_configurations": "sql/fee_configurations.csv",
    "payment_providers": "api/payment_providers.json",
    "payment_events": "json/payment_events.json",
    "settlements": "csv/settlements.csv",
    "settlement_batches": "csv/settlement_batches.csv",
    "transaction_adjustments": "json/transaction_adjustments.json",
}


PRIMARY_KEYS = {
    "customers": ("customer_id",),
    "accounts": ("account_id",),
    "transactions": ("transaction_id",),
    "fee_configurations": ("fee_config_id",),
    "payment_providers": ("provider_id",),
    "payment_events": ("event_id",),
    "settlements": ("provider_id", "settlement_id"),
    "settlement_batches": ("provider_id", "batch_id"),
    "transaction_adjustments": ("adjustment_id",),
}


def load_json(path):
    with path.open("r", encoding="utf-8") as file:
        return json.load(file)


def load_csv(path, schema):

    with path.open(
        "r",
        encoding="utf-8",
        newline="",
    ) as file:

        reader = csv.DictReader(file)

        properties = schema["properties"]

        if set(reader.fieldnames or []) != set(properties):
            raise ValueError(f"Column mismatch: {path.name}")

        records = []

        for row in reader:

            converted = {}

            for column, value in row.items():

                field_type = properties[column].get("type")

                types = (
                    field_type
                    if isinstance(field_type, list)
                    else [field_type]
                )

                if value == "" and "null" in types:
                    converted[column] = None

                elif "integer" in types:
                    converted[column] = int(value)

                elif "number" in types:
                    converted[column] = float(value)

                else:
                    converted[column] = value

            records.append(converted)

    return records


def load_datasets(config):

    data_dir = PROJECT_ROOT / config["output_directory"]

    datasets = {}

    for name, relative_path in DATASET_PATHS.items():

        path = data_dir / relative_path

        schema = load_json(
            SCHEMA_DIR / f"{name}.json"
        )

        if path.suffix == ".csv":
            datasets[name] = load_csv(path, schema)
        else:
            datasets[name] = load_json(path)

    return datasets


def validate_schemas(datasets):

    print("\nSchema Validation")
    print("-" * 60)

    for name, records in datasets.items():

        schema = load_json(
            SCHEMA_DIR / f"{name}.json"
        )

        validator = Draft202012Validator(
            schema,
            format_checker=FormatChecker(),
        )

        for index, record in enumerate(records, start=1):

            errors = list(validator.iter_errors(record))

            if errors:

                raise ValueError(
                    f"{name}, row {index}: "
                    f"{errors[0].message}"
                )

        print(f"{name:<30}: PASSED")


def validate_primary_keys(datasets):

    print("\nPrimary Key Validation")
    print("-" * 60)

    for name, columns in PRIMARY_KEYS.items():

        seen = set()

        for record in datasets[name]:

            key = tuple(
                record[column] for column in columns
            )

            if any(value in (None, "") for value in key):
                raise ValueError(
                    f"Null primary key in {name}: {key}"
                )

            if key in seen:
                raise ValueError(
                    f"Duplicate primary key in {name}: {key}"
                )

            seen.add(key)

        print(f"{name:<30}: PASSED")


def validate_relationship(
    datasets,
    child,
    child_columns,
    parent,
    parent_columns,
):

    parent_keys = {
        tuple(row[column] for column in parent_columns)
        for row in datasets[parent]
    }

    for row in datasets[child]:

        child_key = tuple(
            row[column] for column in child_columns
        )

        if child_key not in parent_keys:

            raise ValueError(
                f"Invalid foreign key: "
                f"{child} -> {parent}: {child_key}"
            )

    print(
        f"{child}.{'+'.join(child_columns)} "
        f"-> {parent}: PASSED"
    )


def validate_foreign_keys(datasets):

    print("\nForeign Key Validation")
    print("-" * 60)

    relationships = [
        (
            "accounts", ("customer_id",),
            "customers", ("customer_id",),
        ),
        (
            "transactions", ("source_account_id",),
            "accounts", ("account_id",),
        ),
        (
            "transactions", ("destination_account_id",),
            "accounts", ("account_id",),
        ),
        (
            "transactions", ("provider_id",),
            "payment_providers", ("provider_id",),
        ),
        (
            "fee_configurations", ("provider_id",),
            "payment_providers", ("provider_id",),
        ),
        (
            "payment_events", ("transaction_id",),
            "transactions", ("transaction_id",),
        ),
        (
            "settlements", ("transaction_id",),
            "transactions", ("transaction_id",),
        ),
        (
            "settlements", ("provider_id",),
            "payment_providers", ("provider_id",),
        ),
        (
            "settlement_batches", ("provider_id",),
            "payment_providers", ("provider_id",),
        ),
        (
            "settlements", ("provider_id", "batch_id"),
            "settlement_batches", ("provider_id", "batch_id"),
        ),
        (
            "transaction_adjustments",
            ("original_transaction_id",),
            "transactions", ("transaction_id",),
        ),
    ]

    for relationship in relationships:

        validate_relationship(
            datasets,
            *relationship,
        )


def validate_record_counts(config, datasets):

    print("\nRecord Count Validation")
    print("-" * 60)

    profile = config["profiles"][
        config["active_profile"]
    ]

    successful_ids = {
        event["transaction_id"]
        for event in datasets["payment_events"]
        if event["event_type"] == "SUCCESS"
    }

    batch_keys = {
        (row["provider_id"], row["batch_id"])
        for row in datasets["settlements"]
    }

    for name, records in datasets.items():

        actual = len(records)

        if name == "settlements":

            expected = len(successful_ids)

            if actual > profile["max_settlements"]:
                raise ValueError(
                    "Settlement maximum exceeded."
                )

        elif name == "settlement_batches":

            expected = len(batch_keys)

        else:

            expected = profile[name]

        if actual != expected:

            raise ValueError(
                f"{name}: expected {expected}, "
                f"found {actual}"
            )

        print(
            f"{name:<30}: {actual:>6,} | PASSED"
        )


def main():

    config = load_json(CONFIG_PATH)

    datasets = load_datasets(config)

    print("\nBankFlow - Independent Dataset Validation")
    print("=" * 60)

    print(f"Active profile : {config['active_profile']}")
    print(f"Dataset count  : {len(datasets)}")

    validate_schemas(datasets)

    validate_primary_keys(datasets)

    validate_foreign_keys(datasets)

    validate_record_counts(config, datasets)

    print("\nData Quality Summary")
    print("=" * 60)

    print("Schema validation      : PASSED")
    print("Primary key validation : PASSED")
    print("Foreign key validation : PASSED")
    print("Record count validation: PASSED")

    print(
        f"Total records validated: "
        f"{sum(len(rows) for rows in datasets.values()):,}"
    )

    print("\nBaseline dataset validation: PASSED")


if __name__ == "__main__":
    main()
