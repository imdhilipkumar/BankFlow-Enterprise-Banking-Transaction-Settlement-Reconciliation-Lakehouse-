
import json
from pathlib import Path

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError


# Locate the project root and schema directory
PROJECT_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_DIR = PROJECT_ROOT / "config" / "schemas"

EXPECTED_DATASETS = [
    "customers",
    "accounts",
    "transactions",
    "payment_events",
    "payment_providers",
    "fee_configurations",
    "settlement_batches",
    "settlements",
    "transaction_adjustments",
]


def validate_schemas():
    passed = 0
    failed = 0

    print("\nBankFlow - Schema Validation")
    print("-" * 50)

    for dataset in EXPECTED_DATASETS:
        schema_file = SCHEMA_DIR / f"{dataset}.json"

        try:
            with schema_file.open("r", encoding="utf-8") as file:
                schema = json.load(file)

            Draft202012Validator.check_schema(schema)

            print(f"[PASS] {schema_file.name}")
            passed += 1

        except (OSError, json.JSONDecodeError, SchemaError) as error:
            print(f"[FAIL] {schema_file.name}")
            print(f"       Reason: {error}")
            failed += 1

    print("-" * 50)
    print(f"Total schemas : {len(EXPECTED_DATASETS)}")
    print(f"Passed        : {passed}")
    print(f"Failed        : {failed}")

    return failed == 0


if __name__ == "__main__":
    raise SystemExit(0 if validate_schemas() else 1)
