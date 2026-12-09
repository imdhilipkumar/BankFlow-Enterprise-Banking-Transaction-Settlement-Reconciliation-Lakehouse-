import json
from pathlib import Path

import pytest
from jsonschema.validators import validator_for

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SCHEMA_DIR = PROJECT_ROOT / "config" / "schemas"

DATASETS = [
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


@pytest.mark.parametrize("dataset", DATASETS)
def test_data_contract(dataset):
    schema_path = SCHEMA_DIR / f"{dataset}.json"

    assert schema_path.is_file(), f"Missing schema: {dataset}"

    with schema_path.open(encoding="utf-8") as file:
        schema = json.load(file)

    assert isinstance(schema, dict)
    assert schema, f"Empty schema: {dataset}"

    validator = validator_for(schema)
    validator.check_schema(schema)