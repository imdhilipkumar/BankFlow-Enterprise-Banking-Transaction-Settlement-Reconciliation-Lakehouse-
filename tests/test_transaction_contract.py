import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

PROJECT_ROOT = Path(__file__).resolve().parents[1]

SCHEMA_PATH = PROJECT_ROOT / "config" / "schemas" / "transactions.json"

with SCHEMA_PATH.open(encoding="utf-8") as file:
    TRANSACTION_SCHEMA = json.load(file)

VALIDATOR = Draft202012Validator(TRANSACTION_SCHEMA)


@pytest.fixture
def valid_transaction():
    return {
        "transaction_id": "TXN000001",
        "source_account_id": "ACC000001",
        "destination_account_id": "ACC000002",
        "provider_id": "PRV001",
        "provider_payment_ref": "REF000001",
        "amount_minor": 250000,
        "currency": "INR",
        "payment_channel": "UPI",
        "initiated_at": "2026-12-09T10:00:00+05:30",
        "source_system": "MOBILE_BANKING",
        "updated_at": "2026-12-09T10:05:00+05:30",
    }


def test_valid_transaction(valid_transaction):
    assert VALIDATOR.is_valid(valid_transaction)


@pytest.mark.parametrize(
    "field,value",
    [
        ("amount_minor", -100),
        ("amount_minor", 0),
        ("amount_minor", "250000"),
        ("currency", "USD"),
        ("payment_channel", "INVALID"),
        ("transaction_id", ""),
        ("source_system", "UNKNOWN"),
    ],
)
def test_invalid_transaction(valid_transaction, field, value):
    valid_transaction[field] = value

    assert not VALIDATOR.is_valid(valid_transaction)


def test_missing_transaction_id(valid_transaction):
    del valid_transaction["transaction_id"]

    assert not VALIDATOR.is_valid(valid_transaction)


def test_unexpected_field(valid_transaction):
    valid_transaction["unknown_field"] = "unexpected"

    assert not VALIDATOR.is_valid(valid_transaction)