"""Generate and validate baseline transaction adjustments for BankFlow."""
import csv
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def load_json(path):
    with path.open(encoding="utf-8") as file:
        return json.load(file)


def load_csv(path):
    with path.open(encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


def parse_timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def generate_transaction_adjustments(config, transactions, events, settlements):
    count = config["profiles"][config["active_profile"]]["transaction_adjustments"]
    rng = random.Random(config["random_seed"])
    successful = {e["transaction_id"] for e in events if e["event_type"] == "SUCCESS"}
    settled = {s["transaction_id"]: s for s in settlements if s["status"] == "CONFIRMED"}
    eligible = [t for t in transactions if t["transaction_id"] in successful and t["transaction_id"] in settled]
    if count > len(eligible):
        raise ValueError("Not enough eligible transactions for unique adjustments.")
    adjustments = []
    for index, transaction in enumerate(rng.sample(eligible, count), start=1):
        txn_id = transaction["transaction_id"]
        kind = rng.choices(["REFUND", "REVERSAL", "CHARGEBACK"], weights=[70, 15, 15], k=1)[0]
        gross = int(transaction["amount_minor"])
        amount = rng.randint(1, gross) if kind == "REFUND" else gross
        adjustment_time = parse_timestamp(settled[txn_id]["settled_at"]) + timedelta(days=rng.randint(1, 7), seconds=rng.randint(0, 86399))
        adjustments.append({
            "adjustment_id": f"ADJ{index:010d}",
            "original_transaction_id": txn_id,
            "type": kind,
            "amount_minor": amount,
            "adjustment_time": adjustment_time.isoformat(timespec="seconds").replace("+00:00", "Z"),
            "status": "PENDING",
            "provider_ref": f"{transaction['provider_id']}-ADJ{index:010d}",
        })
    return adjustments


def validate_transaction_adjustments(adjustments, transactions, events, settlements, schema, expected_count):
    validator = Draft202012Validator(schema, format_checker=FormatChecker())
    txn_lookup = {t["transaction_id"]: t for t in transactions}
    success_lookup = {e["transaction_id"]: e for e in events if e["event_type"] == "SUCCESS"}
    settled = {s["transaction_id"]: s for s in settlements if s["status"] == "CONFIRMED"}
    ids, refs, used_transactions = set(), set(), set()
    if len(adjustments) != expected_count:
        raise ValueError("Unexpected adjustment count.")
    for record in adjustments:
        validator.validate(record)
        txn_id = record["original_transaction_id"]
        if record["adjustment_id"] in ids or record["provider_ref"] in refs or txn_id in used_transactions:
            raise ValueError("Duplicate baseline adjustment.")
        if txn_id not in txn_lookup or txn_id not in success_lookup or txn_id not in settled:
            raise ValueError(f"Invalid adjustment transaction: {txn_id}")
        transaction = txn_lookup[txn_id]
        gross = int(transaction["amount_minor"])
        if not 0 < record["amount_minor"] <= gross:
            raise ValueError("Adjustment exceeds original amount.")
        if record["type"] != "REFUND" and record["amount_minor"] != gross:
            raise ValueError("Expected full baseline reversal or chargeback.")
        timestamp = parse_timestamp(record["adjustment_time"])
        if timestamp <= max(parse_timestamp(settled[txn_id]["settled_at"]), parse_timestamp(success_lookup[txn_id]["event_time"])):
            raise ValueError("Adjustment must follow successful settlement.")
        if record["status"] != "PENDING" or not record["provider_ref"].startswith(transaction["provider_id"] + "-ADJ"):
            raise ValueError("Invalid baseline status or provider reference.")
        ids.add(record["adjustment_id"])
        refs.add(record["provider_ref"])
        used_transactions.add(txn_id)


def main():
    config = load_json(PROJECT_ROOT / "config/generator_config.json")
    root = PROJECT_ROOT / config["output_directory"]
    transactions = load_csv(root / "sql/transactions.csv")
    events = load_json(root / "json/payment_events.json")
    settlements = load_csv(root / "csv/settlements.csv")
    schema = load_json(PROJECT_ROOT / "config/schemas/transaction_adjustments.json")
    count = config["profiles"][config["active_profile"]]["transaction_adjustments"]
    adjustments = generate_transaction_adjustments(config, transactions, events, settlements)
    validate_transaction_adjustments(adjustments, transactions, events, settlements, schema, count)
    output = root / "json/transaction_adjustments.json"
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8") as file:
        json.dump(adjustments, file, indent=4)
    if load_json(output) != adjustments:
        raise ValueError("JSON round-trip validation failed.")
    print("BankFlow - Transaction Adjustments Generator")
    print("-" * 55)
    print(f"Adjustments generated       : {len(adjustments)}")
    for kind in ("REFUND", "REVERSAL", "CHARGEBACK"):
        print(f"{kind:28}: {sum(a['type'] == kind for a in adjustments)}")
    print("Schema validation           : PASSED")
    print("Uniqueness and references   : PASSED")
    print("Financial and time checks   : PASSED")
    print("JSON round-trip validation  : PASSED")
    print(f"Output: {output}")
    if adjustments:
        print(json.dumps(adjustments[0], indent=4))


if __name__ == "__main__":
    main()
