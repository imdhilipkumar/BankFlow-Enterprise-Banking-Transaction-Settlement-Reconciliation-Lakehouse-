"""Generate synthetic settlements and settlement batches for BankFlow."""

import csv
import json

from collections import defaultdict
from datetime import datetime, timedelta, time, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from zoneinfo import ZoneInfo

from jsonschema import Draft202012Validator, FormatChecker


PROJECT_ROOT = Path(__file__).resolve().parents[2]


# -------------------------------------------------------
# Utility functions
# -------------------------------------------------------

def parse_timestamp(value):
    return datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )


def format_timestamp(value):
    return value.isoformat(
        timespec="seconds"
    ).replace("+00:00", "Z")


def load_csv(file_path):

    with file_path.open(
        "r",
        newline="",
        encoding="utf-8",
    ) as file:

        return list(csv.DictReader(file))


def load_json(file_path):

    with file_path.open(
        "r",
        encoding="utf-8",
    ) as file:

        return json.load(file)


# -------------------------------------------------------
# Historical fee lookup
# -------------------------------------------------------

def build_fee_lookup(fee_configurations):

    fee_lookup = defaultdict(list)

    for rule in fee_configurations:

        key = (
            rule["provider_id"],
            rule["channel"],
            rule["currency"],
        )

        fee_lookup[key].append(rule)

    return fee_lookup


def find_applicable_fee(
    transaction,
    success_time,
    fee_lookup,
):

    key = (
        transaction["provider_id"],
        transaction["payment_channel"],
        transaction["currency"],
    )

    applicable_rules = []

    for rule in fee_lookup.get(key, []):

        effective_from = parse_timestamp(
            rule["effective_from"]
        )

        effective_to = (
            parse_timestamp(rule["effective_to"])
            if rule["effective_to"]
            else None
        )

        if (
            effective_from <= success_time
            and (
                effective_to is None
                or success_time < effective_to
            )
        ):

            applicable_rules.append(rule)

    if len(applicable_rules) != 1:

        raise ValueError(
            f"Expected exactly one applicable fee rule for "
            f"{transaction['transaction_id']}, "
            f"found {len(applicable_rules)}."
        )

    return applicable_rules[0]


# -------------------------------------------------------
# Financial calculations
# -------------------------------------------------------

def calculate_fee(gross_minor, fee_rule):

    gross_minor = int(gross_minor)

    if gross_minor <= 0:
        raise ValueError("Gross amount must be positive.")

    rate_bps = int(fee_rule["rate_bps"])
    fixed_fee_minor = int(fee_rule["fixed_fee_minor"])

    fee_type = fee_rule["fee_type"]

    percentage_fee = (
        Decimal(gross_minor)
        * Decimal(rate_bps)
        / Decimal(10000)
    )

    if fee_type == "PERCENTAGE":

        fee = percentage_fee

    elif fee_type == "FIXED":

        fee = Decimal(fixed_fee_minor)

    elif fee_type == "COMBINED":

        fee = (
            percentage_fee
            + Decimal(fixed_fee_minor)
        )

    else:

        raise ValueError(
            f"Unsupported fee type: {fee_type}"
        )

    # Apply minimum fee when configured.
    if fee_rule["min_fee_minor"] not in ("", None):

        fee = max(
            fee,
            Decimal(fee_rule["min_fee_minor"]),
        )

    # Apply maximum fee when configured.
    if fee_rule["max_fee_minor"] not in ("", None):

        fee = min(
            fee,
            Decimal(fee_rule["max_fee_minor"]),
        )

    # Round to the nearest paise.
    fee_minor = int(
        fee.quantize(
            Decimal("1"),
            rounding=ROUND_HALF_UP,
        )
    )

    if not 0 <= fee_minor <= gross_minor:

        raise ValueError(
            "Calculated fee is outside the valid range."
        )

    return fee_minor


def calculate_net_settlement(gross_minor, fee_minor):

    gross_minor = int(gross_minor)
    fee_minor = int(fee_minor)

    if not 0 <= fee_minor <= gross_minor:

        raise ValueError(
            "Invalid gross amount or processing fee."
        )

    return gross_minor - fee_minor


# -------------------------------------------------------
# Settlement deadline calculation
# -------------------------------------------------------

def calculate_settlement_deadline(success_time, provider):

    business_timezone = ZoneInfo(
        provider["timezone"]
    )

    # Convert UTC payment time into business timezone.
    local_success_time = success_time.astimezone(
        business_timezone
    )

    # Convert cutoff string into a Python time object.
    cutoff_time = time.fromisoformat(
        provider["cutoff_time"]
    )

    # Extract settlement cycle days.
    cycle_days = int(
        provider["settlement_cycle"].split("+")[1]
    )

    # Determine the base settlement date.
    base_date = local_success_time.date()

    # Payments after cutoff move to the next day.
    if local_success_time.time() > cutoff_time:

        base_date += timedelta(days=1)

    # Apply the provider settlement cycle.
    settlement_date = (
        base_date + timedelta(days=cycle_days)
    )

    # Combine settlement date and cutoff time.
    deadline_local = datetime.combine(
        settlement_date,
        cutoff_time,
        tzinfo=business_timezone,
    )

    # Convert the final deadline back to UTC.
    deadline_utc = deadline_local.astimezone(
        timezone.utc
    )

    return deadline_utc


# -------------------------------------------------------
# Financial calculation test
# -------------------------------------------------------

def test_financial_calculations():

    config = load_json(
        PROJECT_ROOT / "config" / "generator_config.json"
    )

    output_root = (
        PROJECT_ROOT / config["output_directory"]
    )

    transactions = load_csv(
        output_root / "sql" / "transactions.csv"
    )

    payment_events = load_json(
        output_root / "json" / "payment_events.json"
    )

    fee_configurations = load_csv(
        output_root / "sql" / "fee_configurations.csv"
    )

    fee_lookup = build_fee_lookup(
        fee_configurations
    )

    transaction = transactions[0]

    success_event = next(
        event
        for event in payment_events
        if event["transaction_id"]
        == transaction["transaction_id"]
        and event["event_type"] == "SUCCESS"
    )

    success_time = parse_timestamp(
        success_event["event_time"]
    )

    fee_rule = find_applicable_fee(
        transaction,
        success_time,
        fee_lookup,
    )

    gross_minor = int(transaction["amount_minor"])

    fee_minor = calculate_fee(
        gross_minor,
        fee_rule,
    )

    net_minor = calculate_net_settlement(
        gross_minor,
        fee_minor,
    )

    print("\nBankFlow - Financial Calculation Test")
    print("-" * 55)

    print(f"Transaction ID     : {transaction['transaction_id']}")
    print(f"Provider ID        : {transaction['provider_id']}")
    print(f"Payment channel    : {transaction['payment_channel']}")
    print(f"Success time       : {success_event['event_time']}")
    print(f"Fee configuration  : {fee_rule['fee_config_id']}")
    print(f"Fee type           : {fee_rule['fee_type']}")
    print(f"Rate BPS           : {fee_rule['rate_bps']}")

    print("\nFinancial Amounts (Paise)")
    print("-" * 35)

    print(f"Gross amount       : {gross_minor}")
    print(f"Processing fee     : {fee_minor}")
    print(f"Net settlement     : {net_minor}")

    print("\nFinancial Amounts (INR)")
    print("-" * 35)

    print(f"Gross amount       : INR {Decimal(gross_minor) / 100:,.2f}")
    print(f"Processing fee     : INR {Decimal(fee_minor) / 100:,.2f}")
    print(f"Net settlement     : INR {Decimal(net_minor) / 100:,.2f}")

    # Verify the known development fixture.
    assert transaction["transaction_id"] == "TXN00000001"
    assert fee_rule["fee_config_id"] == "FEE00018"
    assert gross_minor == 9159732
    assert fee_minor == 87017
    assert net_minor == 9072715
    assert gross_minor == fee_minor + net_minor

    print("\nHistorical fee lookup : PASSED")
    print("Financial calculation : PASSED")


# -------------------------------------------------------
# Settlement deadline test
# -------------------------------------------------------

def test_settlement_deadline():

    config = load_json(
        PROJECT_ROOT / "config" / "generator_config.json"
    )

    output_root = (
        PROJECT_ROOT / config["output_directory"]
    )

    providers = load_json(
        output_root / "api" / "payment_providers.json"
    )

    provider = next(
        provider
        for provider in providers
        if provider["provider_id"] == "PRV003"
    )

    success_time = parse_timestamp(
        "2026-10-14T00:25:09Z"
    )

    deadline = calculate_settlement_deadline(
        success_time,
        provider,
    )

    business_timezone = ZoneInfo(
        provider["timezone"]
    )

    print("\nBankFlow - Settlement Deadline Test")
    print("-" * 55)

    print(f"Provider          : {provider['provider_name']}")
    print(f"Settlement cycle  : {provider['settlement_cycle']}")
    print(f"Cutoff time       : {provider['cutoff_time']}")
    print(f"Success time UTC  : {format_timestamp(success_time)}")

    print(
        f"Success time IST  : "
        f"{success_time.astimezone(business_timezone)}"
    )

    print(
        f"Deadline IST      : "
        f"{deadline.astimezone(business_timezone)}"
    )

    print(f"Deadline UTC      : {format_timestamp(deadline)}")

    assert format_timestamp(deadline) == (
        "2026-10-15T14:30:00Z"
    )

    print("\nSettlement deadline calculation : PASSED")



# -------------------------------------------------------
# Individual settlement generation
# -------------------------------------------------------

def generate_settlements(
    config,
    transactions,
    payment_events,
    providers,
    fee_configurations,
):

    profile = config["profiles"][
        config["active_profile"]
    ]

    # Build provider lookup.
    provider_lookup = {
        provider["provider_id"]: provider
        for provider in providers
    }

    # Build historical fee lookup.
    fee_lookup = build_fee_lookup(
        fee_configurations
    )

    # Identify successful payment events.
    successful_events = {}

    for event in payment_events:

        if event["event_type"] == "SUCCESS":

            transaction_id = event["transaction_id"]

            if transaction_id in successful_events:

                raise ValueError(
                    f"Multiple successful events for "
                    f"{transaction_id}"
                )

            successful_events[transaction_id] = event

    settlements = []

    # Generate settlements for successful transactions.
    for transaction in transactions:

        transaction_id = transaction["transaction_id"]

        # Skip unsuccessful transactions.
        if transaction_id not in successful_events:
            continue

        success_event = successful_events[
            transaction_id
        ]

        success_time = parse_timestamp(
            success_event["event_time"]
        )

        provider_id = transaction["provider_id"]

        provider = provider_lookup[provider_id]

        # Find the applicable historical fee.
        fee_rule = find_applicable_fee(
            transaction,
            success_time,
            fee_lookup,
        )

        # Calculate financial amounts.
        gross_minor = int(
            transaction["amount_minor"]
        )

        fee_minor = calculate_fee(
            gross_minor,
            fee_rule,
        )

        net_minor = calculate_net_settlement(
            gross_minor,
            fee_minor,
        )

        # Calculate expected settlement deadline.
        deadline = calculate_settlement_deadline(
            success_time,
            provider,
        )

        # Baseline assumption:
        # Actual settlement occurs at the deadline.
        settled_at = deadline

        business_timezone = ZoneInfo(
            provider["timezone"]
        )

        settlement_date = (
            settled_at
            .astimezone(business_timezone)
            .date()
            .isoformat()
        )

        # Generate deterministic settlement ID.
        settlement_id = (
            f"STL{len(settlements) + 1:010d}"
        )

        # Group by provider, settlement date and currency.
        batch_date = settlement_date.replace("-", "")

        batch_id = (
            f"BATCH-{provider_id}-"
            f"{batch_date}-"
            f"{transaction['currency']}"
        )

        source_file_id = (
            f"settlements_{provider_id}_"
            f"{batch_date}_"
            f"{transaction['currency']}.csv"
        )

        settlement = {
            "provider_id": provider_id,
            "settlement_id": settlement_id,
            "batch_id": batch_id,
            "transaction_id": transaction_id,
            "provider_payment_ref": transaction[
                "provider_payment_ref"
            ],
            "gross_minor": gross_minor,
            "fee_minor": fee_minor,
            "net_minor": net_minor,
            "currency": transaction["currency"],
            "settlement_date": settlement_date,
            "settled_at": format_timestamp(
                settled_at
            ),
            "status": "CONFIRMED",
            "source_file_id": source_file_id,
        }

        settlements.append(settlement)

    if len(settlements) > profile["max_settlements"]:

        raise ValueError(
            "Generated settlements exceed "
            "the configured maximum."
        )

    if len(settlements) != len(successful_events):

        raise ValueError(
            "Successful payment and settlement "
            "counts do not match."
        )

    return settlements



# -------------------------------------------------------
# Individual settlement generation test
# -------------------------------------------------------

def test_settlement_generation():

    config = load_json(
        PROJECT_ROOT / "config" / "generator_config.json"
    )

    output_root = PROJECT_ROOT / config["output_directory"]

    transactions = load_csv(
        output_root / "sql" / "transactions.csv"
    )

    payment_events = load_json(
        output_root / "json" / "payment_events.json"
    )

    providers = load_json(
        output_root / "api" / "payment_providers.json"
    )

    fee_configurations = load_csv(
        output_root / "sql" / "fee_configurations.csv"
    )

    settlements = generate_settlements(
        config,
        transactions,
        payment_events,
        providers,
        fee_configurations,
    )

    schema = load_json(
        PROJECT_ROOT / "config" / "schemas" / "settlements.json"
    )

    validator = Draft202012Validator(
        schema,
        format_checker=FormatChecker(),
    )

    for settlement in settlements:
        validator.validate(settlement)

    batch_ids = {
        settlement["batch_id"]
        for settlement in settlements
    }

    print("\nBankFlow - Settlement Generation Test")
    print("-" * 55)
    print(f"Transactions       : {len(transactions)}")
    print(f"Settlements        : {len(settlements)}")
    print(f"Unique batch IDs   : {len(batch_ids)}")
    print("Schema validation  : PASSED")

    assert len(settlements) == 896

    print("Settlement count   : PASSED")
    print("\nFirst Settlement Record")
    print("-" * 35)
    print(json.dumps(settlements[0], indent=4))



# -------------------------------------------------------
# Settlement batch generation
# -------------------------------------------------------

def generate_settlement_batches(settlements):

    batch_groups = defaultdict(list)

    # Group individual settlements.
    for settlement in settlements:

        key = (
            settlement["provider_id"],
            settlement["batch_id"],
            settlement["currency"],
            settlement["settlement_date"],
        )

        batch_groups[key].append(settlement)

    settlement_batches = []

    # Generate one batch record for each group.
    for key, records in sorted(batch_groups.items()):

        (
            provider_id,
            batch_id,
            currency,
            settlement_date,
        ) = key

        declared_count = len(records)

        declared_gross_minor = sum(
            record["gross_minor"]
            for record in records
        )

        declared_fee_minor = sum(
            record["fee_minor"]
            for record in records
        )

        declared_net_minor = sum(
            record["net_minor"]
            for record in records
        )

        # Find the latest settlement timestamp.
        latest_settlement_time = max(
            parse_timestamp(record["settled_at"])
            for record in records
        )

        # Simulate receiving the batch report
        # 15 minutes after the latest settlement.
        received_at = (
            latest_settlement_time
            + timedelta(minutes=15)
        )

        source_file_ids = {
            record["source_file_id"]
            for record in records
        }

        if len(source_file_ids) != 1:

            raise ValueError(
                f"Inconsistent source files for {batch_id}"
            )

        batch = {
            "provider_id": provider_id,
            "batch_id": batch_id,
            "currency": currency,
            "settlement_date": settlement_date,
            "declared_count": declared_count,
            "declared_gross_minor": declared_gross_minor,
            "declared_fee_minor": declared_fee_minor,
            "declared_net_minor": declared_net_minor,
            "received_at": format_timestamp(received_at),
            "source_file_id": records[0]["source_file_id"],
            "status": "COMPLETED",
        }

        settlement_batches.append(batch)

    return settlement_batches


# -------------------------------------------------------
# Settlement batch generation test
# -------------------------------------------------------

def test_settlement_batch_generation():

    config = load_json(
        PROJECT_ROOT / "config" / "generator_config.json"
    )
    output_root = PROJECT_ROOT / config["output_directory"]

    transactions = load_csv(output_root / "sql" / "transactions.csv")
    payment_events = load_json(output_root / "json" / "payment_events.json")
    providers = load_json(output_root / "api" / "payment_providers.json")
    fee_configurations = load_csv(output_root / "sql" / "fee_configurations.csv")

    settlements = generate_settlements(
        config, transactions, payment_events, providers, fee_configurations
    )
    settlement_batches = generate_settlement_batches(settlements)

    schema = load_json(
        PROJECT_ROOT / "config" / "schemas" / "settlement_batches.json"
    )
    validator = Draft202012Validator(schema, format_checker=FormatChecker())

    for batch in settlement_batches:
        validator.validate(batch)
        assert batch["declared_gross_minor"] == (
            batch["declared_fee_minor"] + batch["declared_net_minor"]
        )

    total_declared_count = sum(
        batch["declared_count"] for batch in settlement_batches
    )
    unique_batch_keys = {
        (record["provider_id"], record["batch_id"])
        for record in settlements
    }
    assert len(settlement_batches) == len(unique_batch_keys)
    assert total_declared_count == len(settlements)

    for field in ("gross_minor", "fee_minor", "net_minor"):
        settlement_total = sum(record[field] for record in settlements)
        batch_total = sum(batch[f"declared_{field}"] for batch in settlement_batches)
        assert settlement_total == batch_total

    print("\nBankFlow - Settlement Batch Generation Test")
    print("-" * 55)
    print(f"Settlements          : {len(settlements)}")
    print(f"Settlement batches   : {len(settlement_batches)}")
    print(f"Total declared count : {total_declared_count}")
    print("Schema validation    : PASSED")
    print("Batch count          : PASSED")
    print("Financial totals     : PASSED")
    print("\nFirst Settlement Batch")
    print("-" * 35)
    print(json.dumps(settlement_batches[0], indent=4))


# -------------------------------------------------------
# Main execution
# -------------------------------------------------------

def validate_settlement_integrity(config, transactions, payment_events,
                                  providers, fee_configurations,
                                  settlements, batches):
    """Validate clean baseline records before introducing exceptions."""
    def require(condition, message):
        if not condition:
            raise ValueError(message)

    def unique_index(records, fields):
        index = {}
        for record in records:
            key = tuple(record[field] for field in fields)
            require(key not in index, f"Duplicate key {fields}: {key}")
            index[key] = record
        return index

    txn_index = unique_index(transactions, ("transaction_id",))
    provider_index = unique_index(providers, ("provider_id",))
    successes = unique_index(
        [e for e in payment_events if e["event_type"] == "SUCCESS"],
        ("transaction_id",),
    )
    unique_index(settlements, ("provider_id", "settlement_id"))
    settled_txns = unique_index(settlements, ("transaction_id",))
    batch_index = unique_index(batches, ("provider_id", "batch_id"))
    require(set(settled_txns) == set(successes), "Success coverage mismatch")
    fee_lookup = build_fee_lookup(fee_configurations)
    groups = defaultdict(list)
    for row in settlements:
        key = (row["transaction_id"],)
        require(key in txn_index, f"Unknown transaction: {key}")
        txn = txn_index[key]
        provider_key = (row["provider_id"],)
        require(provider_key in provider_index, f"Unknown provider: {provider_key}")
        provider = provider_index[provider_key]
        require(row["provider_id"] == txn["provider_id"] and
                row["provider_payment_ref"] == txn["provider_payment_ref"] and
                row["currency"] == txn["currency"] == provider["currency"] == config["currency"],
                f"Payment reference mismatch: {key}")
        success = parse_timestamp(successes[key]["event_time"])
        require(success >= parse_timestamp(txn["initiated_at"]), f"Invalid success time: {key}")
        rule = find_applicable_fee(txn, success, fee_lookup)
        gross = int(txn["amount_minor"])
        fee = calculate_fee(gross, rule)
        require(row["gross_minor"] == gross and row["fee_minor"] == fee and
                row["net_minor"] == gross - fee, f"Financial mismatch: {key}")
        settled = parse_timestamp(row["settled_at"])
        require(row["status"] == "CONFIRMED" and
                settled == calculate_settlement_deadline(success, provider),
                f"Baseline deadline mismatch: {key}")
        require(row["settlement_date"] == settled.astimezone(
            ZoneInfo(provider["timezone"])).date().isoformat(), f"Date mismatch: {key}")
        batch_key = (row["provider_id"], row["batch_id"])
        require(batch_key in batch_index, f"Missing batch: {batch_key}")
        groups[batch_key].append(row)
    require(set(groups) == set(batch_index), "Empty or missing batch")
    for key, batch in batch_index.items():
        records = groups[key]
        require(batch["status"] == "COMPLETED", f"Invalid batch status: {key}")
        for row in records:
            require(all(row[f] == batch[f] for f in
                        ("currency", "settlement_date", "source_file_id")),
                    f"Batch metadata mismatch: {key}")
        require(batch["declared_count"] == len(records), f"Batch count mismatch: {key}")
        for field in ("gross_minor", "fee_minor", "net_minor"):
            require(batch[f"declared_{field}"] == sum(r[field] for r in records),
                    f"Batch {field} mismatch: {key}")
        latest = max(parse_timestamp(r["settled_at"]) for r in records)
        require(parse_timestamp(batch["received_at"]) == latest + timedelta(minutes=15),
                f"Batch reporting time mismatch: {key}")
    for dataset, records in (("settlements", settlements), ("settlement_batches", batches)):
        schema = load_json(PROJECT_ROOT / "config" / "schemas" / f"{dataset}.json")
        validator = Draft202012Validator(schema, format_checker=FormatChecker())
        for record in records:
            validator.validate(record)
    print("\nBankFlow - Comprehensive Integrity Validation")
    print("-" * 55)
    print(f"Unique settlements     : {len(settlements)}")
    print(f"Unique batches         : {len(batches)}")
    print(f"Successful coverage    : {len(settled_txns)}/{len(successes)}")
    print("Primary and foreign keys : PASSED")
    print("Payment references       : PASSED")
    print("Historical fees and net   : PASSED")
    print("Baseline deadlines       : PASSED")
    print("Individual batch totals  : PASSED")
    print("Schema validation        : PASSED")


def test_comprehensive_validation():
    config = load_json(PROJECT_ROOT / "config" / "generator_config.json")
    root = PROJECT_ROOT / config["output_directory"]
    transactions = load_csv(root / "sql" / "transactions.csv")
    events = load_json(root / "json" / "payment_events.json")
    providers = load_json(root / "api" / "payment_providers.json")
    fees = load_csv(root / "sql" / "fee_configurations.csv")
    settlements = generate_settlements(config, transactions, events, providers, fees)
    batches = generate_settlement_batches(settlements)
    validate_settlement_integrity(config, transactions, events, providers, fees,
                                  settlements, batches)


def export_settlement_csvs():
    config = load_json(PROJECT_ROOT / "config" / "generator_config.json")
    root = PROJECT_ROOT / config["output_directory"]
    transactions = load_csv(root / "sql" / "transactions.csv")
    events = load_json(root / "json" / "payment_events.json")
    providers = load_json(root / "api" / "payment_providers.json")
    fees = load_csv(root / "sql" / "fee_configurations.csv")
    settlements = generate_settlements(config, transactions, events, providers, fees)
    batches = generate_settlement_batches(settlements)
    validate_settlement_integrity(config, transactions, events, providers, fees,
                                  settlements, batches)
    output_dir = root / "csv"
    output_dir.mkdir(parents=True, exist_ok=True)
    print("\nBankFlow - CSV Export")
    print("-" * 55)
    for dataset, records in (("settlements", settlements),
                             ("settlement_batches", batches)):
        schema = load_json(PROJECT_ROOT / "config" / "schemas" / f"{dataset}.json")
        fields = list(schema["properties"])
        path = output_dir / f"{dataset}.csv"
        temporary = path.with_suffix(".csv.tmp")
        with temporary.open("w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=fields)
            writer.writeheader()
            writer.writerows(records)
        expected = [{key: "" if value is None else str(value)
                     for key, value in record.items()} for record in records]
        if load_csv(temporary) != expected:
            raise ValueError(f"CSV round-trip mismatch: {dataset}")
        temporary.replace(path)
        print(f"{path.name}: {len(records)} records, {len(fields)} columns")
    print("CSV round-trip validation : PASSED")
    print("CSV export                : PASSED")


if __name__ == "__main__":

    test_financial_calculations()

    test_settlement_deadline()

    test_settlement_generation()

    test_settlement_batch_generation()

    test_comprehensive_validation()

    export_settlement_csvs()
