
"""Generate historical payment provider fee configurations for BankFlow."""

import csv
import itertools
import json
from collections import defaultdict
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def generate_fee_configurations(config, providers):

    profile = config["profiles"][config["active_profile"]]

    fee_rules = {
        "UPI": {
            "fee_type": "PERCENTAGE",
            "versions": [(50, 0), (75, 0)],
        },
        "CARD": {
            "fee_type": "PERCENTAGE",
            "versions": [(150, 0), (200, 0)],
        },
        "NET_BANKING": {
            "fee_type": "FIXED",
            "versions": [(0, 500), (0, 700)],
        },
        "WALLET": {
            "fee_type": "COMBINED",
            "versions": [(100, 200), (125, 300)],
        },
    }

    periods = [
        ("2026-01-01T00:00:00Z", "2026-07-01T00:00:00Z"),
        ("2026-07-01T00:00:00Z", None),
    ]

    fee_configurations = []
    fee_id = 1

    for provider_index, provider in enumerate(providers):

        for channel, rule in fee_rules.items():

            for version_index, version in enumerate(rule["versions"]):

                rate_bps, fixed_fee_minor = version

                # Introduce small variations across providers.
                if rule["fee_type"] in ("PERCENTAGE", "COMBINED"):
                    rate_bps += provider_index * 10

                if rule["fee_type"] in ("FIXED", "COMBINED"):
                    fixed_fee_minor += provider_index * 100

                effective_from, effective_to = periods[version_index]

                fee_config = {
                    "fee_config_id": f"FEE{fee_id:05d}",
                    "provider_id": provider["provider_id"],
                    "channel": channel,
                    "currency": config["currency"],
                    "fee_type": rule["fee_type"],
                    "rate_bps": rate_bps,
                    "fixed_fee_minor": fixed_fee_minor,
                    "min_fee_minor": None,
                    "max_fee_minor": 50000 if channel == "CARD" else None,
                    "effective_from": effective_from,
                    "effective_to": effective_to,
                }

                fee_configurations.append(fee_config)
                fee_id += 1

    if len(fee_configurations) != profile["fee_configurations"]:
        raise ValueError("Fee configuration count does not match profile.")

    return fee_configurations


def validate_fee_configurations(fee_configurations, providers, schema):

    validator = Draft202012Validator(
        schema,
        format_checker=FormatChecker(),
    )

    provider_ids = {provider["provider_id"] for provider in providers}
    fee_ids = set()
    historical_groups = defaultdict(list)

    for fee in fee_configurations:

        # Validate the JSON Schema.
        validator.validate(fee)

        # Validate primary key uniqueness.
        if fee["fee_config_id"] in fee_ids:
            raise ValueError("Duplicate fee configuration ID.")

        fee_ids.add(fee["fee_config_id"])

        # Validate provider reference.
        if fee["provider_id"] not in provider_ids:
            raise ValueError("Invalid provider ID.")

        # Validate fee calculation rules.
        if fee["fee_type"] == "PERCENTAGE" and fee["fixed_fee_minor"] != 0:
            raise ValueError("Percentage fee cannot have a fixed charge.")

        if fee["fee_type"] == "FIXED" and fee["rate_bps"] != 0:
            raise ValueError("Fixed fee cannot have a percentage rate.")

        # Validate minimum and maximum fee limits.
        minimum = fee["min_fee_minor"]
        maximum = fee["max_fee_minor"]

        if minimum is not None and maximum is not None and minimum > maximum:
            raise ValueError("Minimum fee exceeds maximum fee.")

        # Validate individual effective periods.
        if (
            fee["effective_to"] is not None
            and fee["effective_to"] <= fee["effective_from"]
        ):
            raise ValueError("Invalid historical effective period.")

        # Group historical versions by business key.
        key = (
            fee["provider_id"],
            fee["channel"],
            fee["currency"],
        )

        historical_groups[key].append(fee)

    # Validate historical continuity.
    for key, versions in historical_groups.items():

        versions.sort(key=lambda row: row["effective_from"])

        if len(versions) != 2:
            raise ValueError(f"Expected two historical versions: {key}")

        for previous, current in itertools.pairwise(versions):

            if previous["effective_to"] != current["effective_from"]:
                raise ValueError(f"Historical gap or overlap: {key}")

        if versions[-1]["effective_to"] is not None:
            raise ValueError(f"Latest fee rule must be open-ended: {key}")

    return len(historical_groups)


def main():

    config_path = PROJECT_ROOT / "config" / "generator_config.json"

    with config_path.open("r", encoding="utf-8") as file:
        config = json.load(file)

    provider_path = (
        PROJECT_ROOT
        / config["output_directory"]
        / "api"
        / "payment_providers.json"
    )

    with provider_path.open("r", encoding="utf-8") as file:
        providers = json.load(file)

    schema_path = (
        PROJECT_ROOT
        / "config"
        / "schemas"
        / "fee_configurations.json"
    )

    with schema_path.open("r", encoding="utf-8") as file:
        schema = json.load(file)

    fee_configurations = generate_fee_configurations(config, providers)

    group_count = validate_fee_configurations(
        fee_configurations,
        providers,
        schema,
    )

    output_dir = PROJECT_ROOT / config["output_directory"] / "sql"
    output_dir.mkdir(parents=True, exist_ok=True)

    output_file = output_dir / "fee_configurations.csv"

    with output_file.open("w", newline="", encoding="utf-8") as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(fee_configurations[0].keys()),
        )

        writer.writeheader()
        writer.writerows(fee_configurations)

    print("\nBankFlow - Historical Fee Configuration Generation")
    print("-" * 55)
    print(f"Active profile         : {config['active_profile']}")
    print(f"Payment providers      : {len(providers)}")
    print(f"Fee configurations     : {len(fee_configurations)}")
    print(f"Historical rule groups : {group_count}")
    print("Schema validation      : PASSED")
    print("Primary key uniqueness : PASSED")
    print("Provider references    : PASSED")
    print("Fee calculation rules  : PASSED")
    print("Historical periods     : PASSED")
    print(f"Output file            : {output_file}")


if __name__ == "__main__":
    main()
