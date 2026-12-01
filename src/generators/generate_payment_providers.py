
"""Generate payment provider master data for BankFlow."""

import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def generate_payment_providers(config):
    """Generate predefined payment provider configurations."""

    profile = config["profiles"][config["active_profile"]]

    providers = [
        {
            "provider_id": "PRV001",
            "provider_name": "NovaPay",
            "provider_type": "PAYMENT_GATEWAY",
            "settlement_cycle": "T+1",
            "cutoff_time": "18:00:00",
        },
        {
            "provider_id": "PRV002",
            "provider_name": "SwiftPay",
            "provider_type": "PAYMENT_AGGREGATOR",
            "settlement_cycle": "T+2",
            "cutoff_time": "17:00:00",
        },
        {
            "provider_id": "PRV003",
            "provider_name": "BharatPay Connect",
            "provider_type": "BANK",
            "settlement_cycle": "T+1",
            "cutoff_time": "20:00:00",
        },
        {
            "provider_id": "PRV004",
            "provider_name": "PrimePay",
            "provider_type": "WALLET_PROVIDER",
            "settlement_cycle": "T+2",
            "cutoff_time": "16:00:00",
        },
    ]

    # Add common business configurations
    for provider in providers:
        provider["timezone"] = config["business_timezone"]
        provider["currency"] = config["currency"]
        provider["status"] = "ACTIVE"

    # Verify configured provider count
    if len(providers) != profile["payment_providers"]:
        raise ValueError(
            "Provider count does not match configuration."
        )

    return providers


def main():

    # Load generator configuration
    config_path = (
        PROJECT_ROOT / "config" / "generator_config.json"
    )

    with config_path.open("r", encoding="utf-8") as file:
        config = json.load(file)

    providers = generate_payment_providers(config)

    # Load provider data contract
    schema_path = (
        PROJECT_ROOT
        / "config"
        / "schemas"
        / "payment_providers.json"
    )

    with schema_path.open("r", encoding="utf-8") as file:
        schema = json.load(file)

    validator = Draft202012Validator(
        schema,
        format_checker=FormatChecker(),
    )

    # Validate records and provider ID uniqueness
    provider_ids = set()

    for provider in providers:
        validator.validate(provider)

        if provider["provider_id"] in provider_ids:
            raise ValueError("Duplicate provider ID.")

        provider_ids.add(provider["provider_id"])

    # Create simulated API response directory
    output_dir = (
        PROJECT_ROOT / config["output_directory"] / "api"
    )

    output_dir.mkdir(parents=True, exist_ok=True)

    output_file = output_dir / "payment_providers.json"

    # Export provider records as JSON
    with output_file.open("w", encoding="utf-8") as file:
        json.dump(
            providers,
            file,
            indent=4,
            ensure_ascii=False,
        )

    print("\nBankFlow - Payment Provider Data Generation")
    print("-" * 50)
    print(f"Active profile : {config['active_profile']}")
    print(f"Providers      : {len(providers)}")
    print("Schema validation      : PASSED")
    print("Provider ID uniqueness : PASSED")
    print(f"Output file    : {output_file}")


if __name__ == "__main__":
    main()
