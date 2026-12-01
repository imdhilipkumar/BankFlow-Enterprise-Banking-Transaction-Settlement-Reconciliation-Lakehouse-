
"""Orchestrate all BankFlow synthetic data generators."""

import csv
import json
import subprocess
import sys

from pathlib import Path
from time import perf_counter


PROJECT_ROOT = Path(__file__).resolve().parents[2]

GENERATOR_DIR = PROJECT_ROOT / "src" / "generators"

CONFIG_PATH = PROJECT_ROOT / "config" / "generator_config.json"


# Execution order based on dataset dependencies.
GENERATORS = [
    "generate_customers.py",
    "generate_accounts.py",
    "generate_payment_providers.py",
    "generate_fee_configurations.py",
    "generate_transactions.py",
    "generate_payment_events.py",
    "generate_settlements.py",
    "generate_transaction_adjustments.py",
]


# Expected output files.
DATASETS = {
    "customers": "sql/customers.csv",
    "accounts": "sql/accounts.csv",
    "payment_providers": "api/payment_providers.json",
    "fee_configurations": "sql/fee_configurations.csv",
    "transactions": "sql/transactions.csv",
    "payment_events": "json/payment_events.json",
    "settlements": "csv/settlements.csv",
    "settlement_batches": "csv/settlement_batches.csv",
    "transaction_adjustments": "json/transaction_adjustments.json",
}


def load_config():

    with CONFIG_PATH.open(
        "r",
        encoding="utf-8",
    ) as file:

        return json.load(file)


def run_generator(script_name):

    script_path = GENERATOR_DIR / script_name

    if not script_path.is_file():

        raise FileNotFoundError(
            f"Generator not found: {script_path}"
        )

    start_time = perf_counter()

    subprocess.run(
        [sys.executable, str(script_path)],
        cwd=PROJECT_ROOT,
        check=True,
    )

    elapsed_time = perf_counter() - start_time

    return elapsed_time


def count_records(file_path):

    if file_path.suffix == ".csv":

        with file_path.open(
            "r",
            newline="",
            encoding="utf-8",
        ) as file:

            return sum(
                1 for _ in csv.DictReader(file)
            )

    if file_path.suffix == ".json":

        with file_path.open(
            "r",
            encoding="utf-8",
        ) as file:

            records = json.load(file)

        if not isinstance(records, list):

            raise ValueError(
                f"Expected a JSON array: {file_path}"
            )

        return len(records)

    raise ValueError(
        f"Unsupported file format: {file_path}"
    )


def validate_generated_files(config):

    output_root = (
        PROJECT_ROOT / config["output_directory"]
    )

    profile = config["profiles"][
        config["active_profile"]
    ]

    dataset_counts = {}

    for dataset, relative_path in DATASETS.items():

        file_path = output_root / relative_path

        if not file_path.is_file():

            raise FileNotFoundError(
                f"Missing dataset: {file_path}"
            )

        record_count = count_records(file_path)

        if record_count <= 0:

            raise ValueError(
                f"Empty dataset: {dataset}"
            )

        if dataset == "settlements":

            if record_count > profile["max_settlements"]:

                raise ValueError(
                    "Settlement count exceeds configured maximum."
                )

        elif dataset != "settlement_batches":

            expected_count = profile[dataset]

            if record_count != expected_count:

                raise ValueError(
                    f"{dataset}: expected {expected_count}, "
                    f"found {record_count}"
                )

        dataset_counts[dataset] = record_count

    return dataset_counts


def main():

    config = load_config()

    active_profile = config["active_profile"]

    # Current settlement tests contain development fixtures.
    if active_profile != "development":

        raise ValueError(
            "The master generator currently supports "
            "the development profile only."
        )

    # Verify all generator scripts before execution.
    for script_name in GENERATORS:

        if not (GENERATOR_DIR / script_name).is_file():

            raise FileNotFoundError(
                f"Missing generator: {script_name}"
            )

    start_time = perf_counter()

    print("\nBankFlow - Master Data Generator")
    print("=" * 65)

    print(f"Profile     : {active_profile}")
    print(f"Random seed : {config['random_seed']}")
    print(f"Generators  : {len(GENERATORS)}")
    print(f"Datasets    : {len(DATASETS)}")

    execution_results = []

    for index, script_name in enumerate(
        GENERATORS,
        start=1,
    ):

        print("\n" + "=" * 65)

        print(
            f"[{index}/{len(GENERATORS)}] "
            f"Running {script_name}",
            flush=True,
        )

        print("=" * 65, flush=True)

        elapsed_time = run_generator(script_name)

        execution_results.append(
            (script_name, elapsed_time)
        )

        print(
            f"\nStatus: PASSED | "
            f"Duration: {elapsed_time:.2f} seconds"
        )

    dataset_counts = validate_generated_files(config)

    print("\nBankFlow - Generator Execution Summary")
    print("=" * 65)

    for script_name, elapsed_time in execution_results:

        print(
            f"{script_name:<40}"
            f" PASSED | {elapsed_time:.2f}s"
        )

    print("\nBankFlow - Dataset Inventory")
    print("=" * 65)

    for dataset, count in dataset_counts.items():

        print(
            f"{dataset:<30}: {count:>10,}"
        )

    total_records = sum(dataset_counts.values())

    total_duration = perf_counter() - start_time

    print("-" * 65)

    print(f"Total datasets     : {len(dataset_counts)}")
    print(f"Total records      : {total_records:,}")
    print(f"Generators passed  : {len(execution_results)}")
    print(f"Total duration     : {total_duration:.2f} seconds")

    print("\nOutput file validation : PASSED")
    print("Master data generation : PASSED")


if __name__ == "__main__":

    try:

        main()

    except (
        subprocess.CalledProcessError,
        FileNotFoundError,
        ValueError,
    ) as error:

        print(
            f"\nMaster data generation : FAILED\n{error}",
            file=sys.stderr,
        )

        sys.exit(1)
