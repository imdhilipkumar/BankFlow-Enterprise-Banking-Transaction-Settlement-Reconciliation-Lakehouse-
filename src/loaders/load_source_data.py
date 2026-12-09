
import csv
import json
import os
from datetime import UTC, datetime
from pathlib import Path

from dotenv import load_dotenv
from jsonschema import Draft202012Validator, FormatChecker
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

# ==================================================
# Project configuration
# ==================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIRECTORY = PROJECT_ROOT / "data" / "generated" / "sql"
SCHEMA_DIRECTORY = PROJECT_ROOT / "config" / "schemas"

load_dotenv(PROJECT_ROOT / ".env")


# ==================================================
# Azure SQL connection
# ==================================================

def create_sql_engine():

    required_variables = [
        "AZURE_SQL_SERVER",
        "AZURE_SQL_DATABASE",
        "AZURE_SQL_USERNAME",
        "AZURE_SQL_PASSWORD",
        "AZURE_SQL_DRIVER",
    ]

    for variable in required_variables:
        if not os.getenv(variable):
            raise ValueError(
                f"Missing environment variable: {variable}"
            )

    connection_url = URL.create(
        drivername="mssql+pyodbc",
        username=os.getenv("AZURE_SQL_USERNAME"),
        password=os.getenv("AZURE_SQL_PASSWORD"),
        host=os.getenv("AZURE_SQL_SERVER"),
        port=1433,
        database=os.getenv("AZURE_SQL_DATABASE"),
        query={
            "driver": os.getenv("AZURE_SQL_DRIVER"),
            "Encrypt": "yes",
            "TrustServerCertificate": "no",
        },
    )

    return create_engine(
        connection_url,
        fast_executemany=True,
        hide_parameters=True,
        pool_pre_ping=True,
    )


# ==================================================
# Dataset configuration
# ==================================================

DATASETS = [
    ("customers", 100),
    ("accounts", 150),
    ("transactions", 1000),
    ("fee_configurations", 32),
]


# ==================================================
# CSV reading and data type conversion
# ==================================================

def read_dataset(dataset_name):

    csv_path = DATA_DIRECTORY / f"{dataset_name}.csv"
    schema_path = SCHEMA_DIRECTORY / f"{dataset_name}.json"

    with schema_path.open(
        "r", encoding="utf-8"
    ) as file:
        schema = json.load(file)

    validator = Draft202012Validator(
        schema,
        format_checker=FormatChecker(),
    )

    properties = schema["properties"]
    records = []

    with csv_path.open(
        "r", encoding="utf-8-sig", newline=""
    ) as file:

        reader = csv.DictReader(file)

        if set(reader.fieldnames or []) != set(properties):
            raise ValueError(
                f"Column mismatch: {dataset_name}"
            )

        for row in reader:

            record = {}

            for column, value in row.items():

                field_type = properties[column].get("type")

                allowed_types = (
                    field_type
                    if isinstance(field_type, list)
                    else [field_type]
                )

                if value == "" and "null" in allowed_types:
                    record[column] = None

                elif "integer" in allowed_types:
                    record[column] = int(value)

                else:
                    record[column] = value

            # Validate against the JSON data contract
            validator.validate(record)

            # Convert UTC timestamps for SQL DATETIME2
            for column, value in record.items():

                if (
                    value is not None
                    and properties[column].get("format")
                    == "date-time"
                ):
                    timestamp = datetime.fromisoformat(
                        value
                    )

                    record[column] = (
                        timestamp
                        .astimezone(UTC)
                        .replace(tzinfo=None)
                    )

            records.append(record)

    return records


# ==================================================
# SQL record count
# ==================================================

def get_record_count(connection, table_name):

    query = text(
        f"SELECT COUNT_BIG(*) FROM [source].[{table_name}]"
    )

    return connection.execute(query).scalar_one()


# ==================================================
# Insert records
# ==================================================

def insert_records(connection, table_name, records):

    if not records:
        raise ValueError(
            f"No records available: {table_name}"
        )

    columns = list(records[0].keys())

    column_names = ", ".join(
        f"[{column}]" for column in columns
    )

    parameters = ", ".join(
        f":{column}" for column in columns
    )

    query = text(
        f"""
        INSERT INTO [source].[{table_name}]
        ({column_names})
        VALUES ({parameters})
        """
    )

    connection.execute(query, records)


# ==================================================
# Main loading process
# ==================================================

def main():

    print("=" * 60)
    print("BankFlow - Azure SQL Source Data Loader")
    print("=" * 60)

    engine = None

    try:

        prepared_datasets = {}

        # Read and validate all CSV files before loading
        for dataset_name, expected_count in DATASETS:

            records = read_dataset(dataset_name)

            if len(records) != expected_count:
                raise ValueError(
                    f"Unexpected record count: {dataset_name}"
                )

            prepared_datasets[dataset_name] = records

            print(
                f"{dataset_name:<25}"
                f"{len(records):>6} | VALIDATED"
            )

        engine = create_sql_engine()

        print("-" * 60)
        print("Starting Azure SQL data loading...")
        print("-" * 60)

        # All four tables are loaded in one transaction
        with engine.begin() as connection:

            database = connection.execute(
                text("SELECT DB_NAME()")
            ).scalar_one()

            if database != os.getenv("AZURE_SQL_DATABASE"):
                raise RuntimeError("Unexpected target database")

            # Prevent accidental duplicate loading
            for table_name, _ in DATASETS:

                existing_count = get_record_count(
                    connection, table_name
                )

                if existing_count != 0:
                    raise RuntimeError(
                        f"Table source.{table_name} "
                        f"already contains {existing_count} records. "
                        "Initial load stopped."
                    )

            total_loaded = 0

            # Insert in foreign key dependency order
            for table_name, expected_count in DATASETS:

                records = prepared_datasets[table_name]

                insert_records(
                    connection,
                    table_name,
                    records,
                )

                actual_count = get_record_count(
                    connection,
                    table_name,
                )

                if actual_count != expected_count:
                    raise RuntimeError(
                        f"Record count mismatch: {table_name}"
                    )

                total_loaded += actual_count

                print(
                    f"{table_name:<25}"
                    f"{actual_count:>6} | VERIFIED"
                )

        # Transaction committed successfully
        print("-" * 60)
        print(f"Total records loaded : {total_loaded}")
        print("Transaction status   : COMMITTED")
        print("Data loading status  : SUCCESS")
        print("=" * 60)

    # CLI boundary: report failures and exit with a non-zero status.
    except Exception as error:  # noqa: BLE001

        print("-" * 60)
        print("Data loading status : FAILED")
        print(f"Error type          : {type(error).__name__}")

        original_error = getattr(error, "orig", error)
        message = str(original_error)

        password = os.getenv("AZURE_SQL_PASSWORD")

        if password:
            message = message.replace(
                password, "[REDACTED]"
            )

        print(f"Error details       : {message}")
        print("Uncommitted database changes are rolled back.")
        print("=" * 60)

        raise SystemExit(1) from None

    finally:

        if engine is not None:
            engine.dispose()


if __name__ == "__main__":
    main()
