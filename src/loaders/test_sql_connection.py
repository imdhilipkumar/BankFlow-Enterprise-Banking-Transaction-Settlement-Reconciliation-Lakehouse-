import os
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

# Project root directory
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Load environment variables
load_dotenv(PROJECT_ROOT / ".env")

# Required Azure SQL configuration
required_variables = [
    "AZURE_SQL_SERVER",
    "AZURE_SQL_DATABASE",
    "AZURE_SQL_USERNAME",
    "AZURE_SQL_PASSWORD",
    "AZURE_SQL_DRIVER",
]

for variable in required_variables:
    if not os.getenv(variable):
        raise ValueError(f"Missing environment variable: {variable}")

# Build secure connection URL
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
        "Connection Timeout": "30",
    },
)

# Create SQLAlchemy engine
engine = create_engine(connection_url)


def test_connection():
    print("=" * 50)
    print("BankFlow - Azure SQL Connection Test")
    print("=" * 50)

    try:
        with engine.connect() as connection:
            database = connection.execute(
                text("SELECT DB_NAME()")
            ).scalar_one()

            if database != os.getenv("AZURE_SQL_DATABASE"):
                raise RuntimeError("Unexpected database connected")

            print(f"Connected database : {database}")
            print(f"ODBC driver        : {os.getenv('AZURE_SQL_DRIVER')}")
            print("Connection status  : SUCCESS")

    # CLI boundary: report failures and exit with a non-zero status.
    except Exception as error:  # noqa: BLE001
        print("Connection status  : FAILED")
        print(f"Error type         : {type(error).__name__}")

        # Retrieve the underlying database error
        original_error = getattr(error, "orig", None)

        if original_error is not None:
            error_message = str(original_error)

            # Prevent accidental password exposure
            password = os.getenv("AZURE_SQL_PASSWORD")

            if password:
                error_message = error_message.replace(
                    password, "[REDACTED]"
                )

            print(f"ODBC error         : {error_message}")

        print("=" * 50)
        raise SystemExit(1) from None

    finally:
        engine.dispose()

    print("=" * 50)


if __name__ == "__main__":
    test_connection()