"""BankFlow INCREMENTAL_001. Preview by default. Use --apply to commit."""

import argparse
import csv
import json
import os
from collections import Counter
from datetime import UTC, datetime

from jsonschema import Draft202012Validator, FormatChecker
from load_source_data import PROJECT_ROOT, create_sql_engine
from sqlalchemy import text

ROOT = PROJECT_ROOT / "data/generated/incremental/INCREMENTAL_001/sql"

TABLES = {
    "customers": (
        "customer_id",
        {"CUST00004", "CUST00101", "CUST00102"},
        100,
        102,
    ),
    "accounts": (
        "account_id",
        {f"ACC{i:05}" for i in range(151, 154)},
        150,
        153,
    ),
    "transactions": (
        "transaction_id",
        {f"TXN{i:08}" for i in range(1001, 1011)},
        1000,
        1010,
    ),
}

FIRST = Counter(INSERT=15, UPDATE=1)
REPLAY = Counter(SKIP=16)


def require(ok, reason):
    """Raise an error when a validation condition fails."""
    if not ok:
        raise ValueError(reason)


def read_delivery():
    """Read and validate the incremental SQL delivery."""
    data = {}

    for table, (key, ids, _, _) in TABLES.items():
        schema = PROJECT_ROOT / "config/schemas" / f"{table}.json"

        contract = json.loads(
            schema.read_text(encoding="utf-8-sig")
        )

        validator = Draft202012Validator(
            contract,
            format_checker=FormatChecker(),
        )

        with (ROOT / f"{table}.csv").open(
            encoding="utf-8-sig",
            newline="",
        ) as f:
            reader = csv.DictReader(f)

            require(
                sorted(reader.fieldnames or [])
                == sorted(contract["properties"]),
                f"Unexpected columns in {table}",
            )

            rows = list(reader)

        # Verify record counts and exact business key coverage.
        require(
            len(rows) == len(ids)
            and {r[key] for r in rows} == ids,
            f"Unexpected or duplicate keys in {table}",
        )

        for row in rows:
            if table == "transactions":
                row["amount_minor"] = int(row["amount_minor"])

            # Validate each record against its JSON Schema contract.
            validator.validate(row)

            # Normalize timestamps to UTC for Azure SQL.
            for name, spec in contract["properties"].items():
                if spec.get("format") == "date-time":
                    dt = datetime.fromisoformat(row[name])

                    require(
                        dt.tzinfo is not None,
                        f"Missing timezone in {name}",
                    )

                    row[name] = dt.astimezone(UTC).replace(
                        tzinfo=None
                    )

            require(
                row["updated_at"].date().isoformat()
                == "2026-12-29",
                "Wrong delivery date",
            )

        data[table] = rows

    # Validate incremental account ownership.
    owners = TABLES["customers"][1] - {"CUST00004"}

    require(
        all(
            account["customer_id"] in owners
            for account in data["accounts"]
        ),
        "Unknown owner",
    )

    # Validate incremental transaction account references.
    tx = data["transactions"]

    require(
        all(
            transaction[key] in TABLES["accounts"][1]
            for transaction in tx
            for key in (
                "source_account_id",
                "destination_account_id",
            )
        ),
        "Unknown account",
    )

    # Reconcile the expected transaction amount.
    require(
        sum(t["amount_minor"] for t in tx) == 1700000,
        "Transaction total mismatch",
    )

    # Validate provider payment reference uniqueness.
    require(
        len({t["provider_payment_ref"] for t in tx}) == 10,
        "Duplicate payment reference",
    )

    return data


def classify(table, row, existing):
    """Classify a delivery record as INSERT, UPDATE or SKIP."""

    # Handle the controlled update to the existing customer.
    if table == "customers" and row["customer_id"] == "CUST00004":
        require(
            row["city"] == "Bengaluru"
            and row["updated_at"]
            == datetime(2026, 12, 29, 3, 30),
            "Unexpected customer update",
        )

        expected = dict(
            row,
            city="Chennai",
            updated_at=datetime(2026, 5, 11, 2, 56, 52),
        )

        if existing == expected:
            return "UPDATE"

    elif existing is None:
        return "INSERT"

    # An identical existing record represents a replay.
    if existing == row:
        return "SKIP"

    raise ValueError(
        f"Conflicting or missing record: "
        f"{table} {row[TABLES[table][0]]}"
    )


def plan(conn, data):
    """Build and validate the incremental publication plan."""
    actions = []
    counts = {}

    for table, rows in data.items():
        key = TABLES[table][0]

        counts[table] = conn.execute(
            text(
                f"SELECT COUNT(*) FROM [source].[{table}]"
            )
        ).scalar_one()

        columns = ", ".join(
            f"[{column}]" for column in rows[0]
        )

        query = text(
            f"SELECT {columns} "
            f"FROM [source].[{table}] "
            f"WHERE [{key}] = :id"
        )

        for row in rows:
            existing = (
                conn.execute(
                    query,
                    {"id": row[key]},
                )
                .mappings()
                .one_or_none()
            )

            action = classify(
                table,
                row,
                dict(existing) if existing is not None else None,
            )

            actions.append(
                (action, table, row)
            )

    totals = Counter(
        action for action, _, _ in actions
    )

    # Accept only a complete first delivery or an identical replay.
    require(
        totals in (FIRST, REPLAY),
        f"Partial delivery detected: {totals}",
    )

    # Verify source table counts against the expected delivery state.
    for table, (_, _, before, after) in TABLES.items():
        require(
            counts[table]
            == (before if totals == FIRST else after),
            f"Unexpected {table} count: {counts[table]}",
        )

    return actions, totals


def watermarks(conn):
    """Read and validate the active SQL ingestion watermarks."""

    rows = conn.execute(
        text(
            """
            SELECT
                source_table,
                last_watermark
            FROM control.ingestion_watermark
            WHERE source_schema = 'source'
                AND is_active = 1
                AND watermark_column = 'updated_at'
                AND source_table IN (
                    'customers',
                    'accounts',
                    'transactions'
                )
            """
        )
    ).all()

    marks = {
        row[0]: row[1]
        for row in rows
    }

    require(
        len(rows) == 3
        and set(marks) == set(TABLES)
        and all(marks.values()),
        "Expected three active watermarks",
    )

    return marks


def publish(conn, data, apply):
    """Publish the incremental delivery after all validations pass."""

    actions, totals = plan(conn, data)

    # Display the planned action counts for each source table.
    for table in TABLES:
        print(
            table,
            dict(
                Counter(
                    action
                    for action, source_table, _ in actions
                    if source_table == table
                )
            ),
        )

    # Prevent duplicate publication during an identical replay.
    if totals == REPLAY:
        print(
            "REPLAY PASSED | "
            "16 identical records | "
            "No writes required"
        )
        return False

    # Capture existing ingestion watermarks before publication.
    marks = watermarks(conn)

    for table, rows in data.items():
        maximum = conn.execute(
            text(
                f"SELECT MAX(updated_at) "
                f"FROM [source].[{table}]"
            )
        ).scalar_one()

        require(
            maximum == marks[table]
            < min(row["updated_at"] for row in rows),
            f"Watermark or input timestamp mismatch: {table}",
        )

    # Preview mode completes validation without publishing records.
    if not apply:
        print(
            "PREVIEW PASSED | "
            "15 inserts, 1 update | "
            "No data changed"
        )
        return False

    # Apply the validated incremental delivery.
    for action, table, row in actions:
        if action == "UPDATE":
            stmt = text(
                """
                UPDATE [source].[customers]
                SET
                    city = :city,
                    updated_at = :updated_at
                WHERE customer_id = :customer_id
                    AND city = 'Chennai'
                    AND updated_at = :prior
                """
            )

            conn.execute(
                stmt,
                dict(
                    row,
                    prior=datetime(2026, 5, 11, 2, 56, 52),
                ),
            )

        else:
            columns = ", ".join(
                f"[{column}]" for column in row
            )

            values = ", ".join(
                f":{column}" for column in row
            )

            conn.execute(
                text(
                    f"INSERT INTO [source].[{table}] "
                    f"({columns}) VALUES ({values})"
                ),
                row,
            )

    # Verify all 16 stored records before allowing the commit.
    require(
        plan(conn, data)[1] == REPLAY,
        "Read-back failed",
    )

    # Ensure publication has not changed ingestion watermarks.
    require(
        watermarks(conn) == marks,
        "Watermarks changed",
    )

    return True


def main():
    """Execute the controlled BankFlow incremental publication."""

    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--apply",
        action="store_true",
        help="Commit the verified delivery",
    )

    args = parser.parse_args()

    # Validate the configured Azure SQL target.
    require(
        os.getenv("AZURE_SQL_SERVER", "").lower()
        == "dksqlserverhub2027.database.windows.net"
        and os.getenv("AZURE_SQL_DATABASE") == "dk_datahub_db",
        "Check SQL target in .env",
    )

    data = read_delivery()
    engine = create_sql_engine()

    try:
        # A raised exception rolls back all changes in this transaction.
        with (
            engine.connect().execution_options(
                isolation_level="SERIALIZABLE"
            ) as conn,
            conn.begin(),
        ):
            conn.execute(
                text("SET XACT_ABORT ON")
            )

            # Verify the connected Azure SQL server and database.
            server, db = conn.execute(
                text("SELECT @@SERVERNAME, DB_NAME()")
            ).one()

            require(
                server.lower().split(".")[0] == "dksqlserverhub2027"
                and db == "dk_datahub_db",
                "Unexpected SQL target",
            )

            print("Connected:", server, db)

            changed = publish(
                conn,
                data,
                args.apply,
            )

        if changed:
            print(
                "COMMITTED | "
                "15 inserts, 1 update | "
                "Watermarks unchanged"
            )

    finally:
        engine.dispose()


if __name__ == "__main__":
    main()