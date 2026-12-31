import csv
import json
from datetime import datetime
from pathlib import Path

import generate_settlements as settlement
from jsonschema import validate

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data" / "generated"
OUTPUT = DATA / "incremental" / "INCREMENTAL_001" / "sql"


def read_baseline(name):
    path = DATA / "sql" / f"{name}.csv"
    with path.open(encoding="utf-8-sig", newline="") as file:
        return list(csv.DictReader(file))


def check_rows(name, rows, key):
    path = ROOT / "config" / "schemas" / f"{name}.json"
    schema = json.loads(path.read_text(encoding="utf-8"))
    for row in rows:
        validate(row, schema)
    if len({row[key] for row in rows}) != len(rows):
        raise ValueError(f"Duplicate {key}")


def write_csv(name, rows, folder=OUTPUT):
    rows = [{k: str(v) for k, v in row.items()} for row in rows]
    path = folder / f"{name}.csv"
    if path.exists():
        with path.open(encoding="utf-8", newline="") as file:
            if list(csv.DictReader(file)) == rows:
                print(name, "UNCHANGED")
                return
        raise ValueError(f"Existing delivery differs: {path}")

    with path.open("x", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(name, "CREATED", len(rows))


def generate_payments(new_accounts):
    from datetime import timedelta

    # Provider, channel, amount in paise, final event
    plan = [
        ("PRV001", "UPI",         125000, "SUCCESS"),
        ("PRV002", "CARD",        250000, "SUCCESS"),
        ("PRV003", "NET_BANKING", 400000, "SUCCESS"),
        ("PRV004", "WALLET",       75000, "FAILED"),
        ("PRV001", "CARD",        130000, "SUCCESS"),
        ("PRV002", "UPI",          50000, "SUCCESS"),
        ("PRV003", "WALLET",       80000, "SUCCESS"),
        ("PRV004", "NET_BANKING", 300000, "SUCCESS"),
        ("PRV001", "UPI",          65000, "FAILED"),
        ("PRV002", "CARD",        225000, "SUCCESS"),
    ]

    routes = [
        ("ACC00151", "ACC00153"),
        ("ACC00153", "ACC00152"),
        ("ACC00152", "ACC00153"),
    ]
    accounts = {a["account_id"]: a for a in new_accounts}
    start = datetime.fromisoformat("2026-12-29T04:00:00Z")
    transactions = []
    events = []

    def utc_text(dt):
        return dt.isoformat().replace("+00:00", "Z")

    for i, (provider, channel, amount, outcome) in enumerate(plan):
        number = 1001 + i
        txn = f"TXN{number:08d}"
        source, destination = routes[i % len(routes)]
        when = start + timedelta(minutes=5 * i)

        if source == destination:
            raise ValueError("Self transfer")
        for account_id in (source, destination):
            account = accounts[account_id]
            if account["account_status"] != "ACTIVE" or when < datetime.fromisoformat(
                account["opened_at"]
            ):
                raise ValueError(f"Account unavailable: {account_id}")

        transactions.append({
            "transaction_id": txn,
            "source_account_id": source,
            "destination_account_id": destination,
            "provider_id": provider,
            "provider_payment_ref": f"{provider}-PAY{number:08d}",
            "amount_minor": amount,
            "currency": "INR",
            "payment_channel": channel,
            "initiated_at": utc_text(when),
            "source_system": "MERCHANT_GATEWAY",
            "updated_at": utc_text(when + timedelta(seconds=30)),
        })

        for seq, status in enumerate(["INITIATED", "PROCESSING", outcome], 1):
            event_time = when + timedelta(seconds=10 * (seq - 1))
            events.append({
                "event_id": f"EVT{3001 + len(events):010d}",
                "transaction_id": txn,
                "event_type": status,
                "event_time": utc_text(event_time),
                "event_sequence": seq,
                "producer_timestamp": utc_text(event_time + timedelta(seconds=1)),
                "schema_version": "1.0",
            })

    check_rows("transactions", transactions, "transaction_id")
    check_rows("payment_events", events, "event_id")

    old_txns = read_baseline("transactions")
    old_events = json.loads(
        (DATA / "json" / "payment_events.json").read_text(encoding="utf-8-sig")
    )
    for rows, baseline, key in [
        (transactions, old_txns, "transaction_id"),
        (transactions, old_txns, "provider_payment_ref"),
        (events, old_events, "event_id"),
    ]:
        existing = {row[key] for row in baseline}
        if any(row[key] in existing for row in rows):
            raise ValueError(f"Baseline collision: {key}")

    latest = max(datetime.fromisoformat(t["updated_at"]) for t in old_txns)
    if any(datetime.fromisoformat(t["updated_at"]) <= latest for t in transactions):
        raise ValueError("Check transaction watermark")

    successes = {e["transaction_id"] for e in events if e["event_type"] == "SUCCESS"}
    failures = {e["transaction_id"] for e in events if e["event_type"] == "FAILED"}
    amounts = {t["transaction_id"]: t["amount_minor"] for t in transactions}
    checks = {
        "Transactions": len(transactions) == 10,
        "Events": len(events) == 30,
        "Successful": len(successes) == 8,
        "Failed": len(failures) == 2,
        "Outcome coverage": successes | failures == set(amounts),
        "Total paise": sum(amounts.values()) == 1700000,
        "Successful paise": sum(amounts[k] for k in successes) == 1560000,
        "Failed paise": sum(amounts[k] for k in failures) == 140000,
        "Amount balance": sum(amounts[k] for k in successes | failures) == sum(amounts.values()),
        "Outcome isolation": successes.isdisjoint(failures),
        "Event coverage": {e["transaction_id"] for e in events} == set(amounts),
        "Providers": len({t["provider_id"] for t in transactions}) == 4,
        "Channels": len({t["payment_channel"] for t in transactions}) == 4,
        "Provider references": len({t["provider_payment_ref"] for t in transactions}) == 10,
    }
    if not all(checks.values()):
        raise ValueError([k for k in checks if not checks[k]])
    print("Payment checks passed:", len(checks))
    # CSV reads numbers back as strings. Keep original amounts as integers.
    csv_rows = [dict(t, amount_minor=str(t["amount_minor"])) for t in transactions]
    write_csv("transactions", csv_rows)

    path = OUTPUT.parent / "json" / "payment_events.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        if json.loads(path.read_text(encoding="utf-8")) != events:
            raise ValueError(f"Existing delivery differs: {path}")
        print("payment_events UNCHANGED")
    else:
        with path.open("x", encoding="utf-8") as file:
            json.dump(events, file, indent=2)
        print("payment_events CREATED", len(events))

    print("Transactions:", len(transactions))
    print("Events:", len(events))
    print("Successful payments:", sum(e["event_type"] == "SUCCESS" for e in events))
    print("Failed payments:", sum(e["event_type"] == "FAILED" for e in events))
    print("Total paise:", sum(t["amount_minor"] for t in transactions))
    return transactions, events


def generate_settlement_delivery(transactions, events):
    """Part C. Only publish confirmations available by the reconciliation cutoff."""
    cutoff = datetime.fromisoformat("2026-12-30T00:00:00Z")
    providers = {
        p["provider_id"]: p
        for p in json.loads((DATA / "api/payment_providers.json").read_text(encoding="utf-8-sig"))
    }
    rules = settlement.build_fee_lookup(read_baseline("fee_configurations"))
    new_by_id = {t["transaction_id"]: t for t in transactions}
    pending = 0

    # Use the SUCCESS time and the provider's local cutoff, including T+1 or T+2.
    for event in events:
        if event["event_type"] != "SUCCESS":
            continue
        tx = new_by_id[event["transaction_id"]]
        success = datetime.fromisoformat(event["event_time"])
        provider = providers[tx["provider_id"]]
        due = settlement.calculate_settlement_deadline(success, provider)
        rule = settlement.find_applicable_fee(tx, success, rules)
        fee = settlement.calculate_fee(tx["amount_minor"], rule)
        if not success <= cutoff < due:
            raise ValueError(f"Review cutoff and deadline for {tx['transaction_id']}")
        print(tx["transaction_id"], "PENDING_WITHIN_SLA", due.isoformat(), "fee paise", fee)
        pending += 1
    if pending != 8:
        raise ValueError("Expected eight successful payments still within SLA")

    # The exception-adjusted source matches the lakehouse baseline.
    key = "TXN00000406"
    old = [t for t in read_baseline("transactions") if t["transaction_id"] == key]
    if len(old) != 1:
        raise ValueError("Expected exactly one historical transaction")
    tx = old[0]
    ref = tx["provider_payment_ref"]
    if (tx["provider_id"], tx["payment_channel"], tx["currency"], ref) != (
        "PRV001", "CARD", "INR", "PRV001-PAY00000406"
    ):
        raise ValueError("Historical transaction identity changed")

    old_events = json.loads((DATA / "json/payment_events.json").read_text(encoding="utf-8-sig"))
    times = [e["event_time"] for e in old_events
             if e["transaction_id"] == key and e["event_type"] == "SUCCESS"]
    if len(times) != 1:
        raise ValueError("Expected one historical SUCCESS event")
    success = datetime.fromisoformat(times[0])
    due = settlement.calculate_settlement_deadline(success, providers["PRV001"])
    settled = datetime.fromisoformat("2026-12-29T12:30:00Z")
    if not success < due < settled <= cutoff:
        raise ValueError("Invalid late settlement chronology")

    gross = int(tx["amount_minor"])
    rule = settlement.find_applicable_fee(tx, success, rules)
    fee = settlement.calculate_fee(gross, rule)
    net = gross - fee
    if (gross, fee, net) != (531470, 10629, 520841):
        raise ValueError("Historical amounts differ from Day 9 Gold")

    detail = {
        "provider_id": "PRV001",
        "settlement_id": "STL0000000897",
        "batch_id": "BATCH-PRV001-20261229-INR",
        "transaction_id": key,
        "provider_payment_ref": ref,
        "gross_minor": gross,
        "fee_minor": fee,
        "net_minor": net,
        "currency": "INR",
        "settlement_date": "2026-12-29",
        "settled_at": settlement.format_timestamp(settled),
        "status": "CONFIRMED",
        "source_file_id": "settlements_PRV001_20261229_INR.csv",
    }

    for folder in [DATA / "csv", DATA / "exceptions/csv"]:
        with (folder / "settlements.csv").open(encoding="utf-8-sig", newline="") as file:
            for row in csv.DictReader(file):
                if row["settlement_id"] == detail["settlement_id"] or row["batch_id"] == detail["batch_id"]:
                    raise ValueError("Settlement or batch ID already exists")
                if folder == DATA / "exceptions/csv" and (
                    row["transaction_id"] == key or
                    (row["provider_id"] == "PRV001" and row["provider_payment_ref"] == ref)
                ):
                    raise ValueError("Historical settlement already present in exception data")
        with (folder / "settlement_batches.csv").open(encoding="utf-8-sig", newline="") as file:
            if any(row["batch_id"] == detail["batch_id"] for row in csv.DictReader(file)):
                raise ValueError("Batch header already exists")

    batches = settlement.generate_settlement_batches([detail])
    check_rows("settlements", [detail], "settlement_id")
    check_rows("settlement_batches", batches, "batch_id")
    header = batches[0]
    if len(batches) != 1 or header["declared_count"] != 1 or header["batch_id"] != detail["batch_id"]:
        raise ValueError("Batch identity or count mismatch")
    for field in ("gross_minor", "fee_minor", "net_minor"):
        if header["declared_" + field] != detail[field]:
            raise ValueError(f"Batch mismatch: {field}")
    if not settled <= datetime.fromisoformat(header["received_at"]) <= cutoff:
        raise ValueError("Batch received outside the delivery window")

    folder = OUTPUT.parent / "csv"
    folder.mkdir(parents=True, exist_ok=True)
    write_csv("settlements", [detail], folder)
    write_csv("settlement_batches", batches, folder)
    print("Historical settlement:", key, "net INR", f"{net / 100:,.2f}")
    print("Within SLA:", pending, "| New confirmations: 1 | Batch headers: 1")
    print("Parts A-C subtotal:", 6 + len(transactions) + len(events) + 1 + len(batches))


# Part D. Send a new status for the same refund.
def read_json(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def generate_refund():
    rows = read_json(DATA / "json/transaction_adjustments.json")
    matches = [r for r in rows if r["adjustment_id"] == "ADJ0000000044"]
    if len(matches) != 1:
        raise ValueError("Expected exactly one baseline refund ADJ0000000044")
    old = matches[0]
    expected = {
        "original_transaction_id": "TXN00000249",
        "type": "REFUND",
        "status": "PENDING",
        "amount_minor": 33569,
        "provider_ref": "PRV001-ADJ0000000044",
    }
    if any(old.get(k) != v for k, v in expected.items()):
        raise ValueError("Baseline refund differs from the selected pending refund")

    key = old["original_transaction_id"]
    parents = [t for t in read_baseline("transactions") if t["transaction_id"] == key]
    if len(parents) != 1:
        raise ValueError("Refund needs one original transaction")
    tx = parents[0]
    if (tx["currency"] != "INR" or tx["provider_id"] != "PRV001"
            or old["amount_minor"] > int(tx["amount_minor"])):
        raise ValueError("Refund provider, currency or amount mismatch")
    successes = [e for e in read_json(DATA / "json/payment_events.json")
                 if e["transaction_id"] == key and e["event_type"] == "SUCCESS"]
    if len(successes) != 1:
        raise ValueError("Refund requires a successful payment")
    paid = datetime.fromisoformat(successes[0]["event_time"])
    requested = datetime.fromisoformat(old["adjustment_time"])
    if not paid <= requested < datetime.fromisoformat("2026-12-29T00:00:00Z"):
        raise ValueError("Check refund chronology")

    # The contract has no status update timestamp. Keep the original request time.
    updated = dict(old, status="COMPLETED")
    check_rows("transaction_adjustments", [updated], "adjustment_id")
    path = OUTPUT.parent / "json/transaction_adjustments.json"
    if path.exists():
        if read_json(path) != [updated]:
            raise ValueError(f"Existing delivery differs: {path}")
        print("transaction_adjustments UNCHANGED")
    else:
        with path.open("x", encoding="utf-8") as file:
            json.dump([updated], file, indent=4)
        print("transaction_adjustments CREATED 1")
    print("Refund", old["adjustment_id"], "PENDING -> COMPLETED | INR 335.69")
    return old


# Part E. Validate the persisted delivery independently of the write calls.
FILES = {
    "sql/customers.csv": ("customer_id", 3),
    "sql/accounts.csv": ("account_id", 3),
    "sql/transactions.csv": ("transaction_id", 10),
    "json/payment_events.json": ("event_id", 30),
    "csv/settlements.csv": ("settlement_id", 1),
    "csv/settlement_batches.csv": ("batch_id", 1),
    "json/transaction_adjustments.json": ("adjustment_id", 1),
}


def snapshot(root):
    # Byte comparisons are inexpensive for this small training dataset.
    return {p: p.read_bytes() for p in root.rglob("*") if p.is_file()
            and (root != DATA or "incremental" not in p.relative_to(DATA).parts)}


def validate_delivery(old, baseline, previous):
    root = OUTPUT.parent
    current = snapshot(root)
    if {p.relative_to(root).as_posix() for p in current} != set(FILES):
        raise ValueError("Expected exactly seven source files in INCREMENTAL_001")
    if any(current.get(p) != content for p, content in previous.items()):
        raise ValueError("A pre-existing delivery file changed")
    if snapshot(DATA) != baseline:
        raise ValueError("Baseline files changed during generation")

    tables = {}
    for relative, (key, count) in FILES.items():
        path = root / relative
        name = path.stem
        if path.suffix == ".json":
            rows = read_json(path)
        else:
            with path.open(encoding="utf-8-sig", newline="") as file:
                rows = list(csv.DictReader(file))
            # Convert numeric CSV fields back to their contract types.
            for row in rows:
                for field in row:
                    if field.endswith("_minor") or field == "declared_count":
                        row[field] = int(row[field])
        if not isinstance(rows, list) or len(rows) != count:
            raise ValueError(f"Expected {count} rows in {name}")
        check_rows(name, rows, key)
        tables[name] = rows
        print(name, len(rows), "PASS")

    customers = {r["customer_id"]: r for r in tables["customers"]}
    accounts = {r["account_id"]: r for r in tables["accounts"]}
    tx = {r["transaction_id"]: r for r in tables["transactions"]}
    events = tables["payment_events"]
    detail = tables["settlements"][0]
    batch = tables["settlement_batches"][0]
    refund = tables["transaction_adjustments"][0]
    if {e["transaction_id"] for e in events} != set(tx):
        raise ValueError("Payment event coverage mismatch")
    outcomes = []
    for key, row in tx.items():
        for field in ("source_account_id", "destination_account_id"):
            if row[field] not in accounts:
                raise ValueError(f"Unknown account for {key}")
        history = sorted((e for e in events if e["transaction_id"] == key),
                         key=lambda e: e["event_sequence"])
        if ([e["event_sequence"] for e in history] != [1, 2, 3]
                or [e["event_type"] for e in history[:2]] != ["INITIATED", "PROCESSING"]
                or history[2]["event_type"] not in ("SUCCESS", "FAILED")):
            raise ValueError(f"Invalid payment lifecycle for {key}")
        outcomes.append((history[2]["event_type"], row["amount_minor"]))

    checks = {
        "Customer update": customers["CUST00004"]["city"] == "Bengaluru",
        "Account owners": all(a["customer_id"] in customers for a in accounts.values()),
        "Successful payments": sum(s == "SUCCESS" for s, _ in outcomes) == 8,
        "Successful paise": sum(v for s, v in outcomes if s == "SUCCESS") == 1560000,
        "Failed paise": sum(v for s, v in outcomes if s == "FAILED") == 140000,
        "Historical settlement": detail["transaction_id"] == "TXN00000406"
            and detail["status"] == "CONFIRMED",
        "Settlement arithmetic": detail["gross_minor"] - detail["fee_minor"]
            == detail["net_minor"] == 520841,
        "Batch identity": all(batch[k] == detail[k] for k in
            ("provider_id", "batch_id", "currency", "settlement_date", "source_file_id")),
        "Batch totals": batch["declared_count"] == 1 and all(
            batch["declared_" + k] == detail[k] for k in ("gross_minor", "fee_minor", "net_minor")),
        "Refund status only": refund == dict(old, status="COMPLETED"),
    }
    failed = [name for name, passed in checks.items() if not passed]
    if failed:
        raise ValueError(f"Delivery checks failed: {failed}")
    print("Baseline preservation PASS")
    print("Unchanged existing files:", len(previous))
    print("Total delivery records:", sum(len(rows) for rows in tables.values()))
    print("INCREMENTAL DELIVERY VALIDATION PASSED")
    if len(previous) == len(FILES):
        print("ALL SEVEN FILES UNCHANGED | REPLAY PASSED")
    else:
        print("Run again to verify all seven files remain unchanged.")


def main():
    original_files = snapshot(DATA)
    previous = snapshot(OUTPUT.parent)
    customers = read_baseline("customers")
    accounts = read_baseline("accounts")

    matches = [c for c in customers if c["customer_id"] == "CUST00004"]
    if len(matches) != 1 or matches[0]["city"] != "Chennai":
        raise ValueError("Expected one Chennai record for CUST00004")

    changed = matches[0].copy()
    changed["city"] = "Bengaluru"
    changed["updated_at"] = "2026-12-29T03:30:00Z"

    new_customers = []
    for cid, name, city in [
        ("CUST00101", "Ananya Kumar", "Chennai"),
        ("CUST00102", "Arun Das", "Hyderabad"),
    ]:
        new_customers.append({
            "customer_id": cid,
            "name": name,
            "city": city,
            "kyc_status": "VERIFIED",
            "customer_status": "ACTIVE",
            "created_at": "2026-12-29T03:35:00Z",
            "updated_at": "2026-12-29T03:35:00Z",
        })

    new_accounts = []
    for aid, cid, kind in [
        ("ACC00151", "CUST00101", "SAVINGS"),
        ("ACC00152", "CUST00101", "CURRENT"),
        ("ACC00153", "CUST00102", "SAVINGS"),
    ]:
        new_accounts.append({
            "account_id": aid,
            "customer_id": cid,
            "account_type": kind,
            "currency": "INR",
            "account_status": "ACTIVE",
            "opened_at": "2026-12-29T03:45:00Z",
            "updated_at": "2026-12-29T03:45:00Z",
        })

    delivery_customers = [changed] + new_customers
    check_rows("customers", delivery_customers, "customer_id")
    check_rows("accounts", new_accounts, "account_id")

    customer_ids = {c["customer_id"] for c in customers}
    account_ids = {a["account_id"] for a in accounts}
    owners = {c["customer_id"]: c for c in new_customers}

    if customer_ids.intersection(owners):
        raise ValueError("New customer ID already exists")
    if any(a["account_id"] in account_ids for a in new_accounts):
        raise ValueError("New account ID already exists")

    for account in new_accounts:
        owner = owners[account["customer_id"]]
        if datetime.fromisoformat(account["opened_at"]) < datetime.fromisoformat(
            owner["created_at"]
        ):
            raise ValueError("Account opened before customer creation")

    for baseline, delivery in [(customers, delivery_customers), (accounts, new_accounts)]:
        latest = max(datetime.fromisoformat(r["updated_at"]) for r in baseline)
        if any(datetime.fromisoformat(r["updated_at"]) <= latest for r in delivery):
            raise ValueError(f"Check local baseline updated_at maximum: {latest}")

    OUTPUT.mkdir(parents=True, exist_ok=True)
    write_csv("customers", delivery_customers)
    write_csv("accounts", new_accounts)
    print("Customer changes: 2 inserts, 1 update")
    print("Account changes: 3 inserts")
    print("Output:", OUTPUT.parent)
    transactions, events = generate_payments(new_accounts)
    generate_settlement_delivery(transactions, events)
    old = generate_refund()
    validate_delivery(old, original_files, previous)


if __name__ == "__main__":
    main()
