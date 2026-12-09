"""Independently validate exported BankFlow exception fixtures."""
from collections import Counter, defaultdict
from zoneinfo import ZoneInfo

from validate_datasets import (
    CONFIG_PATH,
    PROJECT_ROOT,
    SCHEMA_DIR,
    load_csv,
    load_datasets,
    load_json,
    validate_schemas,
)
from validate_financials import (
    calculate_expected_deadline,
    calculate_expected_fee,
    find_fee_rule,
    parse_timestamp,
    require,
    validate_fee_history,
    validate_payment_lifecycle,
)


def main():
    config = load_json(PROJECT_ROOT / 'config/exception_config.json')
    baseline = load_datasets(load_json(CONFIG_PATH))
    root = PROJECT_ROOT / config['output_directory']
    rows = load_csv(root / 'csv/settlements.csv',
                    load_json(SCHEMA_DIR / 'settlements.json'))
    batches = load_csv(root / 'csv/settlement_batches.csv',
                       load_json(SCHEMA_DIR / 'settlement_batches.json'))
    cases = load_json(root / 'expected/transaction_reconciliation.json')
    batch_cases = load_json(root / 'expected/batch_reconciliation.json')
    validate_schemas({'settlements': rows, 'settlement_batches': batches})
    require(Counter(c['exception_type'] for c in cases + batch_cases)
            == Counter(config['exception_counts']), 'Scenario count mismatch')
    success, failed = validate_payment_lifecycle(baseline)
    fees = validate_fee_history(baseline)
    txns = {r['transaction_id']: r for r in baseline['transactions']}
    providers = {r['provider_id']: r for r in baseline['payment_providers']}
    original = {r['transaction_id']: r for r in baseline['settlements']}
    unique = {}
    duplicates = Counter()
    by_txn = defaultdict(list)
    groups = defaultdict(list)
    for r in rows:
        tid = r['transaction_id']
        t = txns[tid]
        require(all(r[k] == t[k] for k in ('provider_id', 'currency', 'provider_payment_ref')), f'Reference mismatch: {tid}')
        require(r['status'] == 'CONFIRMED' and r['gross_minor'] - r['fee_minor'] == r['net_minor'], f'Invalid settlement: {tid}')
        stamp = parse_timestamp(r['settled_at'])
        require(stamp.astimezone(ZoneInfo(providers[r['provider_id']]['timezone'])).date().isoformat() == r['settlement_date'], f'Date mismatch: {tid}')
        key = (r['provider_id'], r['settlement_id'])
        if key in unique:
            require(unique[key] == r, f'Conflicting duplicate: {key}')
            duplicates[tid] += 1
            continue
        unique[key] = r
        by_txn[tid].append(r)
        groups[(r['provider_id'], r['batch_id'], r['currency'])].append(r)
    seen = set()
    for c in cases:
        tid = c['transaction_id']
        require(tid not in seen, f'Repeated test case: {tid}')
        seen.add(tid)
        t = txns[tid]
        as_of = parse_timestamp(c['reconciliation_as_of'])
        lines = by_txn[tid]
        require(len(lines) <= 1, f'Unexpected distinct settlement lines: {tid}')
        visible = [r for r in lines if parse_timestamp(r['settled_at']) <= as_of]
        actual = sum(r['net_minor'] for r in visible)
        flags = []
        sla = None
        if tid in failed:
            require(actual > 0 and not duplicates[tid], f'Invalid unexpected settlement: {tid}')
            expected, deadline = 0, None
            status, kind = 'UNEXPECTED_SETTLEMENT', 'unexpected_settlement'
            flags = ['UNEXPECTED_SETTLEMENT']
        else:
            start = success[tid]
            require(start <= as_of, f'Payment not successful as of test: {tid}')
            gross = t['amount_minor']
            fee = calculate_expected_fee(gross, find_fee_rule(t, start, fees))
            expected = gross - fee
            deadline = calculate_expected_deadline(start, providers[t['provider_id']])
            require(all(parse_timestamp(r['settled_at']) >= start for r in lines), f'Settlement before success: {tid}')
            if not visible:
                require(not lines and as_of > deadline, f'Invalid missing fixture: {tid}')
                status, kind = 'MISSING_SETTLEMENT', 'missing_settlement'
            elif actual > expected:
                status, kind = 'OVER_SETTLED', 'over_settlement'
                flags = ['AMOUNT_MISMATCH']
                require(visible[0]['fee_minor'] == fee, f'Unexpected fee change: {tid}')
            elif actual < expected:
                if as_of <= deadline:
                    status, kind = 'PARTIALLY_SETTLED', 'partial_settlement'
                    require(actual > 0 and visible[0]['fee_minor'] == fee, f'Invalid partial: {tid}')
                elif visible[0]['fee_minor'] != fee:
                    status, kind = 'UNDER_SETTLED', 'fee_mismatch'
                    flags = ['FEE_MISMATCH']
                    require(visible[0]['gross_minor'] == gross, f'Unexpected gross change: {tid}')
                else:
                    status, kind = 'UNDER_SETTLED', 'under_settlement'
                    flags = ['AMOUNT_MISMATCH']
            else:
                require(visible[0]['gross_minor'] == gross and visible[0]['fee_minor'] == fee, f'False match: {tid}')
                status = 'MATCHED'
                if duplicates[tid]:
                    kind, flags = 'duplicate_settlement', ['DUPLICATE_SETTLEMENT']
                else:
                    require(parse_timestamp(visible[0]['settled_at']) > deadline, f'Not late: {tid}')
                    kind, sla = 'late_settlement', 'LATE'
        require(duplicates[tid] == (1 if kind == 'duplicate_settlement' else 0), f'Duplicate count: {tid}')
        require(c['exception_type'] == kind and c['expected_status'] == status, f'Status mismatch: {tid}')
        require(c['expected_net_minor'] == expected and c['actual_net_minor'] == actual and c['outstanding_minor'] == expected - actual, f'Amount mismatch: {tid}')
        require(c['expected_flags'] == flags and c['expected_sla_status'] == sla, f'Fixture flags mismatch: {tid}')
        require((parse_timestamp(c['settlement_deadline']) if c['settlement_deadline'] else None) == deadline, f'Deadline mismatch: {tid}')
        require(c['settlement_id'] == (lines[0] if lines else original[tid])['settlement_id'], f'Settlement ID mismatch: {tid}')
    for tid in set(txns) - seen:
        require(by_txn[tid] == ([original[tid]] if tid in original else []) and not duplicates[tid], f'Unplanned change: {tid}')
    print(f'Transaction ground truth: {len(cases)} | PASSED')
    expected_batches = {(c['provider_id'], c['batch_id'], c['currency']): c for c in batch_cases}
    require(len(expected_batches) == len(batch_cases), 'Duplicate batch fixture')
    seen_batches, mismatches = set(), set()
    for b in batches:
        key = (b['provider_id'], b['batch_id'], b['currency'])
        require(key not in seen_batches and key in groups, f'Invalid batch: {key}')
        seen_batches.add(key)
        lines = groups[key]
        require(b['declared_count'] == len(lines), f'Batch count mismatch: {key}')
        totals = {f: sum(r[f] for r in lines) for f in ('gross_minor', 'fee_minor', 'net_minor')}
        require(b['declared_gross_minor'] - b['declared_fee_minor'] == b['declared_net_minor'], f'Header arithmetic: {key}')
        for r in lines:
            require(r['settlement_date'] == b['settlement_date'] and r['source_file_id'] == b['source_file_id'] and parse_timestamp(r['settled_at']) <= parse_timestamp(b['received_at']), f'Batch metadata: {key}')
        if any(b['declared_' + f] != v for f, v in totals.items()):
            mismatches.add(key)
            c = expected_batches[key]
            difference = totals['net_minor'] - b['declared_net_minor']
            require(difference > 0 and totals['gross_minor'] - b['declared_gross_minor'] == difference and totals['fee_minor'] == b['declared_fee_minor'], f'Invalid batch discrepancy: {key}')
            require(c['calculated_net_minor'] == totals['net_minor'] and c['declared_net_minor'] == b['declared_net_minor'] and c['difference_minor'] == difference and c['expected_status'] == 'BATCH_TOTAL_MISMATCH' and parse_timestamp(c['reconciliation_as_of']) >= parse_timestamp(b['received_at']), f'Batch ground truth mismatch: {key}')
    require(seen_batches == set(groups) and mismatches == set(expected_batches), 'Batch coverage mismatch')
    print(f'Batch ground truth: {len(batch_cases)} | PASSED')
    print(f'Total exception cases: {len(cases) + len(batch_cases)}')
    print('Unplanned transaction changes: NONE')
    print('Exception and ground truth validation: PASSED')


if __name__ == '__main__':
    main()
