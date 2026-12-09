"""Generate controlled BankFlow financial exceptions (final dataset export stage)."""
import csv
import json
import random
from collections import Counter
from copy import deepcopy
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = PROJECT_ROOT / 'config/exception_config.json'
DATASET_PATHS = {
    'customers': 'sql/customers.csv',
    'accounts': 'sql/accounts.csv',
    'transactions': 'sql/transactions.csv',
    'fee_configurations': 'sql/fee_configurations.csv',
    'payment_providers': 'api/payment_providers.json',
    'payment_events': 'json/payment_events.json',
    'settlements': 'csv/settlements.csv',
    'settlement_batches': 'csv/settlement_batches.csv',
    'transaction_adjustments': 'json/transaction_adjustments.json',
}
TYPES = ('under_settlement', 'over_settlement', 'missing_settlement', 'duplicate_settlement', 'partial_settlement', 'late_settlement', 'fee_mismatch', 'unexpected_settlement')


def load_json(path):
    with path.open(encoding='utf-8') as file:
        return json.load(file)


def load_baseline_datasets(config):
    root = PROJECT_ROOT / config['baseline_directory']
    datasets = {}
    for name, relative in DATASET_PATHS.items():
        path = root / relative
        if path.suffix == '.csv':
            with path.open(encoding='utf-8', newline='') as file:
                datasets[name] = list(csv.DictReader(file))
        else:
            datasets[name] = load_json(path)
    return datasets


def parse_timestamp(value):
    return datetime.fromisoformat(value)


def select_transactions(config, datasets):
    rng = random.Random(config['random_seed'])
    as_of = parse_timestamp(config['reconciliation_as_of'])
    successful = {e['transaction_id'] for e in datasets['payment_events']
                  if e['event_type'] == 'SUCCESS' and parse_timestamp(e['event_time']) <= as_of}
    eligible = sorted({r['transaction_id'] for r in datasets['settlements']
                       if r['transaction_id'] in successful and r['status'] == 'CONFIRMED'
                       and parse_timestamp(r['settled_at']) < as_of and int(r['net_minor']) >= 10})
    deadlines = {r['transaction_id']: parse_timestamp(r['settled_at']) for r in datasets['settlements']}
    selections = {}
    for group in (TYPES[:2], TYPES[2:4], TYPES[4:6]):
        counts = [config['exception_counts'][kind] for kind in group]
        if any(type(n) is not int or n < 0 for n in counts):
            raise ValueError('Exception counts must be nonnegative integers.')
        if group == TYPES[4:6]:
            success_times = {e['transaction_id']: parse_timestamp(e['event_time'])
                             for e in datasets['payment_events'] if e['event_type'] == 'SUCCESS'}
            eligible = [tid for tid in eligible if deadlines[tid] - success_times[tid] > timedelta(minutes=2)]
        chosen = rng.sample(eligible, sum(counts))
        offset = 0
        for kind, count in zip(group, counts):
            selections[kind] = chosen[offset:offset + count]
            offset += count
        used = set(chosen)
        eligible = [tid for tid in eligible if tid not in used]
    fee_count = config['exception_counts']['fee_mismatch']
    selections['fee_mismatch'] = rng.sample(eligible, fee_count)
    failed = sorted({e['transaction_id'] for e in datasets['payment_events']
                     if e['event_type'] == 'FAILED' and parse_timestamp(e['event_time']) < as_of} - successful - set(deadlines))
    selections['unexpected_settlement'] = rng.sample(failed, config['exception_counts']['unexpected_settlement'])
    return selections


def inject_exceptions(config, datasets, selections):
    rng = random.Random(config['random_seed'] + 1)
    rows = deepcopy(datasets['settlements'])
    lookup = {r['transaction_id']: r for r in rows}
    if len(lookup) != len(rows):
        raise ValueError('Expected one baseline settlement per transaction.')
    results = []
    success_times = {e['transaction_id']: parse_timestamp(e['event_time'])
                     for e in datasets['payment_events'] if e['event_type'] == 'SUCCESS'}
    providers = {r['provider_id']: r for r in datasets['payment_providers']}
    for kind, ids in selections.items():
        for tid in ids:
            if kind == 'unexpected_settlement':
                txn = next(t for t in datasets['transactions'] if t['transaction_id'] == tid)
                failed_at = next(parse_timestamp(e['event_time']) for e in datasets['payment_events']
                                 if e['transaction_id'] == tid and e['event_type'] == 'FAILED')
                settled = failed_at + timedelta(hours=1)
                as_of = max(parse_timestamp(config['reconciliation_as_of']), settled + timedelta(minutes=15))
                provider = txn['provider_id']
                currency = txn['currency']
                date = settled.astimezone(ZoneInfo(providers[provider]['timezone'])).date()
                day = date.strftime('%Y%m%d')
                gross = int(txn['amount_minor'])
                fee = gross // 100
                actual = gross - fee
                row = {'provider_id': provider, 'settlement_id': f'EXC-{tid}',
                       'batch_id': f'BATCH-{provider}-{day}-{currency}', 'transaction_id': tid,
                       'provider_payment_ref': txn['provider_payment_ref'], 'gross_minor': str(gross),
                       'fee_minor': str(fee), 'net_minor': str(actual), 'currency': currency,
                       'settlement_date': date.isoformat(), 'settled_at': settled.isoformat().replace('+00:00', 'Z'),
                       'status': 'CONFIRMED', 'source_file_id': f'settlements_{provider}_{day}_{currency}.csv'}
                rows.append(row)
                results.append({'transaction_id': tid, 'settlement_id': row['settlement_id'],
                                'exception_type': kind, 'expected_net_minor': 0, 'actual_net_minor': actual,
                                'outstanding_minor': -actual, 'expected_status': 'UNEXPECTED_SETTLEMENT',
                                'expected_flags': ['UNEXPECTED_SETTLEMENT'], 'reconciliation_as_of': as_of.isoformat().replace('+00:00', 'Z'),
                                'settlement_deadline': None, 'expected_sla_status': None})
                continue
            row = lookup[tid]
            expected = int(row['net_minor'])
            actual = expected
            flags = []
            deadline = parse_timestamp(row['settled_at'])
            as_of = parse_timestamp(config['reconciliation_as_of'])
            sla = None
            if kind in TYPES[:2]:
                difference = max(1, expected * rng.randint(5, 20) // 100)
                actual += -difference if kind == 'under_settlement' else difference
                row['net_minor'] = str(actual)
                row['gross_minor'] = str(actual + int(row['fee_minor']))
                status = 'UNDER_SETTLED' if kind == 'under_settlement' else 'OVER_SETTLED'
                flags = ['AMOUNT_MISMATCH']
            elif kind == 'fee_mismatch':
                difference = max(1, expected * rng.randint(1, 5) // 100)
                actual = expected - difference
                row['fee_minor'] = str(int(row['fee_minor']) + difference)
                row['net_minor'] = str(actual)
                status = 'UNDER_SETTLED'
                flags = ['FEE_MISMATCH']
            elif kind == 'missing_settlement':
                rows.remove(row)
                actual = 0
                status = 'MISSING_SETTLEMENT'
            elif kind == 'duplicate_settlement':
                rows.append(deepcopy(row))
                status = 'MATCHED'
                flags = ['DUPLICATE_SETTLEMENT']
            else:
                if kind == 'partial_settlement':
                    actual = max(1, expected * rng.randint(30, 70) // 100)
                    row['net_minor'] = str(actual)
                    row['gross_minor'] = str(actual + int(row['fee_minor']))
                    settled = success_times[tid] + (deadline - success_times[tid]) / 2
                    as_of = settled + (deadline - settled) / 2
                    status = 'PARTIALLY_SETTLED'
                else:
                    settled = deadline + timedelta(days=rng.randint(1, 2))
                    as_of = max(as_of, settled + timedelta(minutes=15))
                    status = 'MATCHED'
                    sla = 'LATE'
                row['settled_at'] = settled.isoformat().replace('+00:00', 'Z')
                local_date = settled.astimezone(ZoneInfo(providers[row['provider_id']]['timezone'])).date()
                row['settlement_date'] = local_date.isoformat()
                day = local_date.strftime('%Y%m%d')
                row['batch_id'] = f"BATCH-{row['provider_id']}-{day}-{row['currency']}"
                row['source_file_id'] = f"settlements_{row['provider_id']}_{day}_{row['currency']}.csv"
            results.append({'transaction_id' : tid, 'settlement_id': row['settlement_id'],
                            'exception_type': kind, 'expected_net_minor': expected,
                            'actual_net_minor': actual, 'outstanding_minor': expected - actual,
                            'expected_status': status, 'expected_flags': flags,
                            'reconciliation_as_of': as_of.isoformat().replace('+00:00', 'Z'),
                            'settlement_deadline': deadline.isoformat().replace('+00:00', 'Z'),
                            'expected_sla_status': sla})
    return rows, results


def validate(config, datasets, rows, results):
    original = {r['transaction_id']: r for r in datasets['settlements']}
    grouped = {}
    for row in rows:
        grouped.setdefault(row['transaction_id'], []).append(row)
        if int(row['gross_minor']) - int(row['fee_minor']) != int(row['net_minor']):
            raise ValueError('Invalid settlement arithmetic.')
    cases = {r['transaction_id']: r for r in results}
    if len(cases) != len(results):
        raise ValueError('Overlapping transaction scenarios.')
    counts = Counter(r['exception_type'] for r in results)
    for kind in TYPES:
        if counts[kind] != config['exception_counts'][kind]:
            raise ValueError(f'Incorrect count: {kind}')
    unexpected = {tid for tid, case in cases.items() if case['exception_type'] == 'unexpected_settlement'}
    if set(grouped) - set(original) != unexpected or unexpected & set(original):
        raise ValueError('Unexpected transaction reference.')
    failed = {e['transaction_id']: parse_timestamp(e['event_time']) for e in datasets['payment_events'] if e['event_type'] == 'FAILED'}
    successful = {e['transaction_id'] for e in datasets['payment_events'] if e['event_type'] == 'SUCCESS'}
    transactions = {t['transaction_id']: t for t in datasets['transactions']}
    for tid in unexpected:
        records = grouped[tid]
        case = cases[tid]
        if len(records) != 1 or tid not in failed or tid in successful:
            raise ValueError('Invalid unexpected settlement candidate.')
        row = records[0]
        txn = transactions[tid]
        actual = int(row['net_minor'])
        if not (failed[tid] < parse_timestamp(row['settled_at']) <= parse_timestamp(case['reconciliation_as_of'])):
            raise ValueError('Invalid unexpected settlement timing.')
        if any(row[k] != txn[k] for k in ('provider_id', 'provider_payment_ref', 'currency')) or int(row['gross_minor']) != int(txn['amount_minor']):
            raise ValueError('Invalid unexpected settlement references.')
        if actual <= 0 or case['expected_net_minor'] != 0 or case['actual_net_minor'] != actual or case['outstanding_minor'] != -actual:
            raise ValueError('Invalid unexpected settlement amounts.')
    keys = [(r['provider_id'], r['settlement_id']) for r in rows]
    if len(keys) - len(set(keys)) != counts['duplicate_settlement']:
        raise ValueError('Unexpected duplicate settlement keys.')
    for tid, base in original.items():
        records = grouped.get(tid, [])
        case = cases.get(tid)
        if case is None:
            if records != [base]:
                raise ValueError('Unselected record changed.')
            continue
        kind = case['exception_type']
        if kind == 'missing_settlement':
            if records:
                raise ValueError('Missing settlement still exists.')
            actual = 0
        elif kind == 'duplicate_settlement':
            if records != [base, base]:
                raise ValueError('Duplicate is not an exact replay.')
            actual = int(base['net_minor'])
        elif kind == 'fee_mismatch':
            if len(records) != 1:
                raise ValueError('Incorrect fee scenario row count.')
            record = records[0]
            actual = int(record['net_minor'])
            if any(record[k] != v for k, v in base.items() if k not in ('fee_minor', 'net_minor')) or not (0 < actual < int(base['net_minor'])) or int(record['fee_minor']) <= int(base['fee_minor']):
                raise ValueError('Invalid fee mismatch.')
        elif kind in TYPES[4:6]:
            if len(records) != 1:
                raise ValueError('Incorrect timing scenario row count.')
            record = records[0]
            actual = int(record['net_minor'])
            deadline = parse_timestamp(base['settled_at'])
            settled = parse_timestamp(record['settled_at'])
            as_of = parse_timestamp(case['reconciliation_as_of'])
            allowed = {'settled_at', 'settlement_date', 'batch_id', 'source_file_id'}
            if kind == 'partial_settlement':
                allowed.update(('gross_minor', 'net_minor'))
                success = next(parse_timestamp(e['event_time']) for e in datasets['payment_events']
                               if e['transaction_id'] == tid and e['event_type'] == 'SUCCESS')
                if not (success < settled <= as_of < deadline and 0 < actual < int(base['net_minor'])):
                    raise ValueError('Invalid partial settlement.')
            elif not (deadline < settled <= as_of and actual == int(base['net_minor'])):
                raise ValueError('Invalid late settlement.')
            if any(record[k] != v for k, v in base.items() if k not in allowed):
                raise ValueError('Unexpected timing scenario field modification.')
        else:
            if len(records) != 1:
                raise ValueError('Incorrect amount scenario row count.')
            record = records[0]
            if any(record[k] != v for k, v in base.items() if k not in ('gross_minor', 'net_minor')):
                raise ValueError('Unexpected field modification.')
            actual = int(record['net_minor'])
            if actual <= 0 or (kind == 'under_settlement' and actual >= int(base['net_minor'])) or (kind == 'over_settlement' and actual <= int(base['net_minor'])):
                raise ValueError('Invalid amount scenario.')
        if case['expected_net_minor'] != int(base['net_minor']) or case['actual_net_minor'] != actual or case['outstanding_minor'] != int(base['net_minor']) - actual:
            raise ValueError('Expected result mismatch.')
    expected_count = len(original) - counts['missing_settlement'] + counts['duplicate_settlement'] + counts['unexpected_settlement']
    if len(rows) != expected_count:
        raise ValueError('Incorrect settlement row count.')
    print('\nException counts, uniqueness, arithmetic and unchanged records: PASSED')
    print('Missing and duplicate settlement validation: PASSED')
    print('Partial and late settlement validation: PASSED')
    print('Fee mismatch and unexpected settlement validation: PASSED')


def calculate_batch_totals(rows):
    unique = {}
    for row in rows:
        key = (row['provider_id'], row['settlement_id'])
        if key in unique and unique[key] != row:
            raise ValueError('Conflicting duplicate settlement.')
        unique[key] = row
    groups = {}
    for row in unique.values():
        if row['status'] != 'CONFIRMED':
            continue
        key = (row['provider_id'], row['batch_id'], row['currency'])
        groups.setdefault(key, []).append(row)
    batches = []
    for (provider, batch, currency), records in sorted(groups.items()):
        dates = {r['settlement_date'] for r in records}
        files = {r['source_file_id'] for r in records}
        if len(dates) != 1 or len(files) != 1:
            raise ValueError('Inconsistent batch metadata.')
        received = max(parse_timestamp(r['settled_at']) for r in records) + timedelta(minutes=15)
        batches.append({'provider_id': provider, 'batch_id': batch, 'currency': currency,
                            'settlement_date': dates.pop(), 'declared_count': len(records),
                            'declared_gross_minor': sum(int(r['gross_minor']) for r in records),
                            'declared_fee_minor': sum(int(r['fee_minor']) for r in records),
                            'declared_net_minor': sum(int(r['net_minor']) for r in records),
                            'received_at': received.isoformat().replace('+00:00', 'Z'),
                            'source_file_id': files.pop(), 'status': 'COMPLETED'})
    return batches


def inject_batch_exceptions(config, rows):
    clean = calculate_batch_totals(rows)
    batches = deepcopy(clean)
    count = config['exception_counts']['batch_total_mismatch']
    if type(count) is not int or count < 0:
        raise ValueError('Invalid batch exception count.')
    eligible = [i for i, b in enumerate(batches) if b['declared_net_minor'] >= 10]
    rng = random.Random(config['random_seed'] + 2)
    results = []
    for i in rng.sample(eligible, count):
        b = batches[i]
        actual = b['declared_net_minor']
        difference = max(1, actual * rng.randint(1, 5) // 100)
        b['declared_net_minor'] -= difference
        # Change gross too, so header arithmetic remains internally consistent.
        b['declared_gross_minor'] -= difference
        results.append({'exception_type': 'batch_total_mismatch', 'provider_id': b['provider_id'],
                            'batch_id': b['batch_id'], 'currency': b['currency'],
                            'calculated_net_minor': actual, 'declared_net_minor': b['declared_net_minor'],
                            'difference_minor': difference, 'expected_status': 'BATCH_TOTAL_MISMATCH',
                            'reconciliation_as_of': max(parse_timestamp(config['reconciliation_as_of']),
                                                     parse_timestamp(b['received_at'])).isoformat().replace('+00:00', 'Z')})
    return batches, results


def validate_batches(config, rows, batches, results):
    def key(b):
        return (b['provider_id'], b['batch_id'], b['currency'])
    clean = {key(b): b for b in calculate_batch_totals(rows)}
    actual = {key(b): b for b in batches}
    cases = {key(r): r for r in results}
    if len(cases) != len(results) or len(results) != config['exception_counts']['batch_total_mismatch']:
        raise ValueError('Batch exception count mismatch.')
    if len(actual) != len(batches) or actual.keys() != clean.keys() or not cases.keys() <= clean.keys():
        raise ValueError('Batch coverage or uniqueness failure.')
    for k, b in actual.items():
        original = clean[k]
        if b['declared_gross_minor'] - b['declared_fee_minor'] != b['declared_net_minor']:
            raise ValueError('Invalid header arithmetic.')
        if k not in cases:
            if b != original:
                raise ValueError('Unselected batch changed.')
            continue
        case = cases[k]
        diff = original['declared_net_minor'] - b['declared_net_minor']
        if diff <= 0 or diff != case['difference_minor'] or case['calculated_net_minor'] != original['declared_net_minor'] or case['declared_net_minor'] != b['declared_net_minor']:
            raise ValueError('Incorrect batch discrepancy.')
        if any(b[f] != v for f, v in original.items() if f not in ('declared_gross_minor', 'declared_net_minor')):
            raise ValueError('Unexpected batch field change.')
    print('Batch coverage, unique-line totals and controlled discrepancies: PASSED')


def export_ground_truth(config, results, batch_results):
    baseline = (PROJECT_ROOT / config['baseline_directory']).resolve()
    output = (PROJECT_ROOT / config['output_directory']).resolve()
    if output != baseline / 'exceptions':
        raise ValueError('Expected a separate exceptions directory.')
    expected = (output / 'expected').resolve()
    if expected != output / 'expected':
        raise ValueError('Unsafe expected results directory.')
    expected.mkdir(parents=True, exist_ok=True)
    for filename, records in (
        ('transaction_reconciliation.json', results),
        ('batch_reconciliation.json', batch_results),
    ):
        path = expected / filename
        if path.is_symlink():
            raise ValueError('Unsafe output file.')
        with path.open('w', encoding='utf-8') as file:
            json.dump(records, file, indent=4, ensure_ascii=False)
            file.write('\n')
        if load_json(path) != records:
            raise ValueError(f'Round-trip validation failed: {filename}')
        print(f'{filename}: {len(records)} records | PASSED')
    print('Ground truth export: PASSED')


def export_exception_datasets(config, datasets, rows, batches):
    baseline = (PROJECT_ROOT / config['baseline_directory']).resolve()
    output = (PROJECT_ROOT / config['output_directory']).resolve()
    if output != baseline / 'exceptions':
        raise ValueError('Expected a separate exceptions directory.')
    folder = (output / 'csv').resolve()
    if folder != output / 'csv':
        raise ValueError('Unsafe CSV output directory.')
    folder.mkdir(parents=True, exist_ok=True)
    for name, records in (('settlements', rows), ('settlement_batches', batches)):
        fields = list(datasets[name][0])
        path = folder / f'{name}.csv'
        if path.is_symlink():
            raise ValueError('Unsafe output file.')
        if any(set(record) != set(fields) for record in records):
            raise ValueError(f'Unexpected columns: {name}')
        with path.open('w', encoding='utf-8', newline='') as file:
            writer = csv.DictWriter(file, fieldnames=fields)
            writer.writeheader()
            writer.writerows(records)
        with path.open(encoding='utf-8', newline='') as file:
            reader = csv.DictReader(file)
            actual = list(reader)
            if reader.fieldnames != fields:
                raise ValueError(f'Header mismatch: {name}')
        expected = [{k: '' if v is None else str(v) for k, v in record.items()} for record in records]
        if actual != expected:
            raise ValueError(f'CSV round-trip failed: {name}')
        print(f'{path.name}: {len(actual)} records | PASSED')
    print('Exception CSV export: PASSED')


def main():
    config = load_json(CONFIG_PATH)
    if not config['enabled']:
        print('Exception generation disabled.')
        return
    if not config['preserve_baseline']:
        raise ValueError('Baseline preservation is required.')
    datasets = load_baseline_datasets(config)
    selections = select_transactions(config, datasets)
    rows, results = inject_exceptions(config, datasets, selections)
    validate(config, datasets, rows, results)
    batches, batch_results = inject_batch_exceptions(config, rows)
    validate_batches(config, rows, batches, batch_results)
    for kind in TYPES:
        print(f'\n{kind}: {len(selections[kind])}')
        sample = next((r for r in results if r['exception_type'] == kind), None)
        if sample:
            print(json.dumps(sample, indent=4))
    print('\nGeneration Summary')
    print(f'Baseline settlements : {len(datasets["settlements"])}')
    print(f'Modified settlements : {len(rows)}')
    print(f'Regenerated batches  : {len(batches)}')
    print(f'Transaction cases    : {len(results)}')
    print(f'Batch cases          : {len(batch_results)}')
    print(f'Exceptions generated : {len(results) + len(batch_results)}')
    if batch_results:
        print(json.dumps(batch_results[0], indent=4))
    export_ground_truth(config, results, batch_results)
    export_exception_datasets(config, datasets, rows, batches)
    print('Baseline files       : UNCHANGED')
    print('Exception validation : PASSED')


if __name__ == '__main__':
    main()
