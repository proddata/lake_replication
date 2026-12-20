#!/usr/bin/env python3
"""Decompose profiled catalog CPU by loader frequency, output and cost per entry."""
import argparse
from collections import Counter
import hashlib
import json
import math
from pathlib import Path


def summarize(rows):
    tx = loads = entries = cpu = 0
    elapsed = Counter()
    for count, record in rows:
        stages = {stage['name']: stage for stage in record['stages']}
        if len(stages) != len(record['stages']):
            raise ValueError('duplicate stage in ' + record['boundary'])
        tx += count
        loader = stages['catalog_load']
        loads += loader['calls']
        entries += loader['amount']
        cpu += loader['backend_cpu_seconds']
        for name in ('native_table_lock', 'catalog_load', 'engine_wait'):
            elapsed[name] += stages[name]['self_wall_seconds']
        elapsed['publication'] += record['wall_seconds']
    if min(tx, loads, entries) <= 0:
        raise ValueError('need positive totals for transactions, loads and returned entries')
    return dict(publications=len(rows), transactions=tx, loads_per_tx=loads / tx,
                entries_per_load=entries / loads, cpu_us_per_entry=cpu * 1e6 / entries,
                catalog_cpu_ms_per_tx=cpu * 1000 / tx,
                wall_ms_per_tx={name: value * 1000 / tx for name, value in elapsed.items()},
                loads_equal_four_per_tx_plus_two=sum(
                    s['calls'] == 4 * count + 2 for count, r in rows
                    for s in r['stages'] if s['name'] == 'catalog_load'))


def analyze(data):
    windows = {'early': [], 'late': []}
    seen = set()
    for record in data['native_profiles']:
        if record['completed_epoch'] - record['wall_seconds'] < data['write_start_clock']['epoch']:
            continue
        name, lsn, size = record['boundary'].split(':')
        if lsn in seen or int(size) <= 0 or any(record[k] for k in ('exit_code', 'unfinished_depth', 'aborted_calls')):
            raise ValueError('invalid or repeated publication ' + record['boundary'])
        seen.add(lsn)
        windows[name].append((int(size), record))
    if any(len(rows) < 2 for rows in windows.values()):
        raise ValueError('need at least two publications per window')
    totals = {name: summarize(rows) for name, rows in windows.items()}
    common = set.intersection(*({count for count, _ in rows} for rows in windows.values()))
    matched = {size: {name: summarize([r for r in rows if r[0] == size])
                      for name, rows in windows.items()} for size in sorted(common)}
    # Replace early factors with late factors in a fixed order. The sum is
    # invariant to the order, the individual terms are not causal estimates.
    a, b = totals['early'], totals['late']
    base = b['loads_per_tx'] * a['entries_per_load'] * a['cpu_us_per_entry'] / 1000
    volume = b['loads_per_tx'] * b['entries_per_load'] * a['cpu_us_per_entry'] / 1000
    delta = dict(load_frequency=base - a['catalog_cpu_ms_per_tx'],
                 entries_per_load=volume - base, cpu_per_entry=b['catalog_cpu_ms_per_tx'] - volume)
    if not all(math.isfinite(v) for v in delta.values()):
        raise ValueError('non-finite catalog timings')
    return dict(status=data['status'], error=data.get('error'), windows=totals,
                catalog_cpu_delta_ms_per_tx=delta, matched_by_source_tx_count=matched)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('results', type=Path, help='profiled offered-load results.json')
    args = parser.parse_args()
    raw = args.results.read_bytes()
    report = analyze(json.loads(raw))
    report['source_sha256'] = hashlib.sha256(raw).hexdigest()
    print(json.dumps(report, indent=2, allow_nan=False))
