#!/usr/bin/env python3
"""Print the offline A1/A2 experiment matrix. No fixture or database is started.

Use a separate comparison fixture for these cases. The historical comparison
hardcodes one second and a 32-transaction cap. Repeat each arm in reverse
order on a second fresh copy of the same aged workload.
"""
import argparse
import json


INTERVALS = (1, 10, 60)
MATCHED_COUNT = 32
MAX_INTERVAL_SECONDS = 60
MAX_ROWS = 4096
MAX_BYTES = 8 * 1024 * 1024
JOURNAL_PUBLISHER_COUNT = 1000
JOURNAL_ADMISSION_BYTES = 64 * 1024 * 1024


def case(path, seconds, count, rate, rows):
    """Screen settings against current limits, independently of workload fit."""
    if path not in ('direct', 'journal') or min(seconds, count, rate, rows) <= 0:
        raise ValueError('Expected a positive workload and a direct or journal path')
    direct = path == 'direct'
    blockers = []
    if seconds > MAX_INTERVAL_SECONDS:
        blockers.append('direct worker interval' if direct else 'journal GUC and supervisor interval')
    if direct and count > MATCHED_COUNT:
        blockers.append('direct worker and SQL count limit')
    if not direct and count > JOURNAL_PUBLISHER_COUNT:
        blockers.append('journal publisher default count limit')
    demand = seconds * rate
    pressure = []
    if demand > count:
        pressure.append('transactions')
    if demand * rows > MAX_ROWS:
        pressure.append('rows')
    if direct and rows > MAX_ROWS:
        blockers.append('single transaction exceeds ordinary direct row limit')
    result = dict(path=path, interval_seconds=seconds, batch_transactions=count,
                  batch_rows=MAX_ROWS, batch_bytes=MAX_BYTES,
                  status='unsupported' if blockers else 'within_current_settings',
                  blockers=blockers, offered_transactions_per_window=demand,
                  offered_rows_per_window=demand * rows, window_pressure=pressure)
    if not direct:
        # Align the staging count with the test-only next_batch wrapper. A
        # selector limit alone does not wake the managed supervisor early.
        result.update(journal_admission_transactions=count,
                      journal_admission_bytes=JOURNAL_ADMISSION_BYTES,
                      journal_flush_pressure_bytes=JOURNAL_ADMISSION_BYTES * 3 // 4)
    return result


def matrix(rate=8, rows=12):
    """Model a steady stream of uniform, complete, ordinary source transactions."""
    def sweep(intervals, capacities):
        return [case(path, seconds, count, rate, rows)
                for path in ('direct', 'journal')
                for seconds in intervals for count in capacities]

    return dict(
        kind='offline_plan', source_commits_per_second=rate, changed_rows_per_commit=rows,
        assumptions=[
            'Use a private fixture with the matched journal SQL selector and publisher defaults.',
            'Rows represent steady state across both tables. Measure bytes in each path separately.',
            'Journal selection permits the first admitted transaction to exceed row or byte thresholds.',
            'Window pressure estimates exclude apply time, byte pressure, scheduling and backlog.',
            'Record actual batch sizes, flush reasons, capture, staging, waiting, apply and visibility lag.',
        ],
        a1=[dict(path='application_only'), *sweep(INTERVALS, [MATCHED_COUNT])],
        a2_capacity=sweep([60], [8, 16, MATCHED_COUNT, 128, 512]),
        a2_interval=sweep(INTERVALS, [128]),
        # An illustrative upper bound with a 30-second apply reserve and no
        # capture lag. A real deadline must subtract elapsed capture time too.
        deferred=dict(freshness_seconds=300, apply_reserve_seconds=30,
                      illustrative_only=sweep([270], [270 * rate])),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--commits-per-second', type=int, default=8)
    parser.add_argument('--rows-per-commit', type=int, default=12,
                        help='Total changes across all tables (default 12 for the mixed workload)')
    args = parser.parse_args()
    try:
        plan = matrix(args.commits_per_second, args.rows_per_commit)
    except ValueError as error:
        parser.error(str(error))
    print(json.dumps(plan, indent=2))


if __name__ == '__main__':
    main()
