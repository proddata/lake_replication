#!/usr/bin/env python3
"""Fresh same-image off/on maintenance pairs and an optional bounded reader soak."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import statistics
import sys
import threading
import time
import uuid

from benchmark import ROOT
from session import Session
from wal_direct_maintenance import DirectMaintenance


READ_QUERY = """WITH a AS (
 SELECT count(*) n,coalesce(sum(id),0) ids,
 coalesce(sum(CASE WHEN note=repeat('u',256) THEN 1 ELSE 0 END),0) updated
 FROM iceberg_mirror.a), b AS (
 SELECT count(*) n,coalesce(sum(id),0) ids,
 coalesce(sum(CASE WHEN note=repeat('u',256) THEN 1 ELSE 0 END),0) updated
 FROM iceberg_mirror.b)
 SELECT a.n=b.n AND a.ids=b.ids AND a.updated=b.updated FROM a,b"""


class SelectedMaintenance(DirectMaintenance):
    def __init__(self, enabled, transactions=7200, readers=False):
        super().__init__(transactions=transactions, interval=.125)
        self.enabled = enabled
        self.readers_enabled = readers
        self.reader_stop = threading.Event()
        self.reader_thread = None
        self.reader_errors = []
        self.reader_latencies = []
        self.evidence.update(selective_stats_requested=enabled,
            comparison_scope='Same native image, explicit selective_stats off/on; coordinated locks in both.',
            concurrent_reader=dict(enabled=readers, interval_seconds=5,
                statement_timeout_seconds=5, query=READ_QUERY,
                errors=self.reader_errors, query_elapsed_seconds=self.reader_latencies))
        if readers:
            self.evidence['methodology'] += (
                ' One persistent mirror reader starts after warmup, issues a single-statement '
                'cross-table count/key-sum/updated-count consistency query every five seconds '
                'after its previous query, and stops before final row verification. Read CPU, '
                'objects and contention are inside measurement; it is not a no-reader control. '
                'Exact full-row equality against each source is checked at the end. '
                'The one-hour soak is bounded to 28,800 source transactions, 8/second.')

    def setup(self, mirror=True, seed=False):
        super().setup(mirror, seed)
        image = os.environ['PUSH_PG_LAKE_IMAGE']
        self.evidence['selective_stats_native_runtime'] = json.loads(self.command([
            'docker', 'run', '--rm', '--entrypoint', 'cat', image,
            '/usr/share/pg_lake/lake-direct-selective-stats.json']).stdout)
        mode = 'on' if self.enabled else 'off'
        self.sql("ALTER DATABASE capture SET lake_direct.selective_stats='" + mode + "'")
        observed = self.value('SHOW lake_direct.selective_stats')
        self.evidence['selective_stats_observed'] = observed
        self.check('new publishing sessions receive requested selective-statistics setting', observed, mode)

    def wait_initial_copy(self):
        super().wait_initial_copy()
        if not self.readers_enabled:
            return

        def read():
            session = None
            try:
                session = Session(self.sql_args())
                session.query("SET application_name='selective_stats_soak_reader';SET statement_timeout='5s'")
                while not self.reader_stop.wait(5):
                    started = time.monotonic()
                    rows = session.query(READ_QUERY, timeout=10)
                    self.reader_latencies.append(time.monotonic() - started)
                    if rows != ['t']:
                        raise RuntimeError('mirror reader observed inconsistent publication: ' + repr(rows))
            except Exception as error:
                self.reader_errors.append(str(error))
            finally:
                if session:
                    session.close()

        self.reader_thread = threading.Thread(target=read)
        self.reader_thread.start()

    def frontier(self):
        if self.reader_errors:
            raise RuntimeError('concurrent mirror reader failed: ' + self.reader_errors[0])
        return super().frontier()

    def stop_reader(self):
        self.reader_stop.set()
        if self.reader_thread:
            self.reader_thread.join(timeout=20)
            if self.reader_thread.is_alive():
                raise RuntimeError('mirror reader did not stop')

    def verify_source(self):
        self.stop_reader()
        super().verify_source()

    def exercise(self):
        try:
            super().exercise()
            if self.readers_enabled:
                self.check('concurrent mirror reader completes multiple consistent snapshots',
                           len(self.reader_latencies) >= 3, True)
                self.check('concurrent mirror reader has no failures', self.reader_errors, [])
                self.evidence['concurrent_reader'].update(
                    queries=len(self.reader_latencies),
                    median_seconds=statistics.median(self.reader_latencies),
                    maximum_seconds=max(self.reader_latencies))
        finally:
            self.stop_reader()


def soak_decision(runs):
    """Predeclared descriptive gate, not a significance or capacity test."""
    wins = 0
    for round_number in (1, 2, 3):
        pair = [run for run in runs if run['round'] == round_number]
        if len(pair) != 2:
            return False, 'three complete pairs required'
        off = next(run['fixture'] for run in pair if not run['enabled'])
        on = next(run['fixture'] for run in pair if run['enabled'])
        if on['status'] != 'passed':
            return False, 'all three enabled cases must pass'
        if off['status'] != 'passed':
            if off.get('error') != 'mirror failed to drain within its bounded timeout':
                return False, 'control failure is not the declared drain timeout'
            wins += 1
            continue
        a, b = off['measurement'], on['measurement']
        if b['total_database_and_engine_cpu_seconds'] > 1.10 * a['total_database_and_engine_cpu_seconds']:
            return False, 'enabled completed-workload CPU exceeds the paired control by more than 10%'
        if (b['publication_latency_upper_bound_p95_seconds'] < a['publication_latency_upper_bound_p95_seconds']
                and b['maximum_observed_backlog_transactions'] < a['maximum_observed_backlog_transactions']):
            wins += 1
    return wins >= 2, str(wins) + ' of three pairs favor enabled completion or both lag and backlog'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--phase', choices=['smoke', 'pairs', 'soak'], default='pairs')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    output = args.output or ROOT / '.qualification' / (
        'selective-stats-' + args.phase + '-' + datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')
        + '-' + uuid.uuid4().hex[:8])
    output.mkdir(parents=True, exist_ok=False)
    summary = dict(status='running', scope=__doc__, phase=args.phase, runs=[],
        plan=dict(pair_order=[['off', 'on'], ['on', 'off'], ['off', 'on']],
            transactions_per_pair_case=7200, interval_seconds=.125,
            native_autovacuum_seconds=20, soak_transactions=28800,
            soak_read_interval_seconds=5,
            soak_gate='All three enabled cases pass; at least two pairs favor enabled completion '
                      'or both lower p95 lag and lower maximum backlog. For completed pairs, '
                      'enabled total CPU must not exceed control by more than 10%. '
                      'Unexpected failures stop the sequence. No failed-run completed CPU comparison.'))

    def save():
        temp = output / 'results.tmp'
        temp.write_text(json.dumps(summary, indent=2) + '\n')
        temp.replace(output / 'results.json')

    save()
    try:
        cases = ([(1, True, 300, True)] if args.phase == 'smoke' else
                 [(1, True, 28800, True)] if args.phase == 'soak' else
                 [(number, enabled, 7200, False) for number, order in
                  [(1, [False, True]), (2, [True, False]), (3, [False, True])] for enabled in order])
        identities = None
        hashes = None
        for number, enabled, transactions, readers in cases:
            os.environ['WAL_DIRECT_PRELOCK'] = '1'
            os.environ['WAL_DIRECT_SELECTIVE_STATS'] = '1' if enabled else '0'
            print(f'Starting {args.phase} round={number} selective_stats={enabled} transactions={transactions}', flush=True)
            probe = SelectedMaintenance(enabled, transactions, readers)
            code = probe.run()
            data = probe.evidence
            current = dict(images=data.get('images'), native=data.get('selective_stats_native_runtime'))
            summary['runs'].append(dict(round=number, enabled=enabled,
                evidence=str((probe.output / 'results.json').relative_to(ROOT))))
            if identities is not None and current != identities:
                raise RuntimeError('runtime identities changed between cases')
            identities = current
            if not data.get('cleanup_returncode') == 0:
                raise RuntimeError('fixture cleanup failed')
            if code and args.phase != 'pairs':
                raise RuntimeError('reader fixture failed: ' + str(data.get('error')))
            if code and data.get('error') != 'mirror failed to drain within its bounded timeout':
                raise RuntimeError('unexpected fixture failure: ' + str(data.get('error')))
            if data['status'] == 'passed':
                current_hashes = data['final_rows_sha256']
                if hashes is not None and current_hashes != hashes:
                    raise RuntimeError('final row hashes differ between completed cases')
                hashes = current_hashes
            save()
        if args.phase == 'pairs':
            loaded = [dict(run, fixture=json.loads((ROOT / run['evidence']).read_text())) for run in summary['runs']]
            eligible, reason = soak_decision(loaded)
            summary['soak_eligible'] = eligible
            summary['soak_gate_reason'] = reason
        summary['status'] = 'complete'
        save()
        return 0
    except Exception as error:
        summary.update(status='error', error=str(error))
        save()
        print('ERROR: ' + str(error), file=sys.stderr)
        return 1
    finally:
        print('Repeated qualification evidence: ' + str(output / 'results.json'), flush=True)


if __name__ == '__main__':
    sys.exit(main())
