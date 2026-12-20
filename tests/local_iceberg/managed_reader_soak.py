#!/usr/bin/env python3
"""Run the original one-hour reader workload on an installed managed native candidate."""
import argparse
import json
import statistics
import sys
import threading
import time

from managed_grouped_benchmark import ManagedBaseline
from session import Session
from wal_direct_selective_repeat import READ_QUERY


class ManagedReaderSoak(ManagedBaseline):
    def __init__(self, strategy, smoke, statement_snapshot):
        super().__init__(strategy, 320 if smoke else 28800, .125, 20)
        self.statement_snapshot = statement_snapshot
        self.reader_stop = threading.Event()
        self.reader_ready = threading.Event()
        self.reader_thread = None
        self.reader_errors = []
        self.reader_latencies = []
        self.reader_samples = []
        self.evidence.update(scope=__doc__, phase='smoke' if smoke else 'soak',
                             drain_deadline_seconds=90,
                             concurrent_reader=dict(interval_seconds=5, statement_timeout_seconds=5,
                                                    query=READ_QUERY, errors=self.reader_errors,
                                                    query_elapsed_seconds=self.reader_latencies,
                                                    samples=self.reader_samples))
        self.evidence['methodology'] += (
            ' One persistent READ COMMITTED reader uses the historical single-statement '
            'cross-table consistency check every five seconds during writes and drain. '
            'The installed managed subscription uses its authenticated worker and selected strategy.')

    def setup(self, mirror=False, seed=False):
        super().setup(mirror, seed)
        if self.statement_snapshot:
            marker = json.loads(self.command(self.compose + ['exec', '-T', 'postgres', 'sh', '-ec',
                'cat "$(pg_config --sharedir)/pg_lake/lake-replication-patchset.json"']).stdout)
            libraries = {entry.split()[-1].rsplit('/', 1)[1].removesuffix('.so'): entry.split()[0]
                         for entry in self.evidence['native_runtime_library_sha256']}
            self.check('reader prerequisite matches the installed libraries',
                       {library: libraries[library] for library in marker['libraries']}, marker['libraries'])
            self.check('installed runtime contains the reader prerequisite',
                       marker['patchset'], 'lake-replication-local-catalog-v2')
            self.evidence['reader_snapshot_runtime'] = marker

    def wait_initial_copy(self):
        super().wait_initial_copy()
        if self.statement_snapshot:
            self.sql('''CREATE ROLE managed_mirror_reader LOGIN;
                GRANT USAGE ON SCHEMA iceberg_mirror TO managed_mirror_reader;
                GRANT SELECT ON iceberg_mirror.a, iceberg_mirror.b TO managed_mirror_reader;
                ALTER ROLE managed_mirror_reader IN DATABASE capture
                    SET lake_direct.statement_snapshot='on';
                ALTER ROLE managed_mirror_reader IN DATABASE capture
                    SET default_transaction_read_only=on;''')
        self.reader_thread = threading.Thread(target=self.read_mirror, name='managed mirror reader')
        self.reader_thread.start()
        if not self.reader_ready.wait(15) or self.reader_errors:
            raise RuntimeError('concurrent mirror reader did not start: ' + repr(self.reader_errors))

    def read_mirror(self):
        session = None
        try:
            args = self.sql_args()
            if self.statement_snapshot:
                args[args.index('-U') + 1] = 'managed_mirror_reader'
            session = Session(args)
            session.query("SET application_name='managed_reader_soak'; "
                          "SET default_transaction_isolation='read committed'; SET statement_timeout='5s'")
            if self.statement_snapshot:
                self.check('fresh authenticated reader session receives the documented role settings',
                           session.query('SHOW lake_direct.statement_snapshot; SHOW transaction_read_only'), ['on', 'on'])
            self.reader_ready.set()
            while not self.reader_stop.wait(5):
                started = time.monotonic()
                rows = session.query(READ_QUERY, timeout=10)
                finished = time.monotonic()
                self.reader_latencies.append(finished - started)
                self.reader_samples.append(dict(started_monotonic_seconds=started, finished_monotonic_seconds=finished))
                if rows != ['t']:
                    raise RuntimeError(f'mirror reader observed inconsistent publication: {rows!r}')
        except Exception as error:
            self.reader_errors.append(str(error))
            self.reader_ready.set()
        finally:
            if session:
                session.close()

    def frontier(self):
        if self.reader_errors:
            raise RuntimeError('concurrent mirror reader failed: ' + self.reader_errors[0])
        return super().frontier()

    def stop_reader(self):
        self.reader_stop.set()
        if self.reader_thread:
            self.reader_thread.join(timeout=20)
            if self.reader_thread.is_alive():
                raise RuntimeError('concurrent mirror reader did not stop')

    def verify_source(self):
        self.stop_reader()
        self.check('mirror reader has no failures', self.reader_errors, [])
        self.check('mirror reader completes multiple consistent statements', len(self.reader_latencies) >= 3, True)
        maximum_gap = max((current['started_monotonic_seconds'] - previous['finished_monotonic_seconds']
                           for previous, current in zip(self.reader_samples, self.reader_samples[1:])), default=0)
        self.evidence['concurrent_reader']['maximum_gap_seconds'] = maximum_gap
        self.check('reader samples cover the write phase and drain', maximum_gap <= 10 and
                   self.reader_samples[-1]['finished_monotonic_seconds'] - self.reader_samples[0]['started_monotonic_seconds']
                   >= self.evidence['measurement']['write_phase_seconds'] - 20, True)
        super().verify_source()

    def exercise(self):
        try:
            super().exercise()
            self.check('all source transactions completed', len(self.application_xids), self.transactions)
            self.check('whole-publication deadlock retries stay within the default bound',
                       self.evidence['maximum_retries_for_one_publication'] <= 3, True)
            drain = self.evidence['measurement']['post_write_drain_seconds']
            self.check('durable feedback drains within 90 seconds', drain <= 90, True)
        finally:
            self.stop_reader()
            reader = self.evidence['concurrent_reader']
            reader['queries'] = len(self.reader_latencies)
            if self.reader_latencies:
                reader.update(median_seconds=statistics.median(self.reader_latencies),
                              maximum_seconds=max(self.reader_latencies))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--strategy', choices=('grouped', 'ordered'), required=True)
    parser.add_argument('--smoke', action='store_true', help='run 320 source transactions for fixture preflight')
    parser.add_argument('--statement-snapshot', action='store_true', help='verify the prerequisite and use the documented reader role')
    args = parser.parse_args()
    return ManagedReaderSoak(args.strategy, args.smoke, args.statement_snapshot).run()


if __name__ == '__main__':
    sys.exit(main())
