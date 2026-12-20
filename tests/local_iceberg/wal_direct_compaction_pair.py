#!/usr/bin/env python3
"""Compare the same fixed mixed replay on independently grown private mirrors."""
import argparse
import sys
import time

from wal_direct_stages import NativeStages
from probe import LocalIcebergProbe
from object_trace import ObjectTrace
from session import Session
from wal_direct import DirectProbe


class CompactionArm(NativeStages):
    def __init__(self, compact, windows, replay_windows=2):
        super().__init__(windows=windows)
        self.compact = compact
        self.replay_windows = replay_windows
        self.evidence.update(scope=__doc__, compact=compact, replay_windows=replay_windows,
                             methodology='Fresh private fixture per arm. Native target autovacuum disabled. '
                             'Grow identical mixed batches, optionally VACUUM both mirrors, replay fixed '
                             '32-transaction batches. Backend timings exclude the separately timed intervention. '
                             'This is a fixed-work diagnostic with no readers or offered load.')
        self.transactions = (windows + replay_windows) * self.batch
        self.evidence['workload'].update(transactions=self.transactions, publish_interval_ms=60000)

    def verify_boundary(self):
        LocalIcebergProbe.equal(self)
        self.check('feedback stays within published progress', self.value("""
            SELECT confirmed_flush_lsn <= published_lsn FROM lake_direct.stream
            JOIN pg_replication_slots USING (slot_name) WHERE id=1"""), 't')
        return self.value('SELECT published_lsn FROM lake_direct.stream')

    def exercise(self):
        self.bootstrap()
        session = Session(self.sql_args())
        self.trace = ObjectTrace(self, 'compaction-arm')
        try:
            self.trace.start()
            for number in range(self.windows):
                self.run_window(session, 'growth', number)
            checkpoint = self.verify_boundary()
            before = self.files()
            started = time.monotonic()
            if self.compact:
                for table in 'ab':
                    self.command(self.sql_args(), input=f'VACUUM iceberg_mirror.{table}', timeout=180)
            elapsed = time.monotonic() - started
            after = self.files()
            self.evidence['intervention'] = dict(before=before, after=after, elapsed_seconds=elapsed)
            self.check('intervention preserves checkpoint', self.verify_boundary(), checkpoint)
            if self.compact:
                def count(files):
                    return sum(row['files'] for row in files['current_files'])
                self.check('compaction reduced file count', count(after) < count(before), True)
            for number in range(self.replay_windows):
                self.run_window(session, 'replay', number)
            self.verify_boundary()
            DirectProbe.journal_empty(self)
            self.evidence['object_trace'] = self.trace.finish()
            self.trace = None
        finally:
            session.close()
            if self.trace:
                self.trace.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--compact', action='store_true')
    parser.add_argument('--windows', type=int, choices=range(2, 33), default=4)
    parser.add_argument('--replay-windows', type=int, choices=range(2, 33), default=2)
    args = parser.parse_args()
    sys.exit(CompactionArm(args.compact, args.windows, args.replay_windows).run())
