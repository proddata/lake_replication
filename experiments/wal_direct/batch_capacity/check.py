#!/usr/bin/env python3
"""A2 private ordinary direct transaction-cap check on a disposable mirror."""
import hashlib
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'tests/local_iceberg'))
from wal_direct_coalescing import CoalescingProbe
from publication import publication_sql


class CapacityProbe(CoalescingProbe):
    def enqueue(self, start, count):
        self.sql(' '.join(f"BEGIN; INSERT INTO a VALUES ({key},'a',NULL); "
                          f"INSERT INTO b VALUES ({key},'b'); COMMIT;" for key in range(start, start + count)))

    def exercise(self):
        sql = publication_sql((ROOT / 'experiments/wal_direct/install.sql').read_bytes())
        self.evidence.update(scope=__doc__, publication_sql_sha256=hashlib.sha256(sql.encode()).hexdigest(),
                             unqualified=['performance', 'streamed transactions', 'power loss', 'five-minute windows'])
        self.bootstrap()
        self.sql(sql)
        self.sql('ALTER DATABASE capture SET lake_replication.group_independent_inserts=on')
        self.evidence['direct_binary_sha256'] = self.command(
            self.compose + ['exec', '-T', 'postgres', 'sha256sum', '/usr/local/bin/lake-replication-direct']
        ).stdout.split()[0]
        rejected = self.command(self.worker(LAKE_DIRECT_BATCH_MAX_TRANSACTIONS='129'), required=False)
        self.check('worker rejects 129', rejected.returncode != 0 and 'invalid coalescing bounds' in rejected.stderr, True)
        rejected = self.sql("SELECT lake_direct.publish('0/1','0/2','0/3','[]',129)", required=False)
        self.check('SQL rejects 129', rejected.returncode != 0 and 'invalid or oversized direct batch' in rejected.stderr, True)
        # Same backlog size and 60-second interval. The process budget flushes the last commit.
        for start, cap, expected in [(1, None, [32, 32, 32, 32, 1]), (130, '128', [128, 1])]:
            self.enqueue(start, 129)
            options = {} if cap is None else {'LAKE_DIRECT_BATCH_MAX_TRANSACTIONS': cap}
            result = self.run_group(129, **options)
            sizes = [int(n) for n in re.findall(r'^direct_published .*?transactions=(\d+) ', result.stderr, re.M)]
            self.check(f'complete transactions per publication at cap {cap or "default"}', sizes, expected)
        self.check('both runs accounted for', self.counts(), (258, 7))
        settings = dict(LAKE_DIRECT_BATCH_MAX_TRANSACTIONS='128')
        self.enqueue(259, 128)
        before = self.state()
        failed = self.command(self.worker(**settings, LAKE_DIRECT_MAX_COMMITS='128',
            LAKE_DIRECT_PUBLISH_INTERVAL_MS='60000', LAKE_DIRECT_EXIT_BEFORE_FEEDBACK='1'), required=False)
        self.check('injected exit after grouped commit', failed.returncode != 0 and
                   'injected exit after publication before feedback' in failed.stderr, True)
        self.check('one durable publication before feedback', self.counts(), (386, 8))
        self.check('no feedback for ambiguous publication', self.value(
            f"SELECT confirmed_flush_lsn<='{before}'::pg_lsn FROM pg_replication_slots "
            "WHERE slot_name='wal_direct_slot'"), 't')
        self.equal()
        self.enqueue(387, 3)
        self.run_group(3, **settings, LAKE_DIRECT_MAX_ROWS='3')
        self.check('restart skips committed work and respects row pressure', self.counts(), (389, 11))
        self.sql("INSERT INTO a VALUES(390, repeat('x',1000), NULL);"
                 "INSERT INTO a VALUES(391, repeat('x',1000), NULL)")
        self.run_group(2, **settings, LAKE_DIRECT_MAX_BYTES='2000')
        self.check('byte pressure still splits complete transactions', self.counts(), (391, 13))
        self.check('feedback bounded by publication', self.value('''SELECT confirmed_flush_lsn<=published_lsn
            FROM pg_replication_slots JOIN lake_direct.stream USING(slot_name)'''), 't')
        self.sql("SELECT pg_drop_replication_slot('wal_direct_slot')")


if __name__ == '__main__':
    sys.exit(CapacityProbe().run())
