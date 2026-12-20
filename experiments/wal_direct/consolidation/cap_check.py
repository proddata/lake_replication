#!/usr/bin/env python3
"""Compare grouped replay of 128 prequeued mixed commits in fresh private mirrors."""
import argparse
import hashlib
import re
import sys
import time

from wal_check import HERE, WalComparison, workload

sys.path.insert(0, str(HERE.parent / 'batch_capacity'))
from publication import INSTALL_SHA256


PUBLISH_SHA256 = '49f2688c1bf32b1108aeb1a96e6b80e1cf9893992303ed60944a3d8b1e699dc5'


def grouped_sql(source):
    # The original capacity overlay replaces publish entirely, which would
    # discard folding and the original-request receipt. Patch its grouped peer.
    if hashlib.sha256(source).hexdigest() != PUBLISH_SHA256:
        raise ValueError('review the changed grouped publisher before raising its cap')
    return source.decode().replace('p_transactions NOT BETWEEN 1 AND 32',
                                   'p_transactions NOT BETWEEN 1 AND 128', 1)


class GroupedCapacity(WalComparison):
    def __init__(self, cap):
        super().__init__('grouped', paced=False)
        self.cap = cap
        self.evidence.update(scope=__doc__, transaction_cap=cap, interval_ms=60000)
        self.evidence['unqualified'].extend(['five-minute windows', 'streamed transactions'])

    def exercise(self):
        self.check('base direct SQL matches capacity experiment',
                   hashlib.sha256((HERE.parent / 'install.sql').read_bytes()).hexdigest(), INSTALL_SHA256)
        sql = grouped_sql((HERE / 'publish.sql').read_bytes())
        self.evidence['publication_sql_sha256'] = hashlib.sha256(sql.encode()).hexdigest()
        self.evidence['direct_binary_sha256'] = self.command(
            self.compose + ['exec', '-T', 'postgres', 'sha256sum', '/usr/local/bin/lake-replication-direct']
        ).stdout.split()[0]
        self.bootstrap()
        # Hold worker binary and SQL ceiling fixed. Leave the default arm's
        # worker setting unset so a change to its default fails the comparison.
        self.sql(sql)
        rejected = self.sql("SELECT lake_direct.publish('0/1','0/2','0/3','[]',129)", required=False)
        self.check('grouped SQL rejects 129', rejected.returncode != 0 and
                   'invalid or oversized direct batch' in rejected.stderr, True)
        self.equal()
        self.evidence.update(files_before=self.files(), start_lsn=self.state())
        self.sql('\n'.join(workload(128)))
        options = {} if self.cap == 32 else {'LAKE_DIRECT_BATCH_MAX_TRANSACTIONS': '128'}
        settings = dict(LAKE_DIRECT_MAX_COMMITS='128', LAKE_DIRECT_PUBLISH_INTERVAL_MS='60000', **options)
        args = self.worker(**settings)
        start = time.monotonic()
        result = self.command(args)
        self.evidence['worker_wall_seconds'] = time.monotonic() - start
        (self.output / 'worker.log').write_text(result.stderr)
        self.evidence.update(files_after=self.files(), published_lsn=self.state(), feedback_lsn=self.feedback())
        windows = 128 // self.cap
        self.check('original commits and changes per publication', re.findall(
            r'^direct_published .*?transactions=([0-9]+) rows=([0-9]+) ', result.stderr, re.M),
            [(str(self.cap), str(self.cap * 12))] * windows)
        self.check('original progress', self.counts(), (128, windows))
        self.check('grouped receipt', self.value("SELECT last_digest LIKE 'fold-v1:%' FROM lake_direct.stream"), 't')
        self.check('feedback caught up', self.feedback(), self.state())
        self.equal()
        self.journal_empty()
        for table in 'ab':
            self.check('final row count ' + table, self.value(f'SELECT count(*) FROM iceberg_mirror.{table}'), '388')
        if self.cap == 128:
            self.recover_full_window(settings)
        self.sql("SELECT pg_drop_replication_slot('wal_direct_slot')")

    def recover_full_window(self, settings):
        # A second full group, outside the measured comparison. Every insert
        # folds together with its update. A second application would conflict.
        before = self.state()
        self.sql('\n'.join(f"BEGIN; INSERT INTO a VALUES ({i},'initial'); "
                           f"UPDATE a SET note=NULL WHERE id={i}; COMMIT;" for i in range(1001, 1129)))
        failed = self.command(self.worker(**settings, LAKE_DIRECT_EXIT_BEFORE_FEEDBACK='1'), required=False)
        self.check('injected exit after publication', failed.returncode != 0 and
                   'injected exit after publication before feedback' in failed.stderr, True)
        self.check('full window committed exactly once', self.counts(), (256, 2))
        self.check('checkpoint advanced without feedback', self.value(f"""SELECT confirmed_flush_lsn<='{before}'::pg_lsn
            AND published_lsn>'{before}'::pg_lsn FROM pg_replication_slots JOIN lake_direct.stream USING(slot_name)"""), 't')
        self.equal()
        self.sql("INSERT INTO b VALUES (2001,'restart')")
        self.run_group(1, LAKE_DIRECT_BATCH_MAX_TRANSACTIONS='128')
        self.check('restart skips durable window', self.counts(), (257, 3))
        self.check('feedback caught up after restart', self.feedback(), self.state())


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--caps', nargs='+', type=int, choices=(32, 128), default=(32, 128))
    args = parser.parse_args()
    sys.exit(max(GroupedCapacity(cap).run() for cap in args.caps))
