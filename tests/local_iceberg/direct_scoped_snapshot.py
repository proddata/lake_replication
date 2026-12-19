#!/usr/bin/env python3
"""Bootstrap and reconcile an isolated native stream namespace."""
import re
import sys

from wal_direct import ROOT
from wal_direct_snapshot import SnapshotProbe


class ScopedSnapshot(SnapshotProbe):
    def exercise(self):
        control = 'lake_direct_snapshot_test'
        self.sql('CREATE TABLE a(id bigint PRIMARY KEY,note text); '
                 'CREATE TABLE b(id bigint PRIMARY KEY,note text); '
                 "INSERT INTO a VALUES (1,'seed'); CREATE PUBLICATION wal_direct_pub FOR TABLE a,b")
        install = (ROOT / 'experiments/wal_direct/install.sql').read_text()
        self.sql(re.sub(r"(?<![a-z_])lake_direct(?![a-z_])", control, install))
        config = {'LAKE_DIRECT_CONTROL_SCHEMA': control}
        committed = self.command(self.initializer(**config, LAKE_DIRECT_EXIT_AFTER_SNAPSHOT_COMMIT='1'),
                                 required=False)
        self.check('cutover committed before initializer exit', committed.returncode != 0 and
                   'injected exit after snapshot COMMIT' in committed.stderr, True)
        ready = self.command(self.initializer(**config))
        self.check('scoped retry finds committed snapshot', 'direct_snapshot_already_ready' in ready.stderr, True)
        self.sql("INSERT INTO b VALUES (2,'after cutover')")
        self.command(self.worker(**config))
        self.equal()
        self.wait(f'SELECT confirmed_flush_lsn=published_lsn FROM {control}.stream '
                  'JOIN pg_replication_slots USING(slot_name)', 't')
        self.journal_empty()


if __name__ == '__main__':
    sys.exit(ScopedSnapshot().run())
