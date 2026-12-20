#!/usr/bin/env python3
"""Qualify combined publication behind a generation-bound sink login."""
import sys

from combined_check import Combined
from wal_direct import ROOT

sys.path.insert(0, str(ROOT / 'tests/direct_management'))
from scoped import install_stream


class Fenced(Combined):
    def worker(self, **settings):
        return super().worker(LAKE_DIRECT_USER=self.sink,
                              LAKE_DIRECT_SOURCE_USER='direct_source', **settings)

    def exercise(self):
        self.bootstrap()
        self.sql(self.publisher_sql())
        for name in ('native.sql', 'worker_grants.sql'):
            self.sql((ROOT / 'tests/direct_management' / name).read_text())
        self.sql("ALTER FUNCTION lake_direct.publish(pg_lsn,pg_lsn,pg_lsn,jsonb,bigint) SET lake_direct.fold_mode='grouped'")
        self.sql("""CREATE TABLE unrelated(id bigint PRIMARY KEY,note text);
            CREATE TABLE iceberg_mirror.unrelated(id bigint NOT NULL,note text) USING iceberg;
            CREATE PUBLICATION unrelated_pub FOR TABLE unrelated;
            SELECT pg_create_logical_replication_slot('unrelated_slot','pgoutput')""")
        install_stream(self, 'lake_direct_unrelated', 'unrelated', 'iceberg_mirror.unrelated',
                       'unrelated_slot', 'unrelated_pub')
        self.sink = 'direct_sink_1'
        self.sql("BEGIN; UPDATE a SET note='intermediate' WHERE id=1; COMMIT; BEGIN; UPDATE a SET note='final' WHERE id=1; COMMIT")
        self.command(self.worker(LAKE_DIRECT_MAX_COMMITS='2', LAKE_DIRECT_PUBLISH_INTERVAL_MS='60000'))
        self.check('grouped original commit and publication counts', self.counts(), (2, 1))
        for operation in ('SELECT published_lsn FROM lake_direct_unrelated.stream',
                          'UPDATE lake_direct.stream SET commits=0',
                          "SELECT lake_direct.publish_unmanaged('0/1','0/2','0/3','[]',1)",
                          "UPDATE iceberg_mirror.a SET note='forbidden'"):
            denied = self.sql('SET SESSION AUTHORIZATION direct_sink_1; '+operation, required=False)
            self.check('direct privilege denied', denied.returncode != 0 and '42501' in denied.stderr, True)
        self.check('stop fences old login', self.value('SELECT lake_direct.transition(1,false)'), '2')
        self.sql("UPDATE a SET id=50 WHERE id=1")
        stale = self.command(self.worker(), required=False)
        self.check('stale login cannot publish', stale.returncode != 0 and 'stopped or stale' in stale.stderr, True)
        self.check('stale login preserves progress', self.counts(), (2, 1))
        self.check('new generation admitted', self.value('SELECT lake_direct.transition(2,true)'), '3')
        self.sink = 'direct_sink_3'
        self.command(self.worker())
        self.check('new generation publishes ordered fallback once', self.counts(), (3, 2))
        self.equal()
        self.wait('SELECT confirmed_flush_lsn=published_lsn FROM pg_replication_slots '
                  'JOIN lake_direct.stream USING (slot_name)', 't')
        self.journal_empty()


if __name__ == '__main__':
    sys.exit(Fenced().run())
